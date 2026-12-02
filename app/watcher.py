"""Watch a Crawl4AI output folder, extract news items with an OpenAI-compatible
LLM (vLLM, Open WebUI, OpenAI, ...) and post them to Slack, each item
immediately followed by its source link and/or PDF."""

import hashlib
import json
import logging
import os
import re
import signal
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse

try:
    from zoneinfo import ZoneInfo
except ImportError:  # very old Python
    ZoneInfo = None

import requests
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError
from slack_sdk.http_retry.builtin_handlers import RateLimitErrorRetryHandler
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer
from watchdog.observers.polling import PollingObserver


# ---------------------------------------------------------------- config
def env_bool(name: str, default: bool = False) -> bool:
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


WATCH_DIR = os.getenv("WATCH_DIR", os.getenv("CRAWL_OUT", "/data"))
RECURSIVE = env_bool("RECURSIVE", False)
USE_POLLING = env_bool("USE_POLLING", False)  # set true on Docker Desktop / network shares
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "5"))
PROCESS_EXISTING = env_bool("PROCESS_EXISTING", False)  # process files already present at startup
STATE_FILE = Path(os.getenv("STATE_FILE", "/data/.summarizer/processed.json"))

# Base URL INCLUDING the API prefix. The script appends /chat/completions and /models.
#   vLLM:        http://vllm:8000/v1
#   Open WebUI:  http://openwebui:8080/api
#   OpenAI:      https://api.openai.com/v1
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "EMPTY")
MODEL_NAME = os.getenv("MODEL_NAME", "your-model-id")

SLACK_BOT_TOKEN = os.environ["SLACK_BOT_TOKEN"]  # xoxb-...
SLACK_CHANNEL = os.getenv("SLACK_CHANNEL", "#all-market-data")
SLACK_UNFURL = env_bool("SLACK_UNFURL", False)  # true = Slack shows link previews


# Route pages to channels by source URL.
#   CHANNEL_MAP="site-or-path=#chan1|#chan2,other-site=#chan1"
# - the left side is a case-insensitive substring of the page's source URL
# - "|" sends one source to several channels
# - repeat a channel in different entries to collect several sources in it
# - a page matching several entries goes to all of their channels (de-duplicated)
# - pages that match nothing go to SLACK_CHANNEL
def _parse_channel_map(raw: str) -> list[tuple[str, list[str]]]:
    rules = []
    for part in raw.split(","):
        if "=" not in part:
            continue
        needle, chans = part.rsplit("=", 1)  # rsplit: the needle itself may contain "="
        chans = [c.strip() for c in chans.split("|") if c.strip()]
        if needle.strip() and chans:
            rules.append((needle.strip().lower(), chans))
    return rules


CHANNEL_MAP = _parse_channel_map(os.getenv("CHANNEL_MAP", ""))


def channels_for(source_url: str | None, file_name: str) -> list[str]:
    target = (source_url or file_name).lower()
    out: list[str] = []
    for needle, chans in CHANNEL_MAP:
        if needle in target:
            out.extend(c for c in chans if c not in out)
    return out or [SLACK_CHANNEL]


# What the LLM should keep. Everything else on a page is dropped before posting.
FOCUS_TOPICS = os.getenv(
    "FOCUS_TOPICS",
    "economy, trade, finance, banking, stock and capital markets, currencies, commodities, "
    "monetary and fiscal policy, business and corporate news (earnings, mergers, company "
    "filings and announcements), and regulation that affects these",
)
# Timestamps shown in Slack are converted to this zone.
TIMEZONE = os.getenv("TIMEZONE", "Asia/Jakarta")
TZ_LABEL = os.getenv("TZ_LABEL", "WIB")
# Time awareness
MAX_AGE_HOURS = float(os.getenv("MAX_AGE_HOURS", "24"))   # drop items published longer ago; 0 = off
SKIP_UNDATED = env_bool("SKIP_UNDATED", False)            # true = also drop items with no date
SEED_NEW_PAGES = env_bool("SEED_NEW_PAGES", True)         # first sight of a page: remember, don't post

# Fallback base for relative links when a file has no "<!-- source: URL -->" header
SOURCE_BASE_URL = os.getenv("SOURCE_BASE_URL", "")
ONLY_NEW = env_bool("ONLY_NEW", True)  # skip items already posted for this page
MAX_ITEMS = int(os.getenv("MAX_ITEMS", "25"))
MAX_INPUT_CHARS = int(os.getenv("MAX_INPUT_CHARS", "300000"))
MAX_SEEN = int(os.getenv("MAX_SEEN", "5000"))  # remembered item keys per page
SLACK_CHUNK = 3000
WORKERS = int(os.getenv("WORKERS", "2"))
LLM_TIMEOUT = int(os.getenv("LLM_TIMEOUT", "300"))
LLM_RETRIES = int(os.getenv("LLM_RETRIES", "3"))
RETRY_STATUS = {408, 429, 500, 502, 503, 504}

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("watcher")


def normalize_base(url: str) -> str:
    url = url.rstrip("/")
    if url.endswith("/chat/completions"):
        url = url[: -len("/chat/completions")]
    if not urlparse(url).path.strip("/"):
        url += "/v1"
    return url


OPENAI_BASE_URL = normalize_base(os.getenv("OPENAI_BASE_URL", "http://openwebui:8080/api"))
CHAT_URL = f"{OPENAI_BASE_URL}/chat/completions"
MODELS_URL = f"{OPENAI_BASE_URL}/models"

slack_client = WebClient(
    token=SLACK_BOT_TOKEN,
    retry_handlers=[RateLimitErrorRetryHandler(max_retry_count=3)],
)

SYSTEM_PROMPT = f"""You filter and extract news items from a scraped web page (Crawl4AI Markdown).
Focus topics: {FOCUS_TOPICS}.
Rules:
1. Ignore navigation menus, cookie banners, ads, "related" or "trending" sidebars and footer boilerplate.
2. Keep ONLY items that are clearly about the focus topics. Drop everything else (sports, entertainment, celebrities, crime, lifestyle, general politics, local incidents) unless the item itself is about its economic or market impact. When unsure, leave the item out.
3. Return ONLY a JSON array and nothing else. Each element is an object with these keys:
   "headline": short headline, max 120 characters.
   "summary": one or two plain sentences with the key facts (figures, companies, policy), no Markdown.
   "published": ISO 8601 date-time of publication for THIS item (YYYY-MM-DDTHH:MM:SS+07:00), only if the document shows an absolute date for it. Use +07:00 when the page shows WIB or no timezone. Add the time only if the document shows it, otherwise give the date only (YYYY-MM-DD). Otherwise null.
   "published_raw": the publication time of THIS item copied exactly as written in the document (for example "2 jam lalu" or "Rabu, 2 Des 2026 14:35 WIB"), or null.
   "url": link to the article or source page for THIS item, copied exactly from the document, or null.
   "pdf": link to a PDF document for THIS item, copied exactly from the document, or null.
4. NEVER invent or guess dates, times or URLs. Use only what appears in the document. Use null when something is not shown.
5. If no item matches the focus topics, return [].
6. At most {MAX_ITEMS} items, most recent first.
7. The user message states the current date and time. Use it to turn words like "today", "yesterday", "hari ini" or "kemarin" into dates."""

# Used only if the model's JSON cannot be parsed
FALLBACK_PROMPT = """You are an assistant that summarizes Crawl4AI scraped Markdown documents for Slack.
1. Ignore website navigation menus, cookie banners, and footer boilerplate; focus strictly on the main content.
2. Write a clear, structured summary using Slack mrkdwn: *bold* (single asterisks), _italics_, and bullet points (•). Do NOT use # headers or **double asterisks**.
3. Do NOT list or link PDF documents; that section is added automatically after your summary.
4. Keep the tone concise, accurate, and direct."""

SOURCE_RE = re.compile(r"\A<!--\s*source:\s*(\S+?)\s*-->[ \t]*\n?")
MD_LINK = re.compile(r'\[([^\]]*)\]\(\s*<?([^)\s>]+)>?(?:\s+"[^"]*")?\s*\)')
BARE_URL = re.compile(r'https?://[^\s)\]>"\']+')

# ---------------------------------------------------------------- state
stop_event = threading.Event()
executor = ThreadPoolExecutor(max_workers=WORKERS)
hash_lock = threading.Lock()
path_locks: dict[str, threading.Lock] = defaultdict(threading.Lock)
path_locks_guard = threading.Lock()


def load_state() -> dict:
    """State v2: {"version": 2, "files": {path: {"hash": str, "seen": [keys] | None}}}.
    Old state ({path: hash}) is migrated; "seen": None means 'seed silently next time'."""
    empty = {"version": 2, "files": {}}
    try:
        raw = json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return empty
    except Exception as e:
        log.warning("Could not read state file %s: %s", STATE_FILE, e)
        return empty
    if isinstance(raw, dict) and raw.get("version") == 2 and isinstance(raw.get("files"), dict):
        return raw
    if isinstance(raw, dict):
        return {
            "version": 2,
            "files": {k: {"hash": v, "seen": None} for k, v in raw.items() if isinstance(v, str)},
        }
    return empty


def save_state(state: dict):
    """Atomic write. Caller must hold hash_lock."""
    try:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(state), encoding="utf-8")
        tmp.replace(STATE_FILE)
    except Exception as e:
        log.warning("Could not write state file %s: %s", STATE_FILE, e)


state = load_state()


def record(key: str, file_hash: str, seen: list[str]):
    with hash_lock:  # call only after a successful post
        state["files"][key] = {"hash": file_hash, "seen": seen[-MAX_SEEN:]}
        save_state(state)


# ---------------------------------------------------------------- helpers
def slack_escape(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("|", "/")


def is_pdf(url: str) -> bool:
    return urlparse(url).path.lower().endswith(".pdf")


def norm(url: str) -> str:
    """Comparison form of a URL (no fragment, no trailing slash)."""
    return url.strip().split("#")[0].rstrip("/")


def split_source(raw: str) -> tuple[str | None, str]:
    """Split the '<!-- source: URL -->' header written by crawl.py from the body."""
    m = SOURCE_RE.match(raw)
    if m:
        return m.group(1), raw[m.end():].lstrip("\n")
    return None, raw


def extract_links(md_text: str, base: str) -> dict[str, tuple[str, str]]:
    """{normalized_url: (title, absolute_url)} for every http(s) link in the page."""
    found: dict[str, tuple[str, str]] = {}

    def add(title: str, url: str):
        url = url.strip().rstrip(".,;:")
        if base:
            url = urljoin(base, url)
        if not url.lower().startswith(("http://", "https://")):
            return
        found.setdefault(norm(url), (title.strip(), url))

    for title, url in MD_LINK.findall(md_text):
        add(title, url)
    for url in BARE_URL.findall(md_text):
        add("", url)
    return found


def pick_link(value, links: dict, base: str) -> str | None:
    """Accept an LLM-provided URL only if it really appears on the page."""
    if not isinstance(value, str) or not value.strip():
        return None
    u = value.strip()
    if base:
        u = urljoin(base, u)
    hit = links.get(norm(u))
    return hit[1] if hit else None


def clean_mrkdwn(text: str) -> str:
    """Strip reasoning blocks and convert common Markdown to Slack mrkdwn."""
    text = re.sub(r"<think>.*?</think>", "", text, flags=re.DOTALL | re.IGNORECASE)
    text = re.sub(r"^#{1,6}\s+(.+)$", r"*\1*", text, flags=re.MULTILINE)
    text = re.sub(r"\*\*(.+?)\*\*", r"*\1*", text)
    text = re.sub(r"^\s*[-*]\s+", "• ", text, flags=re.MULTILINE)
    return text.strip()


def parse_items(reply: str) -> list[dict]:
    reply = re.sub(r"<think>.*?</think>", "", reply, flags=re.DOTALL | re.IGNORECASE)
    start, end = reply.find("["), reply.rfind("]")
    if start == -1 or end <= start:
        raise ValueError("no JSON array in LLM output")
    data = json.loads(reply[start : end + 1])
    if not isinstance(data, list):
        raise ValueError("LLM output is not a JSON array")
    return [d for d in data if isinstance(d, dict) and str(d.get("headline", "")).strip()]


# ---- published-time helpers ------------------------------------------------
def _local_tz():
    try:
        return ZoneInfo(TIMEZONE)
    except Exception:  # missing tzdata or bad name: fall back to UTC+7
        return timezone(timedelta(hours=7))


LOCAL_TZ = _local_tz()
REL_RE = re.compile(
    r"(\d+)\s*(detik|menit|jam|hari|seconds?|secs?|minutes?|mins?|hours?|hrs?|days?)"
    r"\s*(?:yang\s+)?(?:lalu|ago)",
    re.IGNORECASE,
)
REL_UNITS = {
    "detik": "seconds", "sec": "seconds", "second": "seconds",
    "menit": "minutes", "min": "minutes", "minute": "minutes",
    "jam": "hours", "hr": "hours", "hour": "hours",
    "hari": "days", "day": "days",
}


def parse_published(iso, raw):
    """-> (datetime | None, kind) with kind in {"exact", "date", "approx", None}."""
    iso = iso.strip() if isinstance(iso, str) else ""
    raw = raw.strip() if isinstance(raw, str) else ""
    now = datetime.now(LOCAL_TZ)

    if iso:
        try:
            dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=LOCAL_TZ)
            dt = dt.astimezone(LOCAL_TZ)
            if dt > now + timedelta(days=1):  # model error: far in the future
                raise ValueError("future date")
            return dt, ("exact" if len(iso) > 10 else "date")
        except ValueError:
            pass

    m = REL_RE.search(raw)
    if m:
        unit = REL_UNITS.get(m.group(2).lower().rstrip("s"))
        if unit:
            return now - timedelta(**{unit: int(m.group(1))}), ("date" if unit == "days" else "approx")
    return None, None


def format_published(iso, raw) -> str | None:
    """Human-readable publish time: exact if the model gave a valid ISO date,
    approximate ("≈") for relative times like '2 jam lalu', otherwise the raw text."""
    dt, kind = parse_published(iso, raw)
    if dt:
        approx = "≈ " if (kind == "approx" or (kind == "date" and not (isinstance(iso, str) and iso.strip()))) else ""
        if kind == "date":
            return approx + dt.strftime("%d %b %Y")
        return approx + dt.strftime("%d %b %Y, %H:%M ") + TZ_LABEL
    raw = raw.strip() if isinstance(raw, str) else ""
    return raw[:60] or None


def is_stale(b: dict) -> bool:
    """True if the item is older than MAX_AGE_HOURS (or undated and SKIP_UNDATED is on)."""
    if MAX_AGE_HOURS <= 0:
        return False
    dt = b.get("published_dt")
    if dt is None:
        return SKIP_UNDATED
    return datetime.now(LOCAL_TZ) - dt > timedelta(hours=MAX_AGE_HOURS)


def build_item(item: dict, links: dict, base: str, source_url: str | None) -> dict:
    """Render one news item. The link line sits directly under the item."""
    headline = str(item.get("headline", "")).strip()[:200]
    summary = str(item.get("summary") or "").strip()[:1500]
    page = pick_link(item.get("url"), links, base)
    pdf = pick_link(item.get("pdf"), links, base)

    if page and is_pdf(page) and not pdf:  # model put the PDF in "url"
        page, pdf = None, page
    if page and source_url and norm(page) == norm(source_url):
        page = None  # the listing page itself is not an item-specific source

    # dedupe key: the item's own URL if it has one, otherwise the headline
    key = norm(pdf or page) if (pdf or page) else "h:" + hashlib.sha1(headline.lower().encode()).hexdigest()[:16]

    link_parts = []
    if page:
        link_parts.append(f"<{page}|Source>")
    if pdf:
        link_parts.append(f"<{pdf}|PDF>")
    if not link_parts and source_url:
        link_parts.append(f"<{source_url}|Source page>")

    published = format_published(item.get("published"), item.get("published_raw"))
    pub_dt, pub_kind = parse_published(item.get("published"), item.get("published_raw"))
    if pub_dt is not None and pub_kind == "date":
        pub_dt += timedelta(days=1)  # date-only: treat as end of that day, never drop today's items

    lines = [f"*{slack_escape(headline)}*"]
    if published:
        lines.append(f"🕒 _{slack_escape(published)}_")
    else:
        # the page gave no usable date: stamp when we detected it, so every item has a time
        # in the message text itself (people tend to overlook Slack's own message time)
        lines.append(f"🕒 _Detected {datetime.now(LOCAL_TZ):%d %b %Y, %H:%M} {TZ_LABEL}_")
    if summary:
        lines.append(slack_escape(summary))
    if link_parts:
        lines.append(" • ".join(link_parts))
    return {"text": "\n".join(lines), "key": key, "urls": [u for u in (page, pdf) if u], "published_dt": pub_dt}


def split_text(text: str, limit: int = SLACK_CHUNK) -> list[str]:
    """Split on line boundaries so no message exceeds `limit`."""
    chunks, current = [], ""
    for line in text.split("\n"):
        while len(line) > limit:
            if current:
                chunks.append(current)
                current = ""
            chunks.append(line[:limit])
            line = line[limit:]
        if len(current) + len(line) + 1 > limit and current:
            chunks.append(current)
            current = line
        else:
            current = f"{current}\n{line}" if current else line
    if current:
        chunks.append(current)
    return chunks


def pack_blocks(blocks: list[str], limit: int = SLACK_CHUNK) -> list[str]:
    """Pack whole items into messages so an item is never split from its link."""
    chunks, cur = [], ""
    for b in blocks:
        if len(b) > limit:
            if cur:
                chunks.append(cur)
                cur = ""
            chunks.extend(split_text(b, limit))
        elif cur and len(cur) + 2 + len(b) > limit:
            chunks.append(cur)
            cur = b
        else:
            cur = f"{cur}\n\n{b}" if cur else b
    if cur:
        chunks.append(cur)
    return chunks


def wait_until_stable(path: Path, timeout: float = 30.0) -> bool:
    """Wait until the file size stops changing (crawler finished writing)."""
    deadline = time.time() + timeout
    last = -1
    while time.time() < deadline and not stop_event.is_set():
        if not path.exists():
            return False
        size = path.stat().st_size
        if size > 0 and size == last:
            return True
        last = size
        time.sleep(0.5)
    return path.exists() and path.stat().st_size > 0


def call_llm(system_prompt: str, user_content: str) -> str:
    if len(user_content) > MAX_INPUT_CHARS:
        user_content = user_content[:MAX_INPUT_CHARS] + "\n\n[... content truncated ...]"

    payload = {
        "model": MODEL_NAME,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_content},
        ],
        "temperature": 0.1,
    }
    headers = {"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"}

    for attempt in range(1, LLM_RETRIES + 1):
        try:
            r = requests.post(CHAT_URL, headers=headers, json=payload, timeout=LLM_TIMEOUT)
            if r.status_code in RETRY_STATUS and attempt < LLM_RETRIES:
                raise requests.HTTPError(f"HTTP {r.status_code}", response=r)
            r.raise_for_status()
            text = (r.json()["choices"][0]["message"].get("content") or "").strip()
            if not text:
                raise ValueError("LLM returned empty content")
            return text
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            status = getattr(getattr(e, "response", None), "status_code", None)
            retryable = status is None or status in RETRY_STATUS
            if not retryable or attempt == LLM_RETRIES:
                raise
            delay = 2 ** attempt
            log.warning("LLM call failed (%s); retry %d/%d in %ds", e, attempt, LLM_RETRIES - 1, delay)
            if stop_event.wait(delay):
                raise
    raise RuntimeError("unreachable")


def post_chunks(chunks: list[str], channel: str = SLACK_CHANNEL):
    thread_ts = None
    for chunk in chunks:
        resp = slack_client.chat_postMessage(
            channel=channel,
            text=chunk,
            thread_ts=thread_ts,
            unfurl_links=SLACK_UNFURL,
            unfurl_media=SLACK_UNFURL,
        )
        thread_ts = thread_ts or resp["ts"]


def post_to_channels(chunks: list[str], channels: list[str]):
    """Post to every channel. One failing channel (e.g. bot not invited) is logged and
    skipped; raises only if NO channel accepted the post, so nothing is recorded as seen."""
    ok = 0
    for ch in channels:
        try:
            post_chunks(chunks, ch)
            ok += 1
        except SlackApiError as e:
            log.error("Slack post to %s failed: %s", ch, e.response["error"])
    if not ok:
        raise RuntimeError(f"could not post to any of: {', '.join(channels)}")


def page_label(source_url: str | None, fallback: str) -> str:
    if not source_url:
        return fallback
    p = urlparse(source_url)
    return f"{p.netloc}{p.path}".rstrip("/")[:80] or source_url


# ---------------------------------------------------------------- main work
def plain_summary_blocks(file_name: str, body: str, links: dict, source_url: str | None) -> list[str]:
    """Fallback when the model's JSON can't be parsed: old-style summary + links."""
    summary = clean_mrkdwn(call_llm(FALLBACK_PROMPT, f"Source File: {file_name}\n\nFull Scraped Markdown:\n{body}"))
    blocks = [summary]
    if source_url:
        blocks.append(f"*Source:* <{source_url}|{slack_escape(page_label(source_url, file_name))}>")
    pdfs = [(t, u) for _, (t, u) in links.items() if is_pdf(u)]
    if pdfs:
        lines = [f"• <{u}|{slack_escape(t or u.split('/')[-1].split('?')[0])}>" for t, u in pdfs]
        blocks.append("*PDF Documents:*\n" + "\n".join(lines))
    return blocks


def summarize_and_post(file_path: Path):
    key = str(file_path)
    with path_locks_guard:
        lock = path_locks[key]

    with lock:
        if stop_event.is_set() or not wait_until_stable(file_path):
            return

        raw = file_path.read_text(encoding="utf-8", errors="replace").strip()
        if not raw:
            return

        file_hash = hashlib.md5(raw.encode("utf-8")).hexdigest()
        with hash_lock:
            entry = state["files"].get(key)
        if entry and entry.get("hash") == file_hash:
            return

        source_url, body = split_source(raw)
        base = source_url or SOURCE_BASE_URL
        links = extract_links(body, base)
        channels = channels_for(source_url, file_path.name)
        log.info("Processing %s (%s chars, source=%s, channels=%s)",
                 file_path.name, f"{len(body):,}", source_url or "unknown", ", ".join(channels))

        try:
            # Migrated old state: remember what is on the page now, post nothing.
            if entry and entry.get("seen") is None:
                record(key, file_hash, [norm(u) for u in links])
                log.info("Seeded seen-list for %s from legacy state (nothing posted)", file_path.name)
                return

            seen_list = list(entry.get("seen") or []) if entry else []
            seen = set(seen_list)
            seed_only = SEED_NEW_PAGES and entry is None  # first sight of this page

            now_txt = f"{datetime.now(LOCAL_TZ):%Y-%m-%d %H:%M} {TZ_LABEL} ({TIMEZONE})"
            reply = call_llm(
                SYSTEM_PROMPT,
                f"Current time: {now_txt}\nPage URL: {source_url or file_path.name}\n\nScraped Markdown:\n{body}",
            )
            try:
                items = parse_items(reply)[:MAX_ITEMS]
            except Exception as e:
                log.warning("Unparseable LLM JSON for %s (%s); using plain summary", file_path.name, e)
                if seed_only:
                    record(key, file_hash, [norm(u) for u in links])
                    log.info("Seeded %s on first sight (nothing posted)", file_path.name)
                    return
                blocks = plain_summary_blocks(file_path.name, body, links, source_url)
                post_to_channels(pack_blocks(blocks), channels)
                record(key, file_hash, seen_list + [k for k, (_, u) in links.items() if is_pdf(u)])
                log.info("Posted plain summary for %s to %s", file_path.name, ", ".join(channels))
                return

            built = [build_item(it, links, base, source_url) for it in items]
            fresh = [b for b in built if not ONLY_NEW or b["key"] not in seen]
            stale = [b for b in fresh if is_stale(b)]
            if stale:
                fresh = [b for b in fresh if b not in stale]
                log.info("Skipped %d item(s) older than %gh for %s", len(stale), MAX_AGE_HOURS, file_path.name)

            # PDFs on the page that no item claimed (and haven't been posted before)
            used = {norm(u) for b in built for u in b["urls"]}
            extra_pdfs = [
                (t, u)
                for k, (t, u) in links.items()
                if is_pdf(u) and k not in used and (not ONLY_NEW or k not in seen)
            ][:10]

            if seed_only:
                log.info("Seeded %d item(s) for %s on first sight (nothing posted)", len(built), file_path.name)
            elif not fresh and not extra_pdfs:
                log.info("No new items for %s", file_path.name)
            else:
                n = len(fresh)
                head = f"*<{source_url}|{slack_escape(page_label(source_url, file_path.name))}>*" if source_url \
                    else f"*{slack_escape(file_path.name)}*"
                blocks = [f"{head} — {n} new item{'s' if n != 1 else ''}" if n else head]
                blocks += [b["text"] for b in fresh]
                if extra_pdfs:
                    lines = [f"• <{u}|{slack_escape(t or u.split('/')[-1].split('?')[0])}>" for t, u in extra_pdfs]
                    blocks.append("*Other PDFs:*\n" + "\n".join(lines))
                post_to_channels(pack_blocks(blocks), channels)
                log.info("Posted %d item(s) for %s to %s", n, file_path.name, ", ".join(channels))

            new_keys = [b["key"] for b in built] + [norm(u) for _, u in extra_pdfs]
            record(key, file_hash, list(dict.fromkeys(seen_list + new_keys)))

        except SlackApiError as e:
            log.error("Slack API error for %s: %s", file_path.name, e.response["error"])
        except Exception as e:
            log.error("Error processing %s: %s", file_path.name, e)


class MarkdownHandler(FileSystemEventHandler):
    def _submit(self, path: str):
        p = Path(path)
        if p.suffix.lower() != ".md" or p.name.startswith("."):
            return
        try:
            executor.submit(summarize_and_post, p)
        except RuntimeError:
            pass  # executor already shut down

    def on_created(self, event):
        if not event.is_directory:
            self._submit(event.src_path)

    def on_modified(self, event):
        if not event.is_directory:
            self._submit(event.src_path)

    def on_moved(self, event):  # temp file renamed to .md
        if not event.is_directory:
            self._submit(event.dest_path)


def check_model_available():
    """Startup sanity check against {base}/models."""
    try:
        r = requests.get(MODELS_URL, headers={"Authorization": f"Bearer {OPENAI_API_KEY}"}, timeout=15)
        r.raise_for_status()
        ids = [m.get("id") for m in r.json().get("data", [])]
        if MODEL_NAME in ids:
            log.info("Verified model '%s' at %s", MODEL_NAME, MODELS_URL)
        else:
            log.warning("MODEL_NAME '%s' not found at %s. Available: %s", MODEL_NAME, MODELS_URL, ids)
    except Exception as e:
        log.warning("Could not verify models at %s: %s", MODELS_URL, e)


def check_slack():
    try:
        auth = slack_client.auth_test()
        log.info("Slack auth OK as %s in workspace %s", auth.get("user"), auth.get("team"))
    except SlackApiError as e:
        log.error("Slack auth failed: %s (is SLACK_BOT_TOKEN the xoxb- token?)", e.response["error"])
        sys.exit(1)


def main():
    watch_path = Path(WATCH_DIR).resolve()
    watch_path.mkdir(parents=True, exist_ok=True)

    log.info("Chat endpoint: %s", CHAT_URL)
    if CHANNEL_MAP:
        for needle, chans in CHANNEL_MAP:
            log.info("Route: %s -> %s", needle, ", ".join(chans))
        log.info("Default channel (no match): %s", SLACK_CHANNEL)
    check_slack()
    check_model_available()

    handler = MarkdownHandler()
    observer = PollingObserver(timeout=POLL_INTERVAL) if USE_POLLING else Observer()
    observer.schedule(handler, str(watch_path), recursive=RECURSIVE)
    observer.start()
    log.info(
        "Watching %s (recursive=%s, polling=%s, workers=%d, only_new=%s)",
        watch_path, RECURSIVE, USE_POLLING, WORKERS, ONLY_NEW,
    )

    if PROCESS_EXISTING:
        pattern = "**/*.md" if RECURSIVE else "*.md"
        for p in sorted(watch_path.glob(pattern)):
            handler._submit(str(p))

    def shutdown(signum, _frame):
        log.info("Received signal %s, shutting down...", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    stop_event.wait()
    observer.stop()
    observer.join()
    executor.shutdown(wait=True)


if __name__ == "__main__":
    main()

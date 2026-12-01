"""Watch a Crawl4AI output folder, summarize new/changed .md files with an
OpenAI-compatible LLM (vLLM, Open WebUI, OpenAI, ...) and post to Slack."""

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
from pathlib import Path
from urllib.parse import urljoin, urlparse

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
PROCESS_EXISTING = env_bool("PROCESS_EXISTING", False)  # summarize files already present at startup
STATE_FILE = Path(os.getenv("STATE_FILE", "/data/.summarizer/processed.json"))

# Base URL INCLUDING the API prefix. The script appends /chat/completions and /models.
#   vLLM:        http://vllm:8000/v1
#   Open WebUI:  http://openwebui:8080/api
#   OpenAI:      https://api.openai.com/v1
# A bare host with no path gets /v1 appended automatically.
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "EMPTY")  # vLLM accepts any value if no key is set
MODEL_NAME = os.getenv("MODEL_NAME", "your-model-id")

SLACK_BOT_TOKEN = os.environ["SLACK_BOT_TOKEN"]  # xoxb-...
SLACK_CHANNEL = os.getenv("SLACK_CHANNEL", "#all-market-data")

SOURCE_BASE_URL = os.getenv("SOURCE_BASE_URL", "")  # resolves relative PDF links
MAX_INPUT_CHARS = int(os.getenv("MAX_INPUT_CHARS", "300000"))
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

SYSTEM_PROMPT = """You are an assistant that summarizes Crawl4AI scraped Markdown documents for Slack.
Follow these strict formatting rules:
1. Ignore website navigation menus, cookie banners, and footer boilerplate; focus strictly on the main content.
2. Write a clear, structured summary using Slack mrkdwn: *bold* (single asterisks), _italics_, and bullet points (•). Do NOT use # headers or **double asterisks**.
3. Do NOT list or link PDF documents; that section is added automatically after your summary.
4. Keep the tone concise, accurate, and direct."""

# ---------------------------------------------------------------- state
stop_event = threading.Event()
executor = ThreadPoolExecutor(max_workers=WORKERS)
hash_lock = threading.Lock()
path_locks: dict[str, threading.Lock] = defaultdict(threading.Lock)
path_locks_guard = threading.Lock()


def load_state() -> dict[str, str]:
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except Exception as e:
        log.warning("Could not read state file %s: %s", STATE_FILE, e)
        return {}


def save_state(state: dict[str, str]):
    """Atomic write. Caller must hold hash_lock."""
    try:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(state), encoding="utf-8")
        tmp.replace(STATE_FILE)
    except Exception as e:
        log.warning("Could not write state file %s: %s", STATE_FILE, e)


processed_hashes = load_state()


# ---------------------------------------------------------------- helpers
def slack_escape(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("|", "/")


def is_pdf(url: str) -> bool:
    return urlparse(url).path.lower().endswith(".pdf")


def extract_pdf_links(md_text: str) -> list[tuple[str, str]]:
    """Return unique (title, absolute_url) pairs for every PDF link."""
    results, seen = [], set()

    def add(title: str, url: str):
        url = url.strip()
        if SOURCE_BASE_URL:
            url = urljoin(SOURCE_BASE_URL, url)
        if not url.lower().startswith(("http://", "https://")):
            return
        if not is_pdf(url) or url in seen:
            return
        seen.add(url)
        title = title.strip() or url.split("/")[-1].split("?")[0]
        results.append((title, url))

    md_link = re.compile(r'\[([^\]]*)\]\(\s*<?([^)\s>]+)>?(?:\s+"[^"]*")?\s*\)')
    for title, url in md_link.findall(md_text):
        add(title, url)
    for url in re.findall(r'https?://[^\s)\]>"\']+', md_text):
        add("", url)
    return results


def clean_mrkdwn(text: str) -> str:
    """Strip reasoning blocks and convert common Markdown to Slack mrkdwn."""
    text = re.sub(r"<think>.*?</think>", "", text, flags=re.DOTALL | re.IGNORECASE)
    text = re.sub(r"^#{1,6}\s+(.+)$", r"*\1*", text, flags=re.MULTILINE)
    text = re.sub(r"\*\*(.+?)\*\*", r"*\1*", text)
    text = re.sub(r"^\s*[-*]\s+", "• ", text, flags=re.MULTILINE)
    return text.strip()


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


def call_llm(file_name: str, content: str) -> str:
    if len(content) > MAX_INPUT_CHARS:
        content = content[:MAX_INPUT_CHARS] + "\n\n[... content truncated ...]"

    payload = {
        "model": MODEL_NAME,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": f"Source File: {file_name}\n\nFull Scraped Markdown:\n{content}"},
        ],
        "temperature": 0.2,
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


def post_to_slack(text: str):
    thread_ts = None
    for chunk in split_text(text):
        resp = slack_client.chat_postMessage(
            channel=SLACK_CHANNEL,
            text=chunk,
            thread_ts=thread_ts,
            unfurl_links=False,
            unfurl_media=False,
        )
        thread_ts = thread_ts or resp["ts"]


# ---------------------------------------------------------------- main work
def summarize_and_post(file_path: Path):
    key = str(file_path)
    with path_locks_guard:
        lock = path_locks[key]

    with lock:
        if stop_event.is_set() or not wait_until_stable(file_path):
            return

        content = file_path.read_text(encoding="utf-8", errors="replace").strip()
        if not content:
            return

        file_hash = hashlib.md5(content.encode("utf-8")).hexdigest()
        with hash_lock:
            if processed_hashes.get(key) == file_hash:
                return

        log.info("Processing %s (%s chars)", file_path.name, f"{len(content):,}")

        try:
            summary = clean_mrkdwn(call_llm(file_path.name, content))

            pdf_links = extract_pdf_links(content)
            if pdf_links:
                lines = [f"• <{url}|{slack_escape(title)}>" for title, url in pdf_links]
                summary += "\n\n*PDF Documents:*\n" + "\n".join(lines)

            post_to_slack(summary)

            with hash_lock:  # mark done only after a successful post
                processed_hashes[key] = file_hash
                save_state(processed_hashes)
            log.info("Posted summary for %s to %s", file_path.name, SLACK_CHANNEL)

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
    check_slack()
    check_model_available()

    handler = MarkdownHandler()
    observer = PollingObserver(timeout=POLL_INTERVAL) if USE_POLLING else Observer()
    observer.schedule(handler, str(watch_path), recursive=RECURSIVE)
    observer.start()
    log.info(
        "Watching %s (recursive=%s, polling=%s, workers=%d)",
        watch_path, RECURSIVE, USE_POLLING, WORKERS,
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

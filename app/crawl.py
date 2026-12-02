import asyncio, re, os, hashlib, json, random, time, urllib.request
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse
from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode

OUT_DIR = Path(os.environ.get("CRAWL_OUT", "/data"))
INTERVAL_MIN = int(os.environ.get("INTERVAL_MIN", "30"))
KEEP_HISTORY = os.environ.get("KEEP_HISTORY", "false").lower() == "true"
URLS_FILE = Path("/app/urls.txt")

# --- new settings -----------------------------------------------------------
# PROXY_URL        proxy the browser uses, e.g. http://gluetun:8888
# GLUETUN_CONTROL  Gluetun control server, e.g. http://gluetun:8000 (VPN rotation)
# GLUETUN_API_KEY  optional, sent as X-API-Key
# PROXY_LIST       comma-separated proxies to cycle through instead of Gluetun
# PROXY_USERNAME / PROXY_PASSWORD   optional, for authenticated proxies
MAX_ROTATIONS = int(os.environ.get("MAX_ROTATIONS_PER_CYCLE", "3"))
CONCURRENCY = int(os.environ.get("CONCURRENCY", "5"))  # lower = gentler on sites
BLOCK_STATUSES = {403, 429, 503}
BLOCK_MARKERS = ("captcha", "access denied", "verify you are human", "just a moment",
                 "attention required", "unusual traffic", "are you a robot",
                 "request blocked", "temporarily blocked")

OUT_DIR.mkdir(parents=True, exist_ok=True)

def load_urls():
    env = os.environ.get("URLS", "").strip()
    if env:
        return [u.strip() for u in env.replace(",", "\n").splitlines() if u.strip()]
    return [u.strip() for u in URLS_FILE.read_text().splitlines()
            if u.strip() and not u.startswith("#")]

def slug(url):
    p = urlparse(url)
    return re.sub(r"[^a-zA-Z0-9]+", "_", f"{p.netloc}{p.path}").strip("_") or "index"

def write_atomic(path, data):
    # write to a dotfile, then rename: the watcher never sees a half-written .md
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_bytes(data)
    tmp.replace(path)

def save(url, md):
    name = slug(url)
    latest = OUT_DIR / f"{name}.md"
    # first line tells downstream tools (the Slack watcher) where the page came from
    data = f"<!-- source: {url} -->\n{md}".encode("utf-8")
    if latest.exists() and hashlib.sha256(latest.read_bytes()).digest() == hashlib.sha256(data).digest():
        return False
    write_atomic(latest, data)
    if KEEP_HISTORY:
        hist = OUT_DIR / "history" / name
        hist.mkdir(parents=True, exist_ok=True)
        (hist / f"{datetime.now():%Y%m%d_%H%M%S}.md").write_bytes(data)
    return True

# --- rotation ---------------------------------------------------------------
class Rotator:
    def __init__(self):
        self.proxy_list = [p.strip() for p in os.environ.get("PROXY_LIST", "").split(",") if p.strip()]
        self.proxy_url = os.environ.get("PROXY_URL", "").strip()
        self.control = os.environ.get("GLUETUN_CONTROL", "").strip().rstrip("/")
        self.api_key = os.environ.get("GLUETUN_API_KEY", "").strip()
        self._idx = 0
        if self.proxy_list and not self.proxy_url:
            self.proxy_url = self.proxy_list[0]

    @property
    def enabled(self):
        return bool(self.control) or len(self.proxy_list) > 1

    def _req(self, method, path, body=None, timeout=15):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.control + path, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if self.api_key:
            req.add_header("X-API-Key", self.api_key)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode()

    def _public_ip(self):
        try:
            return json.loads(self._req("GET", "/v1/publicip/ip")).get("public_ip", "")
        except Exception:
            return ""

    def rotate(self):
        """Blocking. True if we (probably) have a new exit."""
        if self.control:
            old = self._public_ip()
            try:
                self._req("PUT", "/v1/vpn/status", {"status": "stopped"})
                time.sleep(2)
                self._req("PUT", "/v1/vpn/status", {"status": "running"})
            except Exception as e:
                print("rotate: gluetun control call failed:", e)
                return False
            deadline = time.time() + 120
            while time.time() < deadline:
                time.sleep(5)
                ip = self._public_ip()
                if ip and ip != old:
                    print(f"rotated: exit IP {old or '?'} -> {ip}")
                    return True
            print("rotate: VPN did not return with a different IP within 120s")
            return False
        if len(self.proxy_list) > 1:
            self._idx = (self._idx + 1) % len(self.proxy_list)
            self.proxy_url = self.proxy_list[self._idx]
            print(f"rotated: proxy #{self._idx + 1}/{len(self.proxy_list)}")
            return True
        return False

def make_browser_config(proxy):
    if not proxy:
        return BrowserConfig(headless=True)
    user = os.environ.get("PROXY_USERNAME") or None
    pwd = os.environ.get("PROXY_PASSWORD") or None
    try:  # newer Crawl4AI
        from crawl4ai import ProxyConfig
        return BrowserConfig(headless=True,
                             proxy_config=ProxyConfig(server=proxy, username=user, password=pwd))
    except (ImportError, TypeError):  # older Crawl4AI
        return BrowserConfig(headless=True, proxy=proxy)

def is_blocked(r):
    if getattr(r, "status_code", None) in BLOCK_STATUSES:
        return True
    err = (getattr(r, "error_message", "") or "").lower()
    if "blocked" in err or "anti-bot" in err:
        return True
    if r.success:
        md = str(r.markdown or "")
        # only short pages: a long article that mentions "captcha" is not a block
        if len(md.strip()) < 2000 and any(m in md.lower() for m in BLOCK_MARKERS):
            return True
    return False

# --- crawling ---------------------------------------------------------------
async def crawl_batch(urls, proxy):
    # fresh browser per batch so connections go through the new exit after rotation
    cfg = CrawlerRunConfig(cache_mode=CacheMode.BYPASS, semaphore_count=CONCURRENCY)
    async with AsyncWebCrawler(config=make_browser_config(proxy)) as crawler:
        return await crawler.arun_many(urls, config=cfg)

async def run_once(rot):
    pending = load_urls()
    if not pending:
        print("no URLs configured")
        return
    rotations = 0
    while pending:
        results = await crawl_batch(pending, rot.proxy_url)
        blocked = []
        for r in results:
            ts = f"{datetime.now():%H:%M:%S}"
            if is_blocked(r):
                print(f"[{ts}] BLOCKED {r.url} (status={getattr(r, 'status_code', None)})")
                blocked.append(r.url)
            elif r.success:
                print(f"[{ts}] {r.url} -> {'updated' if save(r.url, str(r.markdown)) else 'no change'}")
            else:
                print(f"[{ts}] FAILED {r.url}: {r.error_message}")
        if not blocked:
            break
        if not rot.enabled or rotations >= MAX_ROTATIONS:
            print(f"{len(blocked)} URL(s) still blocked; keeping previous files")
            break
        rotations += 1
        await asyncio.sleep(min(60, 5 * 2 ** rotations) + random.uniform(0, 3))
        if not await asyncio.to_thread(rot.rotate):
            print("rotation failed; keeping previous files for blocked URLs")
            break
        pending = blocked  # retry only the blocked ones on the new exit

async def main():
    rot = Rotator()
    mode = "gluetun" if rot.control else ("proxy-list" if len(rot.proxy_list) > 1 else "off")
    print(f"crawler started: interval={INTERVAL_MIN}min rotation={mode}")
    while True:
        try:
            await run_once(rot)
        except Exception as e:
            print("Run error:", e)
        await asyncio.sleep(INTERVAL_MIN * 60)

asyncio.run(main())

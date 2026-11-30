import asyncio, re, os, hashlib
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse
from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode

OUT_DIR = Path(os.environ.get("CRAWL_OUT", "/data"))
INTERVAL_MIN = int(os.environ.get("INTERVAL_MIN", "30"))
KEEP_HISTORY = os.environ.get("KEEP_HISTORY", "false").lower() == "true"
URLS_FILE = Path("/app/urls.txt")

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

def save(url, md):
    name = slug(url)
    latest = OUT_DIR / f"{name}.md"
    if latest.exists() and hashlib.sha256(latest.read_bytes()).hexdigest() == hashlib.sha256(md.encode()).hexdigest():
        return False
    latest.write_text(md, encoding="utf-8")
    if KEEP_HISTORY:
        hist = OUT_DIR / "history" / name
        hist.mkdir(parents=True, exist_ok=True)
        (hist / f"{datetime.now():%Y%m%d_%H%M%S}.md").write_text(md, encoding="utf-8")
    return True

async def run_once(crawler):
    urls = load_urls()
    if not urls:
        print("no URLs configured")
        return
    results = await crawler.arun_many(urls, config=CrawlerRunConfig(cache_mode=CacheMode.BYPASS))
    for r in results:
        ts = f"{datetime.now():%H:%M:%S}"
        if r.success:
            print(f"[{ts}] {r.url} -> {'updated' if save(r.url, str(r.markdown)) else 'no change'}")
        else:
            print(f"[{ts}] FAILED {r.url}: {r.error_message}")

async def main():
    async with AsyncWebCrawler(config=BrowserConfig(headless=True)) as crawler:
        while True:
            try:
                await run_once(crawler)
            except Exception as e:
                print("Run error:", e)
            await asyncio.sleep(INTERVAL_MIN * 60)

asyncio.run(main())

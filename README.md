# crawl4ai-scrapper

A self-contained Docker image that crawls a list of web pages every 30 minutes
with [Crawl4AI](https://github.com/unclecode/crawl4ai), saves each page as a
Markdown file, and serves the files over HTTP with a password. No LLM is
involved in the crawling.

Image: `ghcr.io/fadlan-weaboat/crawl4ai-scraper:latest`

## What it does

- Crawls every URL you give it on a schedule.
- Saves each page as `<domain>_<path>.md` (for example `example_org_docs.md`).
- Only rewrites a file when the page content actually changed.
- Keeps the old file if a crawl fails.
- Serves the output folder over HTTP with basic auth (username `ai`), so an AI,
  script, or other machine can read the files.

## Quick start

### 1. Make a password hash

```bash
docker run --rm caddy:alpine caddy hash-password --plaintext 'your-long-password'
```

Copy the output (it starts with `$2a$14$...`).

### 2. Edit `install.yaml`

Change these values:

| Setting | What to put |
|---|---|
| `URLS` | Comma-separated pages to crawl |
| `CADDY_HASH` | Your hash, with every `$` doubled to `$$` |
| `volumes` (left side) | A writable folder on your server for the `.md` files |
| `ports` (left side) | Change only if 8080 is already used |

### 3. Deploy

- **TrueNAS SCALE:** Apps -> Discover Apps -> Custom App -> Install via YAML,
  then paste the edited `install.yaml`.
- **Docker Compose:** save it as `docker-compose.yml`, then
  `docker compose up -d`.
- **Plain Docker:**

```bash
docker run -d --name crawler --restart unless-stopped --shm-size=1g \
  -p 8080:80 \
  -e INTERVAL_MIN=30 \
  -e URLS="https://example.com,https://example.org/docs" \
  -e 'CADDY_HASH=$2a$14$PASTE_REST_OF_HASH_HERE' \
  -v /your/folder:/data \
  ghcr.io/fadlan-weaboat/crawl4ai-scraper:latest
```

(With single quotes in `docker run`, leave the `$` signs as they are. Only
double them inside YAML.)

### 4. Check it works

The app logs should show lines like `https://example.com -> updated`. Then:

```bash
# list files as JSON
curl -u ai:your-long-password -H "Accept: application/json" http://SERVER_IP:8080/

# read one file
curl -u ai:your-long-password http://SERVER_IP:8080/example_com.md
```

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `URLS` | baked-in `app/urls.txt` | Comma-separated list of pages to crawl |
| `INTERVAL_MIN` | `30` | Minutes between crawls |
| `KEEP_HISTORY` | `false` | `true` saves timestamped copies in `history/` when a page changes |
| `CADDY_HASH` | none (required) | Bcrypt hash of the file-server password |
| `CRAWL_OUT` | `/data` | Output folder inside the container |

To change sites or timing, edit the variables and restart the app. No rebuild
is needed.

## Optional: Slack summaries

If `SLACK_BOT_TOKEN` is set, the container also runs `app/watcher.py`. It watches `/data`, and whenever a page's `.md` file is new or changed it asks an OpenAI-compatible LLM (such as Open WebUI) for a summary and posts it to Slack, with PDF links listed at the end. Leave the token out and nothing extra runs.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SLACK_BOT_TOKEN` | none | Slack bot token (`xoxb-...`); enables the summarizer |
| `SLACK_CHANNEL` | `#all-market-data` | Channel to post in (invite the bot to it) |
| `OPENAI_BASE_URL` | `http://openwebui:8080/api` | Base URL including the API prefix (Open WebUI: `.../api`, vLLM/OpenAI: `.../v1`) |
| `OPENAI_API_KEY` | `EMPTY` | API key (Open WebUI requires a real one) |
| `MODEL_NAME` | none | Model ID, as listed by `{OPENAI_BASE_URL}/models` |
| `PROCESS_EXISTING` | `false` | `true` summarizes files already in `/data` at startup |
| `SOURCE_BASE_URL` | none | Resolves relative PDF links |
| `MAX_INPUT_CHARS` | `300000` | Longer pages are truncated before summarizing |

Processed-file state is kept in `/data/.summarizer/`, so restarts don't re-post unchanged pages. Never put tokens in this repo; set them only in your deployment.

## Letting an AI read the files

The file server uses basic auth: username `ai`, password = the one you hashed.

- Same network or VPN (Tailscale/WireGuard): use `http://SERVER_IP:8080/`.
- Hosted AI that needs a public URL: put it behind HTTPS (a Cloudflare Tunnel
  or a reverse proxy with a domain).
- Don't port-forward port 8080 straight to the internet.

## Updating

Edit a file in this repo and commit to `main`. The GitHub Action rebuilds and
pushes the image. Then on the server:

```bash
docker pull ghcr.io/fadlan-weaboat/crawl4ai-scraper:latest
```

and restart the app. (On TrueNAS, pull from the shell first, since a plain
restart may not re-pull `latest`.)

## Repo layout

```
Dockerfile                    image definition (Python + Crawl4AI + Chromium + Caddy)
Caddyfile                     password-protected file server config
start.sh                      starts Caddy and the crawler
app/crawl.py                  the crawl loop
app/urls.txt                  default URL list (used when URLS is not set)
install.yaml                  deploy file for TrueNAS / Docker Compose
.github/workflows/docker.yml  builds and publishes the image to GHCR
```

## Notes

- The image is public, so `app/urls.txt` and `crawl.py` are readable by anyone.
  Don't put private URLs or secrets in them. Pass those as environment
  variables instead.
- The image is built for x86 (amd64). It won't run natively on ARM devices.
- Respect each site's robots.txt and terms. A 30-minute interval is frequent
  for some sites.
- Pages with ads or timestamps can look "changed" on every crawl, which fills
  `history/` quickly if `KEEP_HISTORY=true`.

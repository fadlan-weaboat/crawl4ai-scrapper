FROM python:3.11-slim
LABEL org.opencontainers.image.source=https://github.com/fadlan-weaboat/crawl4ai-scrapper
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 CRAWL_OUT=/data

COPY --from=caddy:alpine /usr/bin/caddy /usr/local/bin/caddy

RUN pip install crawl4ai
RUN crawl4ai-setup || true
RUN playwright install --with-deps chromium
RUN pip install requests slack-sdk watchdog

COPY Caddyfile /etc/caddy/Caddyfile
COPY start.sh /usr/local/bin/start.sh
RUN chmod +x /usr/local/bin/start.sh

WORKDIR /app
COPY app/ /app/

EXPOSE 80
CMD ["start.sh"]

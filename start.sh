#!/bin/sh
caddy run --config /etc/caddy/Caddyfile --adapter caddyfile &
exec python /app/crawl.py

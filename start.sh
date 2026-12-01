#!/bin/sh
caddy run --config /etc/caddy/Caddyfile --adapter caddyfile &

# Optional Slack summarizer: only starts when SLACK_BOT_TOKEN is set.
if [ -n "$SLACK_BOT_TOKEN" ]; then
  echo "Slack summarizer enabled"
  (
    while true; do
      python /app/watcher.py
      echo "watcher exited; restarting in 30s"
      sleep 30
    done
  ) &
else
  echo "SLACK_BOT_TOKEN not set; Slack summarizer disabled"
fi

exec python /app/crawl.py

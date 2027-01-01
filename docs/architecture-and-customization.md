# Architecture & Customization Guide

## Alert Pipeline

1. `kol_alert_bot.py` connects to `wss://api.xanguard.tech/v1/dt/realtime/ws`, completes `HELLO` (`op: 10`) -> `LOGIN` (`op: 2`) -> `READY` (`op: 4`), and maintains `HEARTBEAT` (`op: 1`).
2. Every `twitter.post.new` and `twitter.post.update` is scanned for Solana (`Base58`) and EVM (`0x...`) contract addresses across `data.text`, `data.ocr_text`, and `data.extracted_cas`.
3. Detected tokens are enriched via DexScreener and routed to stdout, Telegram, and/or Discord webhooks.
4. `twitter.following.new` and `twitter.tweet.deleted` events emit formatted VIP follow and deletion alerts.

## Environment Variables

```bash
XANGUARD_API_KEY=dt_your_api_key_here
TELEGRAM_BOT_TOKEN=optional_bot_token
TELEGRAM_CHAT_ID=optional_chat_id
DISCORD_WEBHOOK_URL=optional_discord_webhook
```

## Run Independent Snowflake Latency Benchmark

```bash
python3 verify_latency.py --duration 300
```

Excludes `replayed: true` and `twitter.post.update` frames automatically so latency percentiles (`p25`, `p50`, `p95`, `p99`) reflect live tweet delivery only.

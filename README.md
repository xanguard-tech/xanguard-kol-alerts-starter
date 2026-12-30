# Xanguard KOL Alerts Starter & Snowflake Latency Verifier

Open-source Python starter bot and reproducible X Snowflake latency benchmark for [Xanguard](https://xanguard.tech/b2b/), a real-time X (Twitter) WebSocket and REST API.

- **Measured B2B WebSocket 7-day baseline (30/12/2026 13:01 UTC, [speed.json](https://xanguard.tech/speed.json)):** `p25 = 168 ms`, **`p50 (median) = 196 ms`**, `p90 = 338 ms`, **`p95 = 411 ms`**, **`p99 = 602 ms`**, `74.3%` under 250 ms, `97.5%` under 500 ms, **`99.9%` under 1 second** across `n = 219,990` tweets and `2,458` tracked handles, with **`100.0%` 30-day and 90-day uptime** (`0` incidents).
- **Pricing:** Flat-rate B2B plans start at `$49/mo` (`10` handles), `$99/mo` (`25`), `$129/mo` (`50`), up to `10,000` handles, paid in SOL with no auto-renew ([pricing](https://xanguard.tech/b2b/pricing/)). Free 24-hour evaluation keys are available via [@Xanguard_Support_bot](https://t.me/Xanguard_Support_bot) or [xanguard.tech/contact/](https://xanguard.tech/contact/).

## What Is Included

1. `kol_alert_bot.py`: Reconnecting Python client delivering Solana/EVM contract-address alerts (post text plus image OCR `extracted_cas` and `ocr_text`), DexScreener market summaries, VIP follow alerts (`twitter.following.new`), and deleted-tweet alerts (`twitter.tweet.deleted`) to stdout, Telegram, and/or Discord webhooks.
2. `verify_latency.py`: Reproducible end-to-end latency verifier using X's own 64-bit Snowflake tweet ID timestamp formula so you do not have to trust vendor-reported clocks.
3. `tests/test_helpers.py`: Zero-network unit tests covering Snowflake decoding, CA extraction, `d.code` disconnect handling, `evt_` cursor guards, and `tweet_id: null` delete handling.

## Quickstart

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env with your dt_ API key
export $(grep -v '^#' .env | xargs)
python3 kol_alert_bot.py
```

Run the offline unit tests without an API key:

```bash
python3 -m unittest discover -s tests -v
```

## Reproducible Snowflake Latency Benchmark

Every public X post ID embeds X's creation millisecond in its upper bits:

```text
snowflake_created_ms = (int(tweet_id) >> 22) + 1288834974657
```

Run `verify_latency.py` from any NTP-synced machine:

```bash
XANGUARD_API_KEY=dt_your_key python3 verify_latency.py \
  --region us-east-1 \
  --samples 50 \
  --enable-timing \
  --out latency-samples.jsonl
```

1. **Clock-offset sanity check:** Measures local clock offset against the HTTPS UTC `Date` header on `https://xanguard.tech/speed.json` and warns if skew exceeds 1,500 ms.
2. **E2E vs server detection vs ocean transit:** With `--enable-timing`, the script separates `e2e_ms` (`client_receive_ms - snowflake_created_ms`), `server_detect_ms` (`data.received_at - snowflake_created_ms`), and `wire_ms` (`client_receive_ms - data.sent_at`).
3. **Clean sample filter:** Excludes `replayed`, `delayed`, and `twitter.post.update` frames.
4. **OCR flag note:** Passing `--enable-timing` sets `ocr_mode: "off"` by default, which also disables Phase-2 media recovery when an initial alert arrives with empty `media`. Pass `--keep-ocr` to leave your current OCR setting unchanged.

Compare your JSON summary directly against hourly rolling telemetry at [https://xanguard.tech/speed.json](https://xanguard.tech/speed.json).

## Critical Protocol Rules (Implemented Here)

1. **Replay caveat (`late_delivery`):** Replayed tweets older than 30 seconds are silently dropped on reconnect unless `late_delivery` is enabled (`PATCH /v1/dt/late-delivery {"enabled": true}` or `/late on` in `@B2B_Xanguard_bot`). Non-tweet ledger events replay up to 15 minutes with no `replayed` flag. Set `ENABLE_LATE_DELIVERY=1` in `kol_alert_bot.py` to opt in at startup.
2. **`evt_` cursor prefix:** Native `/v1/dt/realtime/ws` `LOGIN.d.since_id` requires the `evt_` prefix (for example `evt_1900000000000000001`). Bare numeric tweet IDs are accepted only on `/twitter/tweet/websocket?since_id=`. Advance `since_id` only on `twitter.post.new` events where `event_id` starts with `evt_` (never on `twitter.post.update`, `evt_del_*`, or `evt_sp_*`).
3. **Disconnect handling (`d.code`, not `d.reason`):** Always branch on `d.code`.
   1. Fatal (stop reconnecting): `key_missing`, `key_malformed`, `key_unknown`, `key_expired`, `key_deactivated`, `login_invalid`, `subscription_expired`.
   2. Temporary backoff (sleep `d.retry_after` seconds): `key_blocked`, `ip_blocked`, `too_many_connections`.
   3. Handshake warning: 5 failed handshakes within 60 seconds (wrong or empty key, malformed `LOGIN`, 15-second `login_timeout`, or a non-text frame sent before `LOGIN`) trigger a 1-hour IP block.
4. **Deduplication:** Deduplicate tweets by `event_id`, follow events by `event_id + ":" + data.id`, and deleted tweets by `event_id + ":" + data.tweet_id` only when `data.tweet_id` is non-null.
5. **REST auth:** Send `Authorization: Bearer <KEY>` or `X-API-Key: <KEY>`. Never send `?api_key=` on REST (returns HTTP `401 key_in_query`).

## Links

1. [B2B WebSocket & API Docs](https://docs.xanguard.tech/b2b/)
2. [B2B Pricing](https://xanguard.tech/b2b/pricing/)
3. [Live Speed & Uptime Telemetry](https://xanguard.tech/speed/)
4. [Drop-In twitterapi.io Migration](https://xanguard.tech/migrate/twitterapi-io/)
5. [Contact / 24h Evaluation Key](https://xanguard.tech/contact/)

## License

MIT. See [LICENSE](LICENSE). Not affiliated with X Corp.

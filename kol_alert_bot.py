#!/usr/bin/env python3
"""Real-time Twitter/X KOL Alert Bot (Text + Image OCR CAs, VIP Follows, Deleted Tweets)."""

from __future__ import annotations

import asyncio
from collections import deque
import html
import json
import os
import random
import re
import time
from typing import Any

import httpx
import websockets

DEFAULT_BASE_URL = "https://api.xanguard.tech"
DEFAULT_WS_URL = "wss://api.xanguard.tech/v1/dt/realtime/ws"

SOL_RE = re.compile(r"\b[1-9A-HJ-NP-Za-km-z]{32,44}\b")
EVM_RE = re.compile(r"\b0x[a-fA-F0-9]{40}\b")

FATAL_CODES = frozenset(
    {
        "key_missing",
        "key_malformed",
        "key_unknown",
        "key_expired",
        "key_deactivated",
        "login_invalid",
        "subscription_expired",
    }
)
RETRY_AFTER_CODES = frozenset(
    {
        "key_blocked",
        "ip_blocked",
        "too_many_connections",
    }
)


class FatalDisconnect(RuntimeError):
    """Raised when the server rejects credentials or subscription and reconnecting must stop."""


def classify_disconnect(payload: dict[str, Any]) -> tuple[str, float | None]:
    """Return ('fatal', None), ('retry_after', seconds), or ('reconnect', None) using d.code."""
    code = str(payload.get("code") or "").strip()
    if code in FATAL_CODES:
        return ("fatal", None)
    if code in RETRY_AFTER_CODES:
        raw_retry = payload.get("retry_after")
        try:
            wait_s = max(1.0, float(raw_retry)) if raw_retry is not None else 60.0
        except (TypeError, ValueError):
            wait_s = 60.0
        return ("retry_after", wait_s)
    return ("reconnect", None)


def should_advance_cursor(event_name: str, event_id: str) -> bool:
    """Only advance native LOGIN.since_id on twitter.post.new events carrying the evt_ prefix."""
    return event_name == "twitter.post.new" and isinstance(event_id, str) and event_id.startswith("evt_")


def delete_dedupe_key(event_id: str, data: dict[str, Any]) -> str | None:
    """Return a dedupe key for deleted tweets, or None when tweet_id is null so unresolved deletes are not collapsed."""
    tweet_id = data.get("tweet_id")
    if tweet_id is None or str(tweet_id).strip() == "":
        return None
    return f"{event_id}:{tweet_id}"


def extract_contracts(text: str | None, ocr_cas: list[str] | None, ocr_text: str | None) -> list[str]:
    """Extract unique EVM and Solana contract addresses from post text and image OCR output."""
    found: list[str] = []
    for raw in (text or "", ocr_text or "", " ".join(ocr_cas or [])):
        for match in EVM_RE.findall(raw) + SOL_RE.findall(raw):
            if match not in found:
                found.append(match)
    return found


async def fetch_dex_summary(http: httpx.AsyncClient, ca: str) -> str:
    try:
        r = await http.get(f"https://api.dexscreener.com/latest/dex/tokens/{ca}", timeout=3.0)
        r.raise_for_status()
        pairs = (r.json() or {}).get("pairs") or []
        if not pairs:
            return f"<code>{html.escape(ca)}</code>"
        top = max(pairs, key=lambda p: float((p.get("liquidity") or {}).get("usd") or 0))
        sym = str((top.get("baseToken") or {}).get("symbol") or "TOKEN")
        price = str(top.get("priceUsd") or "?")
        mcap = float(top.get("fdv") or top.get("marketCap") or 0)
        liq = float((top.get("liquidity") or {}).get("usd") or 0)
        url = str(top.get("url") or f"https://dexscreener.com/search?q={ca}")
        return (
            f"<b>{html.escape(sym)}</b> (${html.escape(price)} | MCap ${mcap:,.0f} | Liq ${liq:,.0f}) "
            f'<a href="{html.escape(url, quote=True)}">DexScreener</a>\n'
            f"<code>{html.escape(ca)}</code>"
        )
    except Exception:
        return f"<code>{html.escape(ca)}</code>"


async def notify(
    http: httpx.AsyncClient,
    html_msg: str,
    plain_msg: str,
    tg_token: str,
    tg_chat: str,
    discord_webhook: str,
) -> None:
    print(plain_msg, flush=True)
    if tg_token and tg_chat:
        resp = await http.post(
            f"https://api.telegram.org/bot{tg_token}/sendMessage",
            json={
                "chat_id": tg_chat,
                "text": html_msg,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
        )
        if resp.status_code >= 400:
            print(f"Telegram delivery warning: HTTP {resp.status_code}", flush=True)
    if discord_webhook:
        resp = await http.post(discord_webhook, json={"content": plain_msg[:1950]})
        if resp.status_code >= 400:
            print(f"Discord delivery warning: HTTP {resp.status_code}", flush=True)


async def enable_late_delivery(http: httpx.AsyncClient, base_url: str, api_key: str) -> None:
    headers = {"Authorization": f"Bearer {api_key}", "X-API-Key": api_key}
    resp = await http.patch(
        f"{base_url.rstrip('/')}/v1/dt/late-delivery",
        headers=headers,
        json={"enabled": True},
    )
    resp.raise_for_status()
    print("Enabled late_delivery=true (full 15-minute tweet replay and up to 24h delayed recovery).", flush=True)


def handle_server_disconnect(payload: dict[str, Any]) -> float | None:
    action, wait_s = classify_disconnect(payload)
    code = payload.get("code") or "unknown"
    msg = payload.get("message") or payload.get("reason") or "Server disconnect"
    if action == "fatal":
        raise FatalDisconnect(f"Fatal disconnect ({code}): {msg}")
    if action == "retry_after" and wait_s is not None:
        print(f"Temporary disconnect ({code}): sleeping {wait_s:.0f}s before reconnecting ({msg})", flush=True)
        return wait_s
    print(f"Server disconnect ({code}): {msg}", flush=True)
    return None


async def run() -> None:
    api_key = os.environ.get("XANGUARD_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("Set XANGUARD_API_KEY=dt_... before running kol_alert_bot.py")

    ws_url = os.environ.get("XANGUARD_WS_URL", DEFAULT_WS_URL).strip() or DEFAULT_WS_URL
    base_url = os.environ.get("XANGUARD_BASE_URL", DEFAULT_BASE_URL).strip() or DEFAULT_BASE_URL
    tg_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    discord_webhook = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    late_flag = os.environ.get("ENABLE_LATE_DELIVERY", "").strip().lower() in {"1", "true", "yes"}

    seen: set[str] = set()
    order: deque[str] = deque()
    last_event_id: str | None = None
    backoff = 1.0

    def once(key: str) -> bool:
        if key in seen:
            return False
        seen.add(key)
        order.append(key)
        if len(order) > 10_000:
            seen.discard(order.popleft())
        return True

    async with httpx.AsyncClient(timeout=10.0) as http:
        if late_flag:
            await enable_late_delivery(http, base_url, api_key)
        else:
            print(
                "Note: late_delivery is not toggled on startup. Tweets older than 30 seconds are dropped on "
                "reconnect unless late_delivery is enabled (set ENABLE_LATE_DELIVERY=1 or call PATCH /v1/dt/late-delivery).",
                flush=True,
            )

        while True:
            retry_override_s: float | None = None
            try:
                async with websockets.connect(ws_url) as ws:
                    hello = json.loads(await ws.recv())
                    if hello.get("op") == 3:
                        retry_override_s = handle_server_disconnect(hello.get("d") or {})
                    elif hello.get("op") == 10:
                        hb_s = float((hello.get("d") or {}).get("heartbeat_interval", 30_000)) / 1000.0
                        login_d: dict[str, Any] = {"api_key": api_key}
                        if last_event_id:
                            login_d["since_id"] = last_event_id
                        await ws.send(json.dumps({"op": 2, "d": login_d}))
                        state = {"last_ack": time.monotonic()}
                        hb_task: asyncio.Task[None] | None = None

                        async def heartbeat() -> None:
                            try:
                                while True:
                                    await asyncio.sleep(hb_s)
                                    if time.monotonic() - state["last_ack"] > 2 * hb_s + 5.0:
                                        await ws.close()
                                        return
                                    await ws.send(json.dumps({"op": 1}))
                            except websockets.ConnectionClosed:
                                return

                        try:
                            async for raw in ws:
                                msg = json.loads(raw)
                                op = msg.get("op")
                                if op == 11:
                                    state["last_ack"] = time.monotonic()
                                elif op == 4:
                                    backoff = 1.0
                                    state["last_ack"] = time.monotonic()
                                    if hb_task is None:
                                        hb_task = asyncio.create_task(heartbeat())
                                    d = msg.get("d") or {}
                                    print(
                                        f"READY: watching {d.get('handles')}/{d.get('max_handles')} handles "
                                        f"(modules={d.get('modules')})",
                                        flush=True,
                                    )
                                elif op == 0:
                                    d = msg.get("d") or {}
                                    ev = str(d.get("event") or "")
                                    eid = str(d.get("event_id") or "")
                                    data = d.get("data") or {}
                                    handle = str((d.get("task_info") or {}).get("handle") or "unknown")

                                    if should_advance_cursor(ev, eid):
                                        last_event_id = eid

                                    if ev in ("twitter.post.new", "twitter.post.update"):
                                        tid = str(data.get("id") or "")
                                        cas = extract_contracts(
                                            data.get("text"),
                                            data.get("extracted_cas"),
                                            data.get("ocr_text"),
                                        )
                                        if cas and once(f"ca:{tid}:{','.join(cas)}"):
                                            boxes = [await fetch_dex_summary(http, c) for c in cas[:3]]
                                            src_tag = " [OCR]" if data.get("extracted_cas") else ""
                                            link = f"https://x.com/{handle}/status/{tid}"
                                            snippet = (data.get("text") or "")[:280]
                                            await notify(
                                                http,
                                                f"<b>@{html.escape(handle)}</b> posted CA{src_tag} "
                                                f'(<a href="{html.escape(link, quote=True)}">tweet</a>)\n'
                                                + "\n".join(boxes)
                                                + f"\n\n{html.escape(snippet)}",
                                                f"[@{handle}] CA{src_tag}: {', '.join(cas)} | {link}",
                                                tg_token,
                                                tg_chat,
                                                discord_webhook,
                                            )
                                    elif ev == "twitter.following.new":
                                        target_id = str(data.get("id") or "")
                                        if once(f"{eid}:{target_id}"):
                                            target = str(data.get("handle") or "")
                                            followers = data.get("followers") or 0
                                            bio = str(data.get("bio") or "")
                                            await notify(
                                                http,
                                                f"<b>@{html.escape(handle)}</b> followed <b>@{html.escape(target)}</b> "
                                                f"({followers} followers)\n{html.escape(bio)}",
                                                f"[@{handle}] followed @{target} ({followers} followers)",
                                                tg_token,
                                                tg_chat,
                                                discord_webhook,
                                            )
                                    elif ev == "twitter.tweet.deleted":
                                        dkey = delete_dedupe_key(eid, data)
                                        if dkey is not None and not once(dkey):
                                            continue
                                        tid_display = str(data.get("tweet_id") or "unresolved")
                                        text_display = str(data.get("text") or "(text unavailable)")
                                        await notify(
                                            http,
                                            f"<b>@{html.escape(handle)}</b> deleted tweet "
                                            f"<code>{html.escape(tid_display)}</code>:\n{html.escape(text_display)}",
                                            f"[@{handle}] deleted tweet {tid_display}: {text_display}",
                                            tg_token,
                                            tg_chat,
                                            discord_webhook,
                                        )
                                elif op == 3:
                                    retry_override_s = handle_server_disconnect(msg.get("d") or {})
                                    break
                        finally:
                            if hb_task is not None:
                                hb_task.cancel()
                                await asyncio.gather(hb_task, return_exceptions=True)
            except FatalDisconnect as exc:
                raise SystemExit(str(exc))
            except (websockets.ConnectionClosed, websockets.exceptions.InvalidHandshake, OSError) as exc:
                print(f"Socket closed ({exc}), reconnecting with since_id={last_event_id}...", flush=True)

            if retry_override_s is not None:
                await asyncio.sleep(retry_override_s)
                continue

            await asyncio.sleep(backoff + random.uniform(0.0, 0.5))
            backoff = min(backoff * 2.0, 30.0)


if __name__ == "__main__":
    asyncio.run(run())

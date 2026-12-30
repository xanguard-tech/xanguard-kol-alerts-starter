#!/usr/bin/env python3
"""
Reproducible X/Twitter WebSocket Latency Verifier (Snowflake ID -> Client Receipt).

Usage:
  XANGUARD_API_KEY=dt_... python3 verify_latency.py --region us-east-1 --samples 50 --enable-timing --out results.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
from email.utils import parsedate_to_datetime
import json
import math
import os
import time
from typing import Any

import httpx
import websockets

TWITTER_EPOCH_MS = 1_288_834_974_657
DEFAULT_WS_URL = "wss://api.xanguard.tech/v1/dt/realtime/ws"
DEFAULT_BASE_URL = "https://api.xanguard.tech"
SPEED_JSON_URL = "https://xanguard.tech/speed.json"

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


def snowflake_ms(tweet_id: str | int) -> int:
    """Decode X creation timestamp (epoch ms) from a 64-bit Snowflake tweet ID."""
    return (int(tweet_id) >> 22) + TWITTER_EPOCH_MS


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return float("nan")
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return sorted_vals[lo]
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (idx - lo)


def format_disconnect_exit(payload: dict[str, Any]) -> str:
    code = str(payload.get("code") or "unknown")
    msg = str(payload.get("message") or payload.get("reason") or "Server disconnect")
    if code in RETRY_AFTER_CODES:
        retry_after = payload.get("retry_after")
        return f"Temporary disconnect ({code}): retry after {retry_after}s. {msg}"
    if code in FATAL_CODES:
        return f"Fatal disconnect ({code}): {msg}"
    return f"Disconnected by server ({code}): {msg}"


async def check_clock_offset_ms() -> float | None:
    """Rough clock-offset sanity check against HTTPS UTC Date header (1-second resolution)."""
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            t0 = time.time() * 1000.0
            r = await client.head(SPEED_JSON_URL)
            t1 = time.time() * 1000.0
            date_hdr = r.headers.get("Date")
            if not date_hdr:
                return None
            remote_ms = parsedate_to_datetime(date_hdr).timestamp() * 1000.0
            return ((t0 + t1) / 2.0) - remote_ms
    except Exception:
        return None


async def apply_low_latency_preset(api_key: str, base_url: str, keep_ocr: bool) -> None:
    headers = {"Authorization": f"Bearer {api_key}", "X-API-Key": api_key}
    async with httpx.AsyncClient(base_url=base_url.rstrip("/"), headers=headers, timeout=10.0) as client:
        r1 = await client.patch("/v1/dt/immediate", json={"immediate": True, "timing": True})
        r1.raise_for_status()
        if not keep_ocr:
            print(
                "WARNING: Setting ocr_mode='off' also disables Phase-2 media recovery when an initial alert "
                "arrives with empty media. Pass --keep-ocr to leave your current OCR mode unchanged.",
                flush=True,
            )
            r2 = await client.patch("/v1/dt/ocr", json={"mode": "off"})
            r2.raise_for_status()


def summarize_percentiles(values: list[float]) -> dict[str, float]:
    sorted_vals = sorted(values)
    return {
        "p25": round(percentile(sorted_vals, 25), 1),
        "p50": round(percentile(sorted_vals, 50), 1),
        "p90": round(percentile(sorted_vals, 90), 1),
        "p95": round(percentile(sorted_vals, 95), 1),
        "p99": round(percentile(sorted_vals, 99), 1),
    }


async def run_benchmark(args: argparse.Namespace) -> None:
    api_key = os.environ.get("XANGUARD_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("Set XANGUARD_API_KEY=dt_... before running verify_latency.py")

    if args.enable_timing:
        await apply_low_latency_preset(api_key, args.base_url, keep_ocr=args.keep_ocr)
        ocr_note = "kept unchanged" if args.keep_ocr else "ocr_mode=off"
        print(f"Applied low-latency preset: immediate=true, timing=true, {ocr_note}", flush=True)

    clock_off = await check_clock_offset_ms()
    if clock_off is not None and abs(clock_off) > 1500:
        print(
            f"WARNING: Local system clock differs from HTTPS UTC Date by ~{clock_off:.0f} ms. "
            "Sync NTP/chrony before trusting E2E latency results!",
            flush=True,
        )

    rows: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    started = time.time()
    out_fh = open(args.out, "w", encoding="utf-8") if args.out else None

    try:
        async with websockets.connect(args.ws_url) as ws:
            hello = json.loads(await ws.recv())
            if hello.get("op") == 3:
                raise SystemExit(format_disconnect_exit(hello.get("d") or {}))
            if hello.get("op") != 10:
                raise SystemExit(f"Unexpected initial frame: {hello}")

            hb_s = float((hello.get("d") or {}).get("heartbeat_interval", 30_000)) / 1000.0
            await ws.send(json.dumps({"op": 2, "d": {"api_key": api_key}}))
            hb_task: asyncio.Task[None] | None = None

            async def hb() -> None:
                try:
                    while True:
                        await asyncio.sleep(hb_s)
                        await ws.send(json.dumps({"op": 1}))
                except websockets.ConnectionClosed:
                    return

            try:
                async for raw in ws:
                    recv_ms = int(time.time() * 1000)
                    msg = json.loads(raw)
                    op = msg.get("op")
                    if op == 4:
                        if hb_task is None:
                            hb_task = asyncio.create_task(hb())
                        d = msg.get("d") or {}
                        print(
                            f"Connected (region={args.region}, handles={d.get('handles')}, target_samples={args.samples})",
                            flush=True,
                        )
                    elif op == 3:
                        raise SystemExit(format_disconnect_exit(msg.get("d") or {}))
                    elif op == 0:
                        d = msg.get("d") or {}
                        # Exclude replayed, delayed, and twitter.post.update frames from live latency stats.
                        if d.get("event") != "twitter.post.new" or d.get("replayed") or d.get("delayed"):
                            continue
                        data = d.get("data") or {}
                        tid = str(data.get("id") or "")
                        if not tid.isdigit() or tid in seen_ids:
                            continue
                        seen_ids.add(tid)

                        sf_ms = snowflake_ms(tid)
                        e2e_ms = recv_ms - sf_ms
                        if e2e_ms < 0 or e2e_ms > 30_000:
                            continue

                        srv_recv = data.get("received_at")
                        srv_sent = data.get("sent_at")
                        srv_detect_ms = (int(srv_recv) - sf_ms) if isinstance(srv_recv, (int, float)) else None
                        wire_ms = (recv_ms - int(srv_sent)) if isinstance(srv_sent, (int, float)) else None
                        handle = (d.get("task_info") or {}).get("handle") or (data.get("author") or {}).get("handle")

                        row = {
                            "sample": len(rows) + 1,
                            "region": args.region,
                            "tweet_id": tid,
                            "handle": handle,
                            "type": data.get("type"),
                            "publish_ts_source": "x_snowflake_id_bitshift_22",
                            "snowflake_created_ms": sf_ms,
                            "server_received_ms": srv_recv,
                            "server_sent_ms": srv_sent,
                            "client_receive_ms": recv_ms,
                            "e2e_ms": e2e_ms,
                            "server_detect_ms": srv_detect_ms,
                            "wire_ms": wire_ms,
                        }
                        rows.append(row)
                        if out_fh:
                            out_fh.write(json.dumps(row) + "\n")
                            out_fh.flush()

                        det_str = (
                            f" | server_detect={srv_detect_ms}ms wire={wire_ms}ms"
                            if srv_detect_ms is not None
                            else ""
                        )
                        print(
                            f"[{len(rows)}/{args.samples}] @{handle} ({data.get('type')}) "
                            f"id={tid} e2e={e2e_ms}ms{det_str}",
                            flush=True,
                        )

                        if len(rows) >= args.samples or (args.duration and (time.time() - started) >= args.duration):
                            break
            finally:
                if hb_task is not None:
                    hb_task.cancel()
                    await asyncio.gather(hb_task, return_exceptions=True)
    finally:
        if out_fh:
            out_fh.close()

    if not rows:
        print("No live twitter.post.new samples captured during window.")
        return

    e2e_vals = [float(r["e2e_ms"]) for r in rows]
    e2e_sorted = sorted(e2e_vals)
    srv_vals = [float(r["server_detect_ms"]) for r in rows if r["server_detect_ms"] is not None]
    wire_vals = [float(r["wire_ms"]) for r in rows if r["wire_ms"] is not None]
    handles_seen = sorted({str(r["handle"]) for r in rows})

    e2e_stats = summarize_percentiles(e2e_vals)
    e2e_stats["under_250_pct"] = round(100.0 * sum(x < 250 for x in e2e_sorted) / len(e2e_sorted), 1)
    e2e_stats["under_500_pct"] = round(100.0 * sum(x < 500 for x in e2e_sorted) / len(e2e_sorted), 1)
    e2e_stats["under_1000_pct"] = round(100.0 * sum(x < 1000 for x in e2e_sorted) / len(e2e_sorted), 1)

    summary: dict[str, Any] = {
        "region": args.region,
        "publish_ts_source": "x_snowflake_id_bitshift_22",
        "clock_offset_ms": round(clock_off, 1) if clock_off is not None else None,
        "samples": len(rows),
        "distinct_handles": len(handles_seen),
        "elapsed_sec": round(time.time() - started, 1),
        "e2e_ms": e2e_stats,
        "comparison_url": SPEED_JSON_URL,
    }
    if srv_vals:
        summary["server_detect_ms"] = summarize_percentiles(srv_vals)
    if wire_vals:
        summary["wire_ms"] = summarize_percentiles(wire_vals)

    print("\n=== REPRODUCIBLE BENCHMARK SUMMARY ===")
    print(json.dumps(summary, indent=2))
    print(f"Compare side-by-side against live hourly telemetry: {SPEED_JSON_URL}")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Measure live Twitter/X WebSocket latency against X Snowflake timestamps.")
    p.add_argument("--region", required=True, help="Runner region label, e.g. us-east-1, eu-central-1")
    p.add_argument("--samples", type=int, default=50, help="Stop after N live new-post samples (default: 50)")
    p.add_argument("--duration", type=int, default=0, help="Optional max duration in seconds (0 = until --samples)")
    p.add_argument("--ws-url", default=DEFAULT_WS_URL, help="WebSocket endpoint URL")
    p.add_argument("--base-url", default=DEFAULT_BASE_URL, help="REST API base URL")
    p.add_argument("--enable-timing", action="store_true", help="Enable immediate=true and timing=true via REST first")
    p.add_argument(
        "--keep-ocr",
        action="store_true",
        help="When used with --enable-timing, keep your current ocr_mode (avoiding Phase-2 media recovery impact of ocr_mode='off')",
    )
    p.add_argument("--out", default="latency-samples.jsonl", help="Output JSONL path for raw per-tweet proof")
    return p.parse_args()


if __name__ == "__main__":
    asyncio.run(run_benchmark(parse_args()))

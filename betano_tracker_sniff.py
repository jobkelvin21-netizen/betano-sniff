#!/usr/bin/env python3
"""
betano_tracker_sniff.py — raw capture.

Opens Betano in real Chrome, prints every WebSocket frame the instant it
arrives, and mirrors it to one JSONL file per run. Nothing is filtered or
dropped. Scoping to a single match is opt-in.

Requires:
    py -m pip install playwright msgpack
    py -m playwright install chrome

Usage:
    py betano_tracker_sniff.py
    py betano_tracker_sniff.py --scope
    py betano_tracker_sniff.py --pattern "possession|ball|coord"
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import logging
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from playwright.async_api import async_playwright, Page, WebSocket

RS = "\x1e"
EVENT_ID_RE = re.compile(r"/(\d{6,})/?(?:[?#]|$)")
ID_IN_PAYLOAD_RE = re.compile(
    r'"(?:eventId|matchId|fixtureId|event_id|match_id)"\s*:\s*"?(\d{4,})'
)
COOKIE_SELECTORS = (
    "#onetrust-accept-btn-handler",
    "button:has-text('Accept all')",
    "button:has-text('Accept')",
    "button:has-text('Aceitar')",
    "button:has-text('Aceptar')",
)

log = logging.getLogger("sniff")
PRINT_LIMIT = 800
WRITE_LIMIT = 20000


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def clean_url(raw: str) -> str:
    cleaned = raw.strip().strip("\"'").strip()
    cleaned = re.sub(r"[\u00a0\u200b-\u200d\ufeff]", "", cleaned)
    if cleaned and not re.match(r"^https?://", cleaned, re.I):
        cleaned = "https://" + cleaned
    return cleaned


def sock_label(ws_url: str) -> str:
    path = urlparse(ws_url).path.strip("/")
    parts = [p for p in path.split("/") if p]
    return "/".join(parts[-2:]) or "root"


def split_signalr_binary(buf: bytes) -> list[bytes]:
    records: list[bytes] = []
    i, n = 0, len(buf)
    while i < n:
        if buf[i] != 0x1E:
            i += 1
            continue
        i += 1
        length, shift = 0, 0
        while i < n:
            byte = buf[i]
            i += 1
            length |= (byte & 0x7F) << shift
            if not byte & 0x80:
                break
            shift += 7
        records.append(buf[i : i + length])
        i += length
    return records


def decode_payload(payload) -> list[dict]:
    if isinstance(payload, (bytes, bytearray)):
        out: list[dict] = []
        for record in split_signalr_binary(bytes(payload)):
            try:
                import msgpack

                unpacked = msgpack.unpackb(record, raw=False)
                out.append(unpacked if isinstance(unpacked, dict) else {"_value": unpacked})
                continue
            except Exception:
                pass
            try:
                out.append(json.loads(record.decode("utf-8")))
            except Exception:
                out.append({"_binary": base64.b64encode(record).decode()})
        return out

    out = []
    for chunk in (c.strip() for c in payload.split(RS)):
        if not chunk:
            continue
        try:
            out.append(json.loads(chunk))
        except json.JSONDecodeError:
            out.append({"_unparsed": chunk})
    return out


class Sniffer:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.pattern = re.compile(args.pattern) if args.pattern else None
        self.host = urlparse(args.url).hostname or ""
        self.out_dir = Path(args.outdir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.path = self.out_dir / f"raw-{int(time.time())}.jsonl"
        self.fh = self.path.open("a", encoding="utf-8")
        self.current_id: str | None = args.event
        self.pages: set[Page] = set()
        self.seen = 0
        self.written = 0
        self.sockets = 0
        self.last_url = ""

    # ---- wiring ----------------------------------------------------------

    def attach_page(self, page: Page) -> None:
        if page in self.pages:
            return
        self.pages.add(page)
        page.on("websocket", self._on_ws)

    def _on_ws(self, ws: WebSocket) -> None:
        self.sockets += 1
        label = sock_label(ws.url)
        print(f"\n\033[35m[ws open] {label}  {ws.url}\033[0m", flush=True)
        ws.on("framereceived", lambda p: self._on_frame(ws.url, label, p))
        ws.on("close", lambda _: print(f"\033[90m[ws closed] {label}\033[0m", flush=True))

    # ---- frames ----------------------------------------------------------

    def _on_frame(self, ws_url: str, label: str, payload) -> None:
        try:
            self.seen += 1
            text = (
                payload.decode("utf-8", "replace")
                if isinstance(payload, (bytes, bytearray))
                else payload
            )

            if self.pattern and not self.pattern.search(text):
                return
            if self.args.scope and self.current_id:
                ids = set(ID_IN_PAYLOAD_RE.findall(text))
                if ids and self.current_id not in ids:
                    return

            self.written += 1
            messages = decode_payload(payload)
            record = {
                "ts": stamp(),
                "sock": label,
                "ws": ws_url,
                "event": self.current_id,
                "messages": messages,
                "raw": text[:WRITE_LIMIT],
            }
            self.fh.write(json.dumps(record, ensure_ascii=False) + "\n")
            self.fh.flush()

            for msg in messages:
                head = msg.get("target") or msg.get("type")
                body = json.dumps(msg.get("arguments", msg), ensure_ascii=False)
                print(f"{record['ts']} [{label}] {head} {body[:PRINT_LIMIT]}", flush=True)
        except Exception:
            log.debug("frame handler failed", exc_info=True)

    # ---- loop ------------------------------------------------------------

    async def run(self) -> None:
        print(f"[writing] {self.path.resolve()}", flush=True)
        async with async_playwright() as p:
            ctx = await p.chromium.launch_persistent_context(
                self.args.profile,
                channel=self.args.channel,
                headless=self.args.headless,
                args=["--disable-blink-features=AutomationControlled"],
                viewport={"width": 1440, "height": 900},
            )
            ctx.on("page", self.attach_page)
            page = ctx.pages[0] if ctx.pages else await ctx.new_page()
            self.attach_page(page)

            try:
                try:
                    await page.goto(self.args.url, wait_until="domcontentloaded")
                except Exception as exc:
                    log.warning("navigation failed (%s) — navigate manually", exc)
                await self._dismiss_cookies(page)
                print("\n\033[33mClick the match, then press Pitch. Printing everything.\033[0m\n", flush=True)

                while True:
                    try:
                        url = page.url
                    except Exception:
                        log.warning("browser closed")
                        break
                    if url != self.last_url:
                        self.last_url = url
                        match = EVENT_ID_RE.search(url)
                        if match and match.group(1) != self.current_id:
                            self.current_id = match.group(1)
                            print(f"\033[32m[event {self.current_id}]\033[0m", flush=True)
                    await asyncio.sleep(0.3)
            finally:
                self.fh.close()
                print(f"\n[stats] sockets={self.sockets} frames={self.seen} written={self.written}", flush=True)
                print(f"[file] {self.path.resolve()}", flush=True)
                try:
                    await ctx.close()
                except Exception:
                    pass

    @staticmethod
    async def _dismiss_cookies(page: Page) -> None:
        for selector in COOKIE_SELECTORS:
            try:
                button = page.locator(selector).first
                if await button.is_visible(timeout=1000):
                    await button.click(timeout=1500)
                    await page.wait_for_timeout(400)
                    return
            except Exception:
                continue


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Raw Betano websocket capture.")
    ap.add_argument("--url", default="https://www.betano.ng/")
    ap.add_argument("--event", help="label the run with an event id")
    ap.add_argument("--scope", action="store_true", help="drop frames naming another event")
    ap.add_argument("--pattern", help="regex filter, default none")
    ap.add_argument("--profile", default="./betano-profile")
    ap.add_argument("--outdir", default="./captures")
    ap.add_argument("--channel", default="chrome", choices=("chrome", "chromium", "msedge"))
    ap.add_argument("--headless", action="store_true")
    ap.add_argument("-v", "--verbose", action="store_true")
    return ap


def quiet_loop_handler(loop, context):
    exc = context.get("exception")
    if exc and "Connection closed" in str(exc):
        return
    loop.default_exception_handler(context)


async def amain(args: argparse.Namespace) -> None:
    asyncio.get_running_loop().set_exception_handler(quiet_loop_handler)
    await Sniffer(args).run()


def main() -> int:
    args = build_parser().parse_args()
    args.url = clean_url(args.url)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.WARNING,
        format="%(levelname)s %(message)s",
    )
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        print("\nstopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

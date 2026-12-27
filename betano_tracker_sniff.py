#!/usr/bin/env python3
"""
betano_tracker_sniff.py

Opens the Betano live football page in real Chrome. You click the match you
want. The script watches the URL for the event id, then decodes every
tracker-bearing WebSocket frame for that match to stdout and a JSONL file.

Requires:
    py -m pip install playwright
    py -m playwright install chrome

Usage:
    py betano_tracker_sniff.py
    py betano_tracker_sniff.py --url "https://www.betano.br/pt/live/futebol/"
    py betano_tracker_sniff.py --raw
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
EVENT_ID_RE = re.compile(r"/(?:event|evento|match)/(\d{4,})")
ID_IN_PAYLOAD_RE = re.compile(
    r'"(?:eventId|matchId|fixtureId|event_id|match_id)"\s*:\s*"?(\d{4,})'
)
DEFAULT_PATTERN = (
    r'"(ball|ballpos|coord\w*|dangerous\w*|possession|momentum|'
    r'attack\w*|shot\w*|pitch|tracker|matchState|liveData|stat\w*)"'
)
COOKIE_SELECTORS = (
    "#onetrust-accept-btn-handler",
    "button:has-text('Accept all')",
    "button:has-text('Accept')",
    "button:has-text('Aceitar')",
    "button:has-text('Aceptar')",
)

log = logging.getLogger("sniff")


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def split_signalr_text(payload: str) -> list[str]:
    return [c.strip() for c in payload.split(RS) if c.strip()]


def split_signalr_binary(buf: bytes) -> list[bytes]:
    """SignalR binary framing: 0x1e, varint length, then the record."""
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
    """Turn one frame into a list of message dicts, JSON or MessagePack."""
    if isinstance(payload, (bytes, bytearray)):
        out: list[dict] = []
        for record in split_signalr_binary(bytes(payload)):
            try:
                import msgpack  # optional

                out.append(msgpack.unpackb(record, raw=False))
                continue
            except Exception:
                pass
            try:
                out.append(json.loads(record.decode("utf-8")))
            except Exception:
                out.append({"_binary": base64.b64encode(record).decode()[:400]})
        return out

    out = []
    for chunk in split_signalr_text(payload):
        try:
            out.append(json.loads(chunk))
        except json.JSONDecodeError:
            out.append({"_unparsed": chunk[:500]})
    return out


class Sniffer:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.keyword = None if args.raw else re.compile(args.pattern)
        self.host = urlparse(args.url).hostname or ""
        self.out_dir = Path(args.outdir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.fh = None
        self.current_id: str | None = None
        self.pages: set[Page] = set()
        self.seen = 0
        self.kept = 0
        self.sockets = 0

    # ---- browser wiring -------------------------------------------------

    def attach_page(self, page: Page) -> None:
        if page in self.pages:
            return
        self.pages.add(page)
        page.on("websocket", self._on_ws)
        log.debug("attached to page %s", page.url)

    def _on_ws(self, ws: WebSocket) -> None:
        self.sockets += 1
        host = urlparse(ws.url).hostname or ""
        operator = host == self.host or host.endswith("." + self.host)
        label = "operator" if operator else "third-party"
        log.info("ws open [%s] %s", label, ws.url)
        ws.on("framereceived", lambda p: self._on_frame(ws.url, operator, p))
        ws.on("close", lambda _: log.debug("ws closed %s", ws.url))

    # ---- frame handling -------------------------------------------------

    def _on_frame(self, ws_url: str, operator: bool, payload) -> None:
        try:
            self.seen += 1
            text = (
                payload.decode("utf-8", "replace")
                if isinstance(payload, (bytes, bytearray))
                else payload
            )
            if self.keyword and not self.keyword.search(text):
                return

            scoped = False
            if operator and self.current_id:
                ids = set(ID_IN_PAYLOAD_RE.findall(text))
                scoped = self.current_id in ids
                if ids and not scoped and not self.args.any:
                    return

            for msg in decode_payload(payload):
                self._emit(ws_url, msg, scoped)
        except Exception:
            log.exception("frame handler failed")

    def _emit(self, ws_url: str, msg: dict, scoped: bool) -> None:
        if self.fh is None:
            return
        self.kept += 1
        record = {
            "ts": stamp(),
            "ws": ws_url,
            "scoped": scoped,
            "type": msg.get("type"),
            "target": msg.get("target"),
            "arguments": msg.get("arguments", msg),
        }
        self.fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        self.fh.flush()
        body = json.dumps(record["arguments"], ensure_ascii=False)[:600]
        print(f"{record['ts']}  {record['target'] or record['type']}  {body}", flush=True)

    # ---- output rotation -------------------------------------------------

    def open_for(self, event_id: str) -> None:
        if event_id == self.current_id:
            return
        self.close_file()
        self.current_id = event_id
        path = self.out_dir / f"tracker-{event_id}-{int(time.time())}.jsonl"
        self.fh = path.open("a", encoding="utf-8")
        print(f"\n\033[32m[capturing event {event_id}]\033[0m -> {path.resolve()}", flush=True)

    def close_file(self) -> None:
        if self.fh is not None:
            self.fh.close()
            self.fh = None

    # ---- main loop -------------------------------------------------------

    async def run(self) -> None:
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
                await page.goto(self.args.url, wait_until="domcontentloaded")
                await self._dismiss_cookies(page)
                print("\n\033[33mClick the match you want in the browser window.\033[0m", flush=True)
                print("Waiting for an event page...\n", flush=True)

                deadline = time.time() + self.args.timeout if self.args.timeout else None
                while True:
                    match = EVENT_ID_RE.search(page.url)
                    if match:
                        self.open_for(match.group(1))
                    if deadline and time.time() > deadline:
                        log.warning("timeout waiting for a match click")
                        break
                    await asyncio.sleep(0.4)
            finally:
                self.close_file()
                print(
                    f"\n[stats] sockets={self.sockets} frames={self.seen} kept={self.kept}",
                    flush=True,
                )
                await ctx.close()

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
    ap = argparse.ArgumentParser(description="Capture Betano tracker websocket frames.")
    ap.add_argument("--url", default="https://www.betano.co/en/live/soccer/")
    ap.add_argument("--pattern", default=DEFAULT_PATTERN)
    ap.add_argument("--raw", action="store_true", help="no keyword filter")
    ap.add_argument("--any", action="store_true", help="keep unscoped operator frames")
    ap.add_argument("--profile", default="./betano-profile")
    ap.add_argument("--outdir", default="./captures")
    ap.add_argument("--channel", default="chrome", choices=("chrome", "chromium", "msedge"))
    ap.add_argument("--headless", action="store_true")
    ap.add_argument("--timeout", type=int, default=180, help="seconds to wait for a click")
    ap.add_argument("-v", "--verbose", action="store_true")
    return ap


def main() -> int:
    args = build_parser().parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(message)s",
    )
    try:
        asyncio.run(Sniffer(args).run())
    except KeyboardInterrupt:
        print("\nstopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

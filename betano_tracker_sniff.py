#!/usr/bin/env python3
"""
betano_tracker_sniff.py — capture + inline decode.

Opens Betano in real Chrome, prints every WebSocket frame the instant it
arrives, decodes base64/binary blobs inline, and mirrors everything to disk.

Requires:
    py -m pip install playwright msgpack brotli lz4
    py -m playwright install chrome

Usage:
    py betano_tracker_sniff.py --sock statsstream
    py betano_tracker_sniff.py --sock statsstream --event 96609520
    py betano_tracker_sniff.py --no-decode
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import binascii
import gzip
import hashlib
import json
import logging
import re
import sys
import time
import zlib
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from playwright.async_api import async_playwright, Page, WebSocket

RS = "\x1e"
EVENT_ID_RE = re.compile(r"/(\d{6,})/?(?:[?#]|$)")
ID_IN_PAYLOAD_RE = re.compile(
    r'"(?:eventId|matchId|fixtureId|event_id|match_id)"\s*:\s*"?(\d{4,})'
)
B64_RE = re.compile(r"^[A-Za-z0-9+/=_-]{48,}$")
COOKIE_SELECTORS = (
    "#onetrust-accept-btn-handler",
    "button:has-text('Accept all')",
    "button:has-text('Accept')",
    "button:has-text('Aceitar')",
    "button:has-text('Aceptar')",
)

log = logging.getLogger("sniff")
PRINT_LIMIT = 800
DECODE_PRINT = 1200
WRITE_LIMIT = 20000
META_KEYS = (
    "event_type", "event_match_id", "event_provider_type", "official_delay",
    "event_delay", "event_period_id", "minute", "event_match_second",
    "sportsbook", "reason",
)


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def clean_url(raw: str) -> str:
    cleaned = raw.strip().strip("\"'").strip()
    cleaned = re.sub(r"[\u00a0\u200b-\u200d\ufeff]", "", cleaned)
    if cleaned and not re.match(r"^https?://", cleaned, re.I):
        cleaned = "https://" + cleaned
    return cleaned


def sock_label(ws_url: str) -> str:
    parts = [p for p in urlparse(ws_url).path.strip("/").split("/") if p]
    return "/".join(parts[-2:]) or "root"


def walk(obj):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for value in obj.values():
            yield from walk(value)
    elif isinstance(obj, list):
        for value in obj:
            yield from walk(value)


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


def b64_decode(value: str) -> bytes | None:
    padded = value + "=" * (-len(value) % 4)
    for decoder in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            return decoder(padded)
        except Exception:
            continue
    return None


def unpack_blob(raw: bytes) -> list[tuple[str, bytes]]:
    results: list[tuple[str, bytes]] = [("raw", raw)]
    for name, fn in (
        ("zlib", zlib.decompress),
        ("gzip", gzip.decompress),
        ("deflate-raw", lambda b: zlib.decompress(b, -15)),
    ):
        try:
            results.append((name, fn(raw)))
        except Exception:
            pass
    try:
        import brotli

        results.append(("brotli", brotli.decompress(raw)))
    except Exception:
        pass
    try:
        import lz4.frame

        results.append(("lz4", lz4.frame.decompress(raw)))
    except Exception:
        pass
    return results


def printable_runs(data: bytes, minimum: int = 6) -> list[bytes]:
    return re.findall(rb"[\x20-\x7e]{%d,}" % minimum, data)


class Sniffer:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.pattern = re.compile(args.pattern) if args.pattern else None
        self.host = urlparse(args.url).hostname or ""
        self.out_dir = Path(args.outdir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.dec_dir = self.out_dir / f"decoded-{int(time.time())}"
        if args.decode:
            self.dec_dir.mkdir(parents=True, exist_ok=True)
        self.path = self.out_dir / f"raw-{int(time.time())}.jsonl"
        self.fh = self.path.open("a", encoding="utf-8")
        self.current_id: str | None = args.event
        self.pages: set[Page] = set()
        self.seen = 0
        self.written = 0
        self.sockets = 0
        self.blobs = 0
        self.hashes: set[str] = set()

    # ---- wiring ----------------------------------------------------------

    def attach_page(self, page: Page) -> None:
        if page in self.pages:
            return
        self.pages.add(page)
        page.on("websocket", self._on_ws)

    def _on_ws(self, ws: WebSocket) -> None:
        label = sock_label(ws.url)
        if self.args.sock and self.args.sock not in label:
            log.debug("skipping socket %s", label)
            return
        self.sockets += 1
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
                self._print_message(label, msg)
                if self.args.decode:
                    self._decode_message(label, msg)
        except Exception:
            log.debug("frame handler failed", exc_info=True)

    def _print_message(self, label: str, msg: dict) -> None:
        head = msg.get("target") or msg.get("type")
        body = json.dumps(msg.get("arguments", msg), ensure_ascii=False)
        print(f"{stamp()} [{label}] {head} {body[:PRINT_LIMIT]}", flush=True)

        result = msg.get("result")
        if isinstance(result, dict):
            meta = {k: result.get(k) for k in META_KEYS if k in result}
            if meta:
                print(f"    \033[36mmeta {json.dumps(meta)}\033[0m", flush=True)

    def _decode_message(self, label: str, msg: dict) -> None:
        for value in walk(msg):
            if not B64_RE.match(value):
                continue
            digest = hashlib.sha1(value.encode()).hexdigest()[:16]
            if digest in self.hashes:
                continue
            self.hashes.add(digest)

            raw = b64_decode(value)
            if not raw:
                continue

            for method, data in unpack_blob(raw):
                if method == "raw" and data is raw and len(unpack_blob(raw)) > 1:
                    continue
                self.blobs += 1
                name = f"{digest}-{method}"
                (self.dec_dir / f"{name}.bin").write_bytes(data)
                print(
                    f"    \033[32m[blob {name} {len(data)}b via {method}]\033[0m "
                    f"{binascii.hexlify(data[:48]).decode()}",
                    flush=True,
                )
                self._show_decoded(data)
                break

    def _show_decoded(self, data: bytes) -> None:
        try:
            import msgpack

            unpacked = msgpack.unpackb(data, raw=False)
            print(f"      msgpack: {json.dumps(unpacked)[:DECODE_PRINT]}", flush=True)
            return
        except Exception:
            pass
        try:
            print(f"      json: {data.decode()[:DECODE_PRINT]}", flush=True)
            return
        except Exception:
            pass
        for run in printable_runs(data)[:10]:
            print(f"      txt: {run[:160].decode(errors='replace')}", flush=True)

    # ---- loop ------------------------------------------------------------

    async def run(self) -> None:
        print(f"[writing] {self.path.resolve()}", flush=True)
        if self.args.decode:
            print(f"[decoded] {self.dec_dir.resolve()}", flush=True)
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
                print("\n\033[33mClick the match, then press Pitch.\033[0m\n", flush=True)

                while True:
                    try:
                        url = page.url
                    except Exception:
                        log.warning("browser closed")
                        break
                    if url != self.last_url if hasattr(self, "last_url") else True:
                        pass
                    await asyncio.sleep(0.3)
            finally:
                self.fh.close()
                print(
                    f"\n[stats] sockets={self.sockets} frames={self.seen} "
                    f"written={self.written} blobs={self.blobs}",
                    flush=True,
                )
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
    ap = argparse.ArgumentParser(description="Betano websocket capture with inline decoding.")
    ap.add_argument("--url", default="https://www.betano.ng/")
    ap.add_argument("--event", help="label the run with an event id")
    ap.add_argument("--sock", help="only sockets whose path contains this, e.g. statsstream")
    ap.add_argument("--scope", action="store_true", help="drop frames naming another event")
    ap.add_argument("--pattern", help="regex filter on frame text")
    ap.add_argument("--no-decode", dest="decode", action="store_false")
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

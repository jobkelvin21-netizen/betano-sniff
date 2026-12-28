#!/usr/bin/env python3
# py -m pip install playwright lz4
# py contenthub_print.py
import asyncio
import base64
import json
import sys

import lz4.frame
from playwright.async_api import async_playwright

sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def decode(value):
    """Decode every base64/LZ4 string, however deeply nested."""
    if isinstance(value, dict):
        return {k: decode(v) for k, v in value.items()}
    if isinstance(value, list):
        return [decode(v) for v in value]
    if isinstance(value, str) and value.startswith("BCJNG"):
        try:
            data = lz4.frame.decompress(base64.b64decode(value))
            text = data.decode("utf-8", "replace")
        except Exception as exc:
            print("DECODE FAILED:", exc)
            return value
        try:
            return decode(json.loads(text))
        except json.JSONDecodeError:
            return text
    return value


def show(direction, payload):
    if isinstance(payload, bytes):
        print(f"\n{direction} BINARY {base64.b64encode(payload).decode()}",
              flush=True)
        return
    for chunk in payload.split("\x1e"):
        if not chunk:
            continue
        try:
            out = json.dumps(decode(json.loads(chunk)), indent=2,
                             ensure_ascii=False)
        except json.JSONDecodeError:
            out = chunk
        print(f"\n{direction} {out}", flush=True)


def on_ws(ws):
    if "contenthub" not in ws.url:
        return
    print("[ws open]", ws.url, flush=True)
    ws.on("framereceived", lambda p: show("<<", p))
    ws.on("framesent", lambda p: show(">>", p))


async def main():
    async with async_playwright() as p:
        browser = await p.chromium.launch(channel="chrome", headless=False)
        page = await browser.new_page()
        page.on("websocket", on_ws)
        await page.goto("https://www.betano.ng/",
                        wait_until="domcontentloaded")
        print("Open the match.", flush=True)
        while browser.is_connected() and not page.is_closed():
            await page.wait_for_timeout(300)


try:
    asyncio.run(main())
except KeyboardInterrupt:
    print("stopped")

#!/usr/bin/env python3
"""
betano_feed_finder.py - print live whatever feed a match's pitch/tracker uses.

py betano_feed_finder.py --event MATCH_ID
"""
import argparse
import asyncio
import base64
import re
import sys
from datetime import datetime
from urllib.parse import urlparse

from playwright.async_api import async_playwright

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

WIDTH = 300  # characters shown per message

WORDS = re.compile(
    r"pitch|statsstream|tracker|widget|scoreboard|visuali|betradar|sportradar|"
    r"geniussports|betgenius|statscore|lsports|opta|imgarena|matchhub", re.I)


async def run(event):
    def write(tag, url, data=""):
        if isinstance(data, str) and (
                "NewLiveOverviewDiffs" in data
                or data.strip(" \x1e") == '{"type":6}'):
            return  # odds list and keep-alive noise
        if isinstance(data, bytes):
            data = "b64:" + base64.b64encode(data[:1500]).decode()
        now = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        text = " ".join(str(data).split())[:WIDTH]
        print(f"{now} {tag} {urlparse(url).netloc} {text}", flush=True)

    def on_ws(ws):
        write("WS OPEN", ws.url)
        ws.on("framesent", lambda p: write("WS SENT", ws.url, p))

        def received(p):
            write("WS RECV", ws.url, p)

        ws.on("framereceived", received)

    async def on_response(res):
        req = res.request
        kind = req.resource_type
        if kind not in ("xhr", "fetch", "eventsource", "document"):
            return
        match = bool(WORDS.search(res.url))
        if match:
            write(f"HTTP {res.status}", res.url, urlparse(res.url).path)
        if match and kind != "eventsource":
            try:
                write("BODY", res.url, await res.text())
            except Exception:
                pass

    async with async_playwright() as p:
        ctx = await p.chromium.launch_persistent_context(
            "./betano-profile", channel="chrome", headless=False,
            args=["--disable-blink-features=AutomationControlled"],
            viewport={"width": 1440, "height": 900})
        ctx.on("page", lambda pg: pg.on("websocket", on_ws))
        ctx.on("response", on_response)
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        page.on("websocket", on_ws)
        try:
            await page.goto("https://www.betano.ng/",
                            wait_until="domcontentloaded")
        except Exception as exc:
            print("navigate manually:", exc)
        print(f"Open match {event}, press Pitch, wait 3 min. Ctrl+C to stop.")
        while ctx.pages:
            await asyncio.sleep(2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, help="football match ID")
    args = ap.parse_args()
    try:
        asyncio.run(run(args.event))
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()

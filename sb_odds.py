#!/usr/bin/env python3
"""
sb_odds.py - open ONE live match page in real Chrome and print the odds that the page's own
WebSocket (socket.io) pushes.  WebSocket frames only: no DOM reading, no clicking, and this
script never sends anything on the socket - the page subscribes by itself.

    python sb_odds.py "<match url containing sr:match:ID>" [--secs 300] [--only 8,14]

Works with a SportyBet or a football.com match URL.
Needs Google Chrome installed:  pip install playwright
"""
import argparse
import asyncio
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from playwright.async_api import async_playwright

CHROME = os.getenv("SB_CHROME", "/usr/bin/google-chrome")
RAW_LOG = Path.home() / "sb_odds_raw.log"      # first odds frames, untouched, to check the format
RAW_MAX = 150
CHROME_ARGS = ["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu",
               "--disable-blink-features=AutomationControlled", "--mute-audio", "--no-first-run"]


def wat(ts=None):
    t = datetime.fromtimestamp(ts or time.time(), timezone(timedelta(hours=1)))
    return t.strftime("%H:%M:%S.") + f"{t.microsecond // 1000:03d}"


def as_text(x):
    x = getattr(x, "payload", x)
    return x.decode("utf-8", "ignore") if isinstance(x, (bytes, bytearray)) else str(x)


def unwrap(text):
    """socket.io event frame  42["data",{"data":"<json>","type":".."}]  ->  payload, or None"""
    if not text.startswith("42"):
        return None
    try:
        body = json.loads(text[2:])[1]
    except Exception:
        return None
    if isinstance(body, dict) and isinstance(body.get("data"), str):
        try:
            return json.loads(body["data"])
        except Exception:
            return body["data"]
    return body


def find_markets(node, out, depth=0):
    """Every dict that looks like a market: it has an id and a list of outcomes."""
    if depth > 14:
        return
    if isinstance(node, dict):
        if isinstance(node.get("outcomes"), list) and node.get("id") is not None:
            out.append(node)
        node = list(node.values())
    if isinstance(node, list):
        for v in node:
            if isinstance(v, (dict, list)):
                find_markets(v, out, depth + 1)


def fmt(m):
    outs = []
    for o in m.get("outcomes") or []:
        if not isinstance(o, dict):
            continue
        off = str(o.get("isActive", 1)).lower() in ("0", "false")
        outs.append(f"{o.get('id')}={o.get('odds')}" + ("(off)" if off else ""))
    spec = m.get("specifier") or ""
    name = str(m.get("desc") or m.get("name") or "")[:26]
    return (f"mkt {m.get('id')}{(' ' + spec) if spec else ''}  status {m.get('status', '?')}  "
            f"{name}  |  {'  '.join(outs)}")


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("url")
    ap.add_argument("--secs", type=float, default=0, help="stop after this many seconds (0 = until Ctrl+C)")
    ap.add_argument("--only", default="", help="print only these market ids, e.g. 8,14")
    a = ap.parse_args()
    only = {x.strip() for x in a.only.split(",") if x.strip()}
    st = {"ws": 0, "frames": 0, "markets": 0, "raw": 0}

    def on_sent(x):                                  # what the PAGE subscribed to (topics only)
        p = unwrap(as_text(x))
        if isinstance(p, dict) and p.get("topic"):
            print(f"{wat()}  page subscribed: {str(p['topic'])[-70:]}", flush=True)

    def on_recv(x):
        text = as_text(x)
        st["frames"] += 1
        if st["raw"] < RAW_MAX and ("odds" in text or "outcome" in text):
            st["raw"] += 1
            with RAW_LOG.open("a", encoding="utf-8") as fh:
                fh.write(f"{wat()} {text[:6000]}\n")
        ms = []
        find_markets(unwrap(text), ms)
        for m in ms:
            if only and str(m.get("id")) not in only:
                continue
            st["markets"] += 1
            print(f"{wat()}  {fmt(m)}", flush=True)

    def on_ws(ws):
        url = ws.url or ""
        print(f"{wat()}  WebSocket: {url.split('?')[0][:80]}", flush=True)
        if "socket.io" not in url:
            return
        st["ws"] += 1
        ws.on("framesent", on_sent)
        ws.on("framereceived", on_recv)
        ws.on("close", lambda *_: print(f"{wat()}  WebSocket closed", flush=True))

    async with async_playwright() as p:
        kw = {"executable_path": CHROME} if os.path.exists(CHROME) else {"channel": "chrome"}
        browser = await p.chromium.launch(headless=True, args=CHROME_ARGS, **kw)
        major = browser.version.split(".")[0]
        ctx = await browser.new_context(
            user_agent=(f"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                        f"(KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36"),
            viewport={"width": 1280, "height": 900}, locale="en-US")

        async def lite(route):                       # text only: no images / media / fonts
            if route.request.resource_type in ("image", "media", "font"):
                await route.abort()
            else:
                await route.continue_()

        await ctx.route("**/*", lite)
        page = await ctx.new_page()
        page.on("websocket", on_ws)
        try:
            resp = await page.goto(a.url, wait_until="domcontentloaded", timeout=60000)
            print(f"{wat()}  page loaded, HTTP {resp.status if resp else '?'}", flush=True)
        except Exception as e:
            print(f"{wat()}  goto: {type(e).__name__}: {str(e)[:100]}", flush=True)

        t0 = last = time.time()
        warned = False
        while not a.secs or time.time() - t0 < a.secs:
            await asyncio.sleep(1)
            now = time.time()
            if not warned and now - t0 > 25 and not st["frames"]:
                warned = True
                print(f"{wat()}  no odds frames after 25 s - " +
                      ("no socket.io WebSocket was opened: is this a LIVE match URL with sr:match:ID?"
                       if not st["ws"] else "socket open but silent: check the match is live"), flush=True)
            if now - last >= 15:
                last = now
                print(f"{wat()}  -- {st['frames']} frames, {st['markets']} market updates", flush=True)
        await browser.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

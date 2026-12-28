#!/usr/bin/env python3
"""
pip install -U websockets playwright

1) once, on a LIVE match:  python sb_ws.py capture "<match url>"
2) browserless:            python sb_ws.py run
   another match:          python sb_ws.py run --match 123 --tournament 456
"""
import argparse, asyncio, base64, json, re, time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

import websockets

SAVE = Path("sb_sub.json")


def now():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


async def capture(url):
    from playwright.async_api import async_playwright
    got = {"ws": None, "ua": None, "origin": None, "sent": []}

    def on_ws(ws):
        if "socket.io" not in ws.url:
            return
        got["ws"], got["sent"] = ws.url, []

        def on_sent(f):
            text = str(getattr(f, "payload", f))
            if text.startswith("4"):          # connect (40) and events (42)
                got["sent"].append(text)

        ws.on("framesent", on_sent)

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            channel="chrome", headless=True,
            args=["--disable-blink-features=AutomationControlled"])
        ua = await (await browser.new_page()).evaluate("navigator.userAgent")
        got["ua"] = ua.replace("HeadlessChrome", "Chrome")
        page = await browser.new_page(user_agent=got["ua"])
        page.on("websocket", on_ws)
        await page.goto(url, wait_until="domcontentloaded", timeout=60000)
        await asyncio.sleep(20)
        parts = urlsplit(page.url)
        got["origin"] = f"{parts.scheme}://{parts.netloc}"
        await browser.close()

    if not any("odds" in s for s in got["sent"]):
        print("No odds subscription captured. Is the match live?")
        return
    SAVE.write_text(json.dumps(got, indent=2))
    print(f"Saved {len(got['sent'])} frames to {SAVE}")


def show(text, only):
    if not text.startswith("42"):
        return
    try:
        body = json.loads(text[2:])[1]
        if isinstance(body.get("data"), str):
            body = json.loads(body["data"])
        raw = body["body"]
        data = json.loads(base64.b64decode(raw + "=" * (-len(raw) % 4)))
    except Exception:
        return
    if not isinstance(data, list) or not data:
        return                                # counters etc.
    topic = str(data[0]).split("^")
    if topic[-1] not in ("odds", "status") or len(topic) < 8:
        return
    market, spec = topic[5], topic[6]
    if only and market not in only:
        return
    print(f"{now()}  {topic[-1]:6} mkt {market} {spec}  {data[1:]}", flush=True)


async def run(a):
    cfg = json.loads(SAVE.read_text())
    u = urlsplit(cfg["ws"])
    q = [(k, v) for k, v in parse_qsl(u.query) if k not in ("sid", "t")]
    eio = dict(q).get("EIO", "3")
    url = urlunsplit((u.scheme, u.netloc, u.path, urlencode(q), ""))

    frames = cfg["sent"]
    if a.match:
        frames = [re.sub(r"sr:match:\d+", f"sr:match:{a.match}", f) for f in frames]
    if a.tournament:
        frames = [re.sub(r"sr:tournament:\d+", f"sr:tournament:{a.tournament}", f) for f in frames]
    only = {x for x in a.only.split(",") if x}

    async def heartbeat(ws, every):           # EIO3: the client pings
        while True:
            await asyncio.sleep(every)
            await ws.send("2")

    while True:
        task = None
        try:
            async with websockets.connect(
                    url, origin=cfg["origin"], user_agent_header=cfg["ua"],
                    ping_interval=None, max_size=None) as ws:
                hello = await ws.recv()
                info = json.loads(hello[1:])
                if eio == "4" and not any(f.startswith("40") for f in frames):
                    await ws.send("40")
                    await ws.recv()
                for f in frames:
                    await ws.send(f)
                print(f"{now()}  connected, {len(frames)} frames sent", flush=True)
                if eio == "3":
                    task = asyncio.create_task(
                        heartbeat(ws, info.get("pingInterval", 25000) / 1000))
                while True:
                    msg = await asyncio.wait_for(ws.recv(), timeout=60)
                    if msg == "2":            # EIO4: the server pings
                        await ws.send("3")
                    else:
                        show(msg, only)
        except Exception as e:
            print(f"{now()}  reconnecting: {type(e).__name__}: {e}", flush=True)
            await asyncio.sleep(2)
        finally:
            if task:
                task.cancel()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["capture", "run"])
    ap.add_argument("url", nargs="?")
    ap.add_argument("--match")
    ap.add_argument("--tournament")
    ap.add_argument("--only", default="", help="market ids, e.g. 18,68")
    a = ap.parse_args()
    try:
        asyncio.run(capture(a.url) if a.mode == "capture" else run(a))
    except KeyboardInterrupt:
        pass

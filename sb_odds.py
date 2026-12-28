#!/usr/bin/env python3
"""
pip install -U websockets playwright

py sb_odds.py capture "<live match url>"     (once per match)
py sb_odds.py run                            (browserless, prints everything live)
py sb_odds.py run --only 18,68               (only these markets)
"""
import argparse, asyncio, base64, json, re, sys, time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

import websockets

SAVE = Path("sb_sub.json")
LOG = Path("sb_live.log")


def now():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def out(line, log):
    line = f"{now()}  {line}"
    print(line, flush=True)
    log.write(line + "\n")
    log.flush()


async def capture(url):
    from playwright.async_api import async_playwright
    got = {"ws": None, "ua": None, "origin": None, "sent": []}

    def on_ws(ws):
        if "socket.io" not in ws.url:
            return
        got["ws"], got["sent"] = ws.url, []

        def on_sent(f):
            text = str(getattr(f, "payload", f))
            if text.startswith("4"):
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


def decode(text):
    """Return the readable content of a frame. Falls back to the raw frame."""
    try:
        body = json.loads(text[text.index("["):])[1]
        if isinstance(body.get("data"), str):
            body = json.loads(body["data"])
        raw = body["body"]
        return base64.b64decode(raw + "=" * (-len(raw) % 4)).decode("utf-8", "replace")
    except Exception:
        return text


def wanted(content, only):
    if not only:
        return True
    try:
        return str(json.loads(content)[0]).split("^")[5] in only
    except Exception:
        return False


async def run(a, log):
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

    async def ping(ws, every):                # EIO3: the client pings
        while True:
            await asyncio.sleep(every)
            await ws.send("2")

    async def alive(stats):                   # proof it is still running
        while True:
            await asyncio.sleep(10)
            out(f"-- alive: {stats['n']} data messages, "
                f"last {time.time() - stats['last']:.0f}s ago", log)

    while True:
        tasks = []
        try:
            async with websockets.connect(
                    url, origin=cfg["origin"], user_agent_header=cfg["ua"],
                    ping_interval=None, max_size=None) as ws:
                hello = await ws.recv()
                info = json.loads(hello[1:])
                if eio == "4" and not any(f.startswith("40") for f in frames):
                    await ws.send("40")
                for f in frames:
                    await ws.send(f)
                out(f"connected, {len(frames)} frames sent", log)
                stats = {"n": 0, "last": time.time()}
                tasks.append(asyncio.create_task(alive(stats)))
                if eio == "3":
                    tasks.append(asyncio.create_task(
                        ping(ws, info.get("pingInterval", 25000) / 1000)))
                while True:
                    msg = await asyncio.wait_for(ws.recv(), timeout=60)
                    if msg == "2":            # EIO4: the server pings
                        await ws.send("3")
                        continue
                    if msg == "3" or str(msg).startswith("40"):
                        continue
                    stats["n"] += 1
                    stats["last"] = time.time()
                    content = decode(str(msg))
                    if wanted(content, only):
                        out(content, log)
        except Exception as e:
            out(f"reconnecting: {type(e).__name__}: {e}", log)
            await asyncio.sleep(2)
        finally:
            for t in tasks:
                t.cancel()


if __name__ == "__main__":
    sys.stdout.reconfigure(errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["capture", "run"])
    ap.add_argument("url", nargs="?")
    ap.add_argument("--match")
    ap.add_argument("--tournament")
    ap.add_argument("--only", default="", help="market ids, e.g. 18,68")
    a = ap.parse_args()
    try:
        if a.mode == "capture":
            asyncio.run(capture(a.url))
        else:
            with LOG.open("a", encoding="utf-8") as log:
                asyncio.run(run(a, log))
    except KeyboardInterrupt:
        pass

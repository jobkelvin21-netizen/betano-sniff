#!/usr/bin/env python3
"""
football.com live odds test (standalone)
pip install -U websockets playwright

py fb_odds.py capture "<live football.com match url with sr:match:ID>"
py fb_odds.py run
"""
import argparse, asyncio, base64, json, sys, time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

import websockets

SAVE = Path("fb_sub.json")
LOG = Path("fb_live.log")

# market id -> (name, outcome ids to show)
MARKETS = {
    "62": ("1H NEXT GOAL", ("6", "7", "8")),
    "8":  ("FT NEXT GOAL", ("6", "7", "8")),
    "68": ("1H OVER",      ("12",)),
    "18": ("FT OVER",      ("12",)),
}

match_state = {"score": "?", "clock": "?", "period": "?"}


def out(line, log):
    line = f"{datetime.now().strftime('%H:%M:%S.%f')[:-3]}  {line}"
    print(line, flush=True)
    log.write(line + "\n")
    log.flush()


async def capture(url):
    from playwright.async_api import async_playwright
    got = {"ws": None, "ua": None, "origin": None, "sent": []}

    def on_ws(ws):
        print("WebSocket:", ws.url.split("?")[0], flush=True)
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
        resp = await page.goto(url, wait_until="domcontentloaded", timeout=60000)
        print("Page loaded, HTTP", resp.status if resp else "?", flush=True)
        await asyncio.sleep(25)
        parts = urlsplit(page.url)
        got["origin"] = f"{parts.scheme}://{parts.netloc}"
        print("Final page:", page.url)
        await browser.close()

    if not any("odds" in s for s in got["sent"]):
        print("No odds subscription captured. Check the match is live.")
        return
    SAVE.write_text(json.dumps(got, indent=2))
    print(f"Saved {len(got['sent'])} frames to {SAVE}")


def decode(text):
    try:
        body = json.loads(text[text.index("["):])[1]
        if isinstance(body.get("data"), str):
            body = json.loads(body["data"])
        raw = body["body"]
        return json.loads(base64.b64decode(raw + "=" * (-len(raw) % 4)))
    except Exception:
        return None


def handle(data, log):
    if isinstance(data, dict):
        if "eventScore" in data:
            old = (match_state["score"], match_state["period"])
            match_state["score"] = data["eventScore"]
            match_state["clock"] = data.get("eventPlayedTime", "?")
            match_state["period"] = data.get("eventMatchStatus", "?")
            if old != (match_state["score"], match_state["period"]):
                out("=== SCORE {score}  {clock}  {period} ===".format(**match_state), log)
        return

    if not isinstance(data, list) or len(data) < 3:
        return
    topic = str(data[0]).split("^")
    if len(topic) < 8 or topic[5] not in MARKETS:
        return
    market, spec, kind = topic[5], topic[6], topic[-1]
    name, ids = MARKETS[market]
    head = "[{score} {clock} {period}]".format(**match_state) + f" {name} {spec}"

    if kind == "status":
        out(f"{head} STATUS {data[2]}", log)
        return
    if kind != "odds":
        return

    # the outcomes list is not always last (football.com adds a null after it)
    outcomes = next((x for x in data if isinstance(x, list)), [])

    picks = []
    for item in outcomes:
        f = str(item).split("#")
        if len(f) < 4 or f[0] not in ids:
            continue
        try:
            prob = f" (p {float(f[6]):.3f})"
        except (ValueError, IndexError):
            prob = ""
        lock = "" if f[3] == "1" else " LOCKED"
        picks.append(f"{f[1]} {f[2]}{prob}{lock}")
    if picks:
        out(f"{head} status {data[2]} | " + " | ".join(picks), log)


async def run(log):
    cfg = json.loads(SAVE.read_text())
    u = urlsplit(cfg["ws"])
    q = [(k, v) for k, v in parse_qsl(u.query) if k not in ("sid", "t")]
    eio = dict(q).get("EIO", "3")
    url = urlunsplit((u.scheme, u.netloc, u.path, urlencode(q), ""))
    frames = cfg["sent"]

    async def ping(ws, every):                # EIO3: the client pings
        while True:
            await asyncio.sleep(every)
            await ws.send("2")

    async def alive(stats):                   # shows data is still arriving
        while True:
            await asyncio.sleep(15)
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
                out(f"connected to {u.netloc}, {len(frames)} frames sent", log)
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
                    data = decode(str(msg))
                    if data is not None:
                        stats["n"] += 1
                        stats["last"] = time.time()
                        handle(data, log)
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
    a = ap.parse_args()
    try:
        if a.mode == "capture":
            asyncio.run(capture(a.url))
        else:
            with LOG.open("a", encoding="utf-8") as log:
                asyncio.run(run(log))
    except KeyboardInterrupt:
        pass

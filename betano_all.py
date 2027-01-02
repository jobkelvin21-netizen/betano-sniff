#!/usr/bin/env python3
"""
betano_all.py - live pitch feed, Betano's own or Sportradar.
Needs betano_tracker_sniff.py in the same folder.

py betano_all.py --event MATCH_ID
"""
import argparse
import asyncio
import time
from pathlib import Path

from playwright.async_api import async_playwright

import betano_tracker_sniff as b


class Sportradar:
    def __init__(self):
        self.seen = set()
        self.score = None

    def feed(self, body):
        for doc in body.get("doc") or []:
            data = doc.get("data") or {}
            if not isinstance(data, dict):
                continue
            result = (data.get("match") or {}).get("result") or {}
            score = (result.get("home"), result.get("away"))
            if None not in score and score != self.score:
                self.score = score
                print(f"{b.clock()} SR SCORE {score[0]}-{score[1]}", flush=True)
            for ev in data.get("events") or []:
                if ev.get("_id") in self.seen:
                    continue
                self.seen.add(ev.get("_id"))
                age = time.time() - ev["uts"] if ev.get("uts") else None
                name = ev.get("name") or ev.get("type")
                if name in ("matchsituation", "Pitch coordinates"):
                    continue  # noise
                if age is not None and age > 30 and ev.get("type") != "goal":
                    continue  # old history
                late = "" if age is None else f" | {age:.0f}s old"
                print(f"{b.clock()} SR min {ev.get('time')} | "
                      f"{ev.get('team', '-')} | {name}{late}", flush=True)

    async def response(self, res):
        if "sportradar.com" in res.url and "/match_timeline" in res.url:
            try:
                self.feed(await res.json())
            except Exception as exc:
                print("SR error:", repr(exc), flush=True)


async def run(args):
    out = Path("captures")
    out.mkdir(exist_ok=True)
    watcher, radar = b.Watcher(args.event, out), Sportradar()

    def on_ws(ws):
        for label in ("statsstream", "contenthub"):
            if label in ws.url:
                ws.on("framereceived",
                      lambda p, s=label: watcher.frame(s, p))

    async with async_playwright() as p:
        ctx = await p.chromium.launch_persistent_context(
            "./betano-profile", channel="chrome", headless=False,
            args=["--disable-blink-features=AutomationControlled"],
            viewport={"width": 1440, "height": 900})
        ctx.on("page", lambda pg: pg.on("websocket", on_ws))
        ctx.on("response", radar.response)
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        page.on("websocket", on_ws)
        try:
            await page.goto("https://www.betano.ng/live/",
                            wait_until="domcontentloaded")
        except Exception as exc:
            print("navigate manually:", exc)
        print(f"Click match {args.event} and stay on it.")

        told = False
        waited = 0
        while ctx.pages:
            current = ctx.pages[0]
            if watcher.skip and not told:
                told = True
                print("Not on Betano's own feed: waiting for Sportradar.")
            if not watcher.skip and "betano.ng" in current.url:
                try:
                    if not watcher.teams:
                        watcher.set_teams(await current.evaluate(
                            b.GET_INFO, b.INFO_URL.format(args.event)))
                    await current.evaluate(b.OPEN_PITCH,
                                           [b.PITCH_URL, args.event])
                except Exception:
                    pass  # page still loading
            if args.event not in current.url:
                waited = 0
            elif watcher.skip and not radar.seen:
                waited += 1
                if waited == 3:  # about 9 seconds on the match
                    try:
                        await current.get_by_text(
                            "Pitch", exact=True).first.click(timeout=3000)
                    except Exception:
                        print("Pitch button not found")
            await asyncio.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, help="football match ID")
    try:
        asyncio.run(run(ap.parse_args()))
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()

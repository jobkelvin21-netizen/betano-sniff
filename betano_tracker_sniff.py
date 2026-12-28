#!/usr/bin/env python3
"""
betano_tracker_sniff.py - tracker feed for one football match, no clicking.

py -m pip install playwright lz4
py betano_tracker_sniff.py --discover            # find the real hub path first
py betano_tracker_sniff.py --event MATCH_ID --hub wss://...
"""
import argparse
import asyncio
import base64
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import lz4.frame
from playwright.async_api import async_playwright

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
RS = "\x1e"

# pitch hub is the known one; tracker is its sibling service, so this is the guess
PITCH_URL = "wss://www.betano.ng/sbpitches/statsstream/matchhub"
TRACKER_URL = "wss://www.betano.ng/sbtracker/trackerstream/matchhub"

# targets to try if the default gets no data
TARGETS = ["Subscribe", "SubscribeMatch", "SubscribeTracker", "SubscribeMatchTracker"]

# generic: url, match, target, extra args. Reopened if it closes.
OPEN_SOCKET = r"""([url, match, target, extra]) => {
  const old = window.__feed;
  if (old && old.readyState < 2) return;
  const ws = new WebSocket(url);
  window.__feed = ws;
  ws.onopen = () => {
    ws.send('{"protocol":"json","version":1}\x1e');
    ws.send(JSON.stringify({arguments: [match, ...extra], invocationId: "0",
                            target: target, type: 1}) + "\x1e");
    const timer = setInterval(() => {
      if (ws.readyState === 1) ws.send('{"type":6}\x1e');
      else clearInterval(timer);
    }, 10000);
  };
}"""

INFO_URL = "/api/statsstream/{}/info/aggregated/?lang=en"

GET_INFO = r"""async url => {
  const r = await fetch(url);
  return r.ok ? await r.json() : null;
}"""

# performance entries that look like feed endpoints
DISCOVER_NET = r"""() => {
  const out = new Set();
  for (const e of performance.getEntriesByType("resource")) {
    if (/stream|hub|track|pitches|stats/i.test(e.name)) out.add(e.name);
  }
  return [...out];
}"""

# string literals inside the page's bundles
DISCOVER_JS = r"""async () => {
  const hits = new Set();
  const srcs = [...document.querySelectorAll("script[src]")].map(s => s.src);
  for (const s of srcs.slice(0, 15)) {
    try {
      const t = await (await fetch(s)).text();
      for (const m of t.matchAll(/["'`]([^"'`]*(?:stream|tracker|pitches)[^"'`]*)["'`]/gi)) {
        hits.add(m[1]);
      }
    } catch (e) {}
  }
  return [...hits].slice(0, 300);
}"""

# only types we have confirmed; add card/corner/etc once you spot the number
EVENT_NAMES = {0: "PLAY", 8: "GOAL"}


def clock():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


class Watcher:
    def __init__(self, match, out_dir):
        self.match = match
        self.exact = out_dir / "tracker_goals.txt"
        self.team_score = None
        self.feed_score = None
        self.count = 0
        self.teams = {}
        self.unknown = out_dir / f"other_tracker_events_{match}.txt"
        self.last = time.time()
        self.targets = {}
        self.sniffed = set()

    def set_teams(self, info):
        match = ((info or {}).get("data") or {}).get("match") or {}
        for side in ("home", "away"):
            team_id = match.get(f"{side}_team_id")
            if team_id:
                self.teams[str(team_id)] = (
                    f"{side.upper()} {match.get(side + '_team')}")
        if self.teams:
            print("\n" + " | ".join(f"{v} = {k}"
                                    for k, v in self.teams.items()), flush=True)

    def team(self, team_id):
        if team_id is None:
            return "-"
        return self.teams.get(str(team_id), f"team {team_id}")

    def scoreline(self, score):
        return ", ".join(f"{self.team(t)}: {g}" for t, g in score.items())

    # ---- tracker feed --------------------------------------------------

    def tracker(self, item, snapshot=False):
        try:
            ev = json.loads(item) if isinstance(item, str) else item
            if not isinstance(ev, dict):
                return
            if str(ev.get("sportsbook_match_id")) != self.match:
                return
        except (ValueError, AttributeError):
            return
        self.count += 1
        self.last = time.time()
        data = ev.get("event_data") or {}
        kind = ev.get("event_type", ev.get("type"))
        flags = [k[3:].replace("_", " ") for k in (
                 "is_possession", "is_attack", "is_dangerous_attack")
                 if data.get(k)]
        name = EVENT_NAMES.get(kind, f"TYPE {kind}")
        if kind == 0 and flags:
            name = ", ".join(flags).upper()
        line = (f"{clock()} min {ev.get('event_match_minute')} | "
                f"{self.team(data.get('team_id'))} | {name}")
        if data.get("comment") or data.get("text"):
            line += f" | {data.get('comment') or data.get('text')}"
        print(line, flush=True)
        if kind not in EVENT_NAMES:
            with self.unknown.open("a", encoding="utf-8") as fh:
                fh.write(f"{line} | {json.dumps(ev)}\n")
        if data.get("score"):
            self.score(item, ev, data, snapshot)

    def score(self, item, ev, data, snapshot):
        new = {str(r["team_id"]): int(r["goals"]) for r in data["score"]}
        old, self.team_score = self.team_score, new
        if old == new:
            return
        exact = item if isinstance(item, str) else json.dumps(item)
        print(f"\n\a===== SCORE  {self.scoreline(new)} =====")
        print(f"EXACT TRACKER MESSAGE:\n{exact}", flush=True)
        with self.exact.open("a", encoding="utf-8") as fh:
            fh.write(f"--- {clock()} {old} -> {new}\n{exact}\n")

        if old is not None:
            scorers = [t for t in new if new[t] > old.get(t, 0)]
        elif ev.get("event_type", ev.get("type")) == 8 and not snapshot:
            scorers = [str(data.get("team_id"))]
        else:
            scorers = []
        for team in scorers:
            print(f"\033[32m>>> GOAL: {self.team(team)} "
                  f"(min {ev.get('event_match_minute')})\033[0m", flush=True)

    # ---- contenthub: home/away check -----------------------------------

    def content(self, node, inside=False):
        if isinstance(node, str) and node.startswith("BCJNG"):
            try:
                node = json.loads(lz4.frame.decompress(base64.b64decode(node)))
            except Exception as exc:
                print("DECODE FAILED:", exc)
                return
        if isinstance(node, list):
            for item in node:
                self.content(item, inside)
            return
        if not isinstance(node, dict):
            return
        if "eventId" in node:
            inside = str(node["eventId"]) == self.match
        elif str(node.get("id")) == self.match:
            inside = True
        for key, value in node.items():
            here = inside or key == self.match
            if (here and key == "score" and isinstance(value, dict)
                    and "home" in value and "away" in value):
                new = (value["home"], value["away"])
                if new != self.feed_score:
                    self.feed_score = new
                    print(f"\n[{clock()} CONTENTHUB home {new[0]} - "
                          f"away {new[1]}]", flush=True)
            self.content(value, here)

    # ---- frames ---------------------------------------------------------

    def frame(self, label, payload):
        if isinstance(payload, bytes):
            return
        for chunk in payload.split(RS):
            try:
                msg = json.loads(chunk)
            except ValueError:
                continue
            try:
                if label == "contenthub":
                    self.content(msg.get("arguments", msg.get("result")))
                    continue

                target = msg.get("target")
                if target:
                    self.targets[target] = self.targets.get(target, 0) + 1

                if msg.get("error"):
                    print(f"FEED ERROR ({target}): {msg['error']}", flush=True)

                # don't filter on target: anything carrying our match id is ours
                for arg in msg.get("arguments") or []:
                    if isinstance(arg, str) and arg.startswith("BCJNG"):
                        self.content(arg)
                    elif isinstance(arg, (dict, str)):
                        self.tracker(arg)

                result = msg.get("result")
                if isinstance(result, dict):
                    self.tracker(result.get("data"), snapshot=True)
                elif isinstance(result, list):
                    for arg in result:
                        self.tracker(arg, snapshot=True)
            except Exception as exc:
                print("frame error:", repr(exc), flush=True)


async def discover(page):
    print("[discover] network entries:")
    for name in await page.evaluate(DISCOVER_NET):
        print("   ", name)
    print("[discover] bundle strings (wss/hub candidates):")
    for name in await page.evaluate(DISCOVER_JS):
        print("   ", name)
    print("\nPick the tracker hub (not sbpitches/statsstream) and pass it "
          "with --hub.")


async def run(args, watcher):
    def on_ws(ws):
        for label in ("statsstream", "contenthub", "trackerstream"):
            if label in ws.url:
                print(f"[connected] {ws.url}", flush=True)
                ws.on("framereceived", lambda p, s=label: watcher.frame(s, p))
                ws.on("close", lambda _, s=label: print(f"[closed] {s}"))

    async with async_playwright() as p:
        ctx = await p.chromium.launch_persistent_context(
            "./betano-profile", channel="chrome", headless=False,
            args=["--disable-blink-features=AutomationControlled"],
            viewport={"width": 1440, "height": 900})
        ctx.on("page", lambda pg: pg.on("websocket", on_ws))
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        page.on("websocket", on_ws)
        try:
            await page.goto("https://www.betano.ng/",
                            wait_until="domcontentloaded")
        except Exception as exc:
            print("navigate manually:", exc)

        if args.discover:
            await page.wait_for_timeout(8000)
            await discover(page)
            return

        hub = args.hub or (TRACKER_URL if args.tracker else PITCH_URL)
        print(f"Watching match {args.event} on {hub} "
              f"(target {args.target})", flush=True)

        while ctx.pages:
            current = ctx.pages[0]
            if "betano.ng" in current.url:
                if not watcher.teams:
                    try:
                        watcher.set_teams(await current.evaluate(
                            GET_INFO, INFO_URL.format(args.event)))
                    except Exception as exc:
                        print("team names not loaded yet:", exc)
                try:
                    await current.evaluate(
                        OPEN_SOCKET, [hub, args.event, args.target,
                                      json.loads(args.args)])
                except Exception:
                    pass  # page still loading
            if time.time() - watcher.last > 30:
                print(f"[no data for 30s, total {watcher.count}, "
                      f"targets seen {watcher.targets or '{}'}]", flush=True)
                watcher.last = time.time()
            await asyncio.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", help="football match ID")
    ap.add_argument("--hub", help="tracker hub url (overrides --tracker)")
    ap.add_argument("--tracker", action="store_true",
                    help="use the built-in tracker hub guess")
    ap.add_argument("--target", default="Subscribe", choices=TARGETS)
    ap.add_argument("--args", default="[]",
                    help='extra subscribe arguments, JSON list, e.g. "[\\"en\\"]"')
    ap.add_argument("--discover", action="store_true",
                    help="print candidate hub urls from the page and exit")
    args = ap.parse_args()
    if not args.discover and not args.event:
        ap.error("--event is required")
    out_dir = Path("captures")
    out_dir.mkdir(exist_ok=True)
    try:
        asyncio.run(run(args, Watcher(args.event or "", out_dir)))
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
betano_tracker_sniff.py - tracker feed for one football match, no clicking.

Runs until Ctrl+C. Discovers hubs in the background and adopts the first
tracker-looking one if --hub is not given.

py -m pip install playwright lz4
py betano_tracker_sniff.py --event MATCH_ID
py betano_tracker_sniff.py --event MATCH_ID --hub wss://...   # skip discovery
"""
import argparse
import asyncio
import base64
import json
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import lz4.frame
from playwright.async_api import async_playwright

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
RS = "\x1e"
BASE = "wss://www.betano.ng"

PITCH_URL = "wss://www.betano.ng/sbpitches/statsstream/matchhub"
TRACKER_URL = "wss://www.betano.ng/sbtracker/trackerstream/matchhub"

TARGETS = ["Subscribe", "SubscribeMatch", "SubscribeTracker", "SubscribeMatchTracker"]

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

DISCOVER_NET = r"""() => {
  const out = new Set();
  for (const e of performance.getEntriesByType("resource")) {
    if (/hub|stream|sportsbook|danae|pitches|stats/i.test(e.name)) out.add(e.name);
  }
  return [...out];
}"""

DISCOVER_JS = r"""async () => {
  const urls = new Set([...document.querySelectorAll("script[src]")].map(s => s.src)
    .filter(s => /hub|stream|sportsbook|danae|pitches|stats/i.test(s)));
  for (const e of performance.getEntriesByType("resource"))
    if (/hub|stream|sportsbook|danae/i.test(e.name)) urls.add(e.name);

  const out = [];
  for (const u of urls) {
    try {
      const t = await (await fetch(u)).text();
      for (const m of t.matchAll(/wss?:\/\/[^"'`\s)]+/g)) out.push("WS " + m[1]);
      for (const m of t.matchAll(/["'`]\/?([a-z0-9]+\/(?:stats|tracker|pitches)[a-z]*\/[a-z0-9]+hub)["'`]/gi))
        out.push("HUB " + m[1]);
      for (const m of t.matchAll(/["'`](sb[a-z]{3,})["'`]/g)) out.push("SVC " + m[1]);
      for (const m of t.matchAll(/["'`]([a-z]*hub)["'`]/gi)) out.push("NAME " + m[1]);
      const i = t.indexOf("statsstream");
      if (i >= 0) out.push("CTX " + t.slice(Math.max(0, i - 250), i + 250).replace(/\s+/g, " "));
    } catch (e) {}
  }
  return [...new Set(out)].slice(0, 400);
}"""

EVENT_NAMES = {0: "PLAY", 8: "GOAL"}


def clock():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def hub_candidates(lines):
    """Pull full wss urls that look like a tracker hub, not pitch/contenthub."""
    found = []
    for line in lines:
        if line.startswith("HUB "):
            path = line[4:].lstrip("/")
            url = f"{BASE}/{path}"
        elif line.startswith("WS "):
            url = line[3:]
        else:
            continue
        if "contenthub" in url or "pitches" in url:
            continue
        if "track" in url or "stats" in url:
            found.append(url)
    return found


class Watcher:
    def __init__(self, match, out_dir, dump=False):
        self.match = match
        self.exact = out_dir / "tracker_goals.txt"
        self.team_score = None
        self.feed_score = None
        self.count = 0
        self.teams = {}
        self.unknown = out_dir / f"other_tracker_events_{match}.txt"
        self.last = time.time()
        self.targets = {}
        self.hubs = {}
        self.dump = dump
        self.out_dir = out_dir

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

    # ---- feed ----------------------------------------------------------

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
        note = data.get("comment") or data.get("text")
        if note:
            line += f" | {note}"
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

    # ---- contenthub ----------------------------------------------------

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

    # ---- frames --------------------------------------------------------

    def frame(self, label, url, payload):
        if isinstance(payload, bytes):
            return
        host = urlparse(url).path
        self.hubs[host] = self.hubs.get(host, 0) + 1
        if self.dump:
            name = host.strip("/").replace("/", "_") or "root"
            with (self.out_dir / f"raw_{name}.log").open("a",
                                                         encoding="utf-8") as fh:
                fh.write(f"--- {clock()}\n{payload}\n")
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


async def discover(page, watcher, state):
    """Background: print new hub findings forever, adopt a tracker candidate."""
    seen = set()
    while True:
        try:
            lines = []
            lines += await page.evaluate(DISCOVER_NET)
            lines += await page.evaluate(DISCOVER_JS)
            fresh = [ln for ln in lines if ln not in seen]
            seen.update(fresh)
            for ln in fresh:
                print(f"[discover] {ln}", flush=True)
            if fresh:
                for cand in hub_candidates(fresh):
                    if state["hub"] is None and not state["switched"]:
                        state["hub"] = cand
                        state["switched"] = True
                        print(f"[auto] hub -> {cand}", flush=True)
                        break
        except Exception as exc:
            print(f"[discover] {type(exc).__name__}: {exc}", flush=True)
        await asyncio.sleep(30)


async def run(args, watcher):
    def on_ws(ws):
        label = "contenthub" if "contenthub" in ws.url else "feed"
        print(f"[ws] {ws.url}", flush=True)
        ws.on("framereceived", lambda p, u=ws.url, s=label: watcher.frame(s, u, p))
        ws.on("close", lambda _: print(f"[closed] {ws.url}", flush=True))

    state = {"hub": args.hub, "switched": False}
    if state["hub"] is None and args.tracker:
        state["hub"] = TRACKER_URL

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
            asyncio.create_task(discover(page, watcher, state))

        print(f"Watching match {args.event}. Ctrl+C to stop.", flush=True)
        if state["hub"]:
            print(f"[hub] {state['hub']} (target {args.target})", flush=True)
        else:
            print("[hub] none yet — waiting for discovery", flush=True)

        rounds = 0
        while True:
            rounds += 1
            pages = [pg for pg in ctx.pages if "betano.ng" in pg.url]
            if not pages:
                if rounds % 5 == 1:
                    print("[wait] no betano page open", flush=True)
                await asyncio.sleep(3)
                continue
            current = pages[0]
            page = current

            if not watcher.teams:
                try:
                    watcher.set_teams(await current.evaluate(
                        GET_INFO, INFO_URL.format(args.event)))
                except Exception as exc:
                    print("team names not loaded yet:", exc)

            if state["hub"]:
                try:
                    await current.evaluate(
                        OPEN_SOCKET, [state["hub"], args.event,
                                      args.target, json.loads(args.args)])
                except Exception:
                    pass  # page still loading

            if time.time() - watcher.last > 30:
                print(f"[no data for 30s, total {watcher.count}, "
                      f"targets seen {watcher.targets or '{}'}, "
                      f"hubs {watcher.hubs or '{}'}]", flush=True)
                watcher.last = time.time()
            await asyncio.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, help="football match ID")
    ap.add_argument("--hub", help="explicit hub url, disables auto-adopt")
    ap.add_argument("--tracker", action="store_true",
                    help="start on the built-in tracker hub guess")
    ap.add_argument("--target", default="Subscribe", choices=TARGETS)
    ap.add_argument("--args", default="[]",
                    help='extra subscribe arguments, JSON list, e.g. "[\\"en\\"]"')
    ap.add_argument("--no-discover", dest="discover", action="store_false",
                    help="turn off background discovery")
    ap.add_argument("--dump", action="store_true", help="save raw frames")
    args = ap.parse_args()

    out_dir = Path("captures")
    out_dir.mkdir(exist_ok=True)
    watcher = Watcher(args.event, out_dir, dump=args.dump)
    try:
        asyncio.run(run(args, watcher))
    except KeyboardInterrupt:
        print(f"\nstopped | events {watcher.count} | targets {watcher.targets} "
              f"| hubs {watcher.hubs}")
        if watcher.teams:
            print("teams " + " | ".join(f"{v} = {k}"
                                        for k, v in watcher.teams.items()))


if __name__ == "__main__":
    main()

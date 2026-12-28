#!/usr/bin/env python3
"""
betano_tracker_sniff.py - pitch feed for one football match.

py -m pip install playwright lz4
py betano_tracker_sniff.py --event MATCH_ID           (watch a match)
py betano_tracker_sniff.py --event MATCH_ID --find    (record what the site uses)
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
PITCH_URL = "wss://www.betano.ng/sbpitches/statsstream/matchhub"
FIND_WORDS = ("pitch", "stats", "tracker", "widget", "visuali", "match")

# our own pitch socket inside the page, reopened if it closes
OPEN_PITCH = r"""([url, match]) => {
  const old = window.__pitch;
  if (old && old.readyState < 2) return;
  const ws = new WebSocket(url);
  window.__pitch = ws;
  ws.onopen = () => {
    ws.send('{"protocol":"json","version":1}\x1e');
    ws.send(JSON.stringify({arguments: [match], invocationId: "0",
                            target: "Subscribe", type: 1}) + "\x1e");
    const timer = setInterval(() => {
      if (ws.readyState === 1) ws.send('{"type":6}\x1e');
      else clearInterval(timer);
    }, 10000);
  };
}"""


INFO_URL = "/api/statsstream/{}/info/aggregated/?lang=en"

# runs inside the Betano page, so it uses the same session
GET_INFO = r"""async url => {
  const r = await fetch(url);
  const body = r.ok ? await r.json() : {};
  return {...body, http_status: r.status};
}"""

# only types we have confirmed; add yellow card etc. once you spot the number
EVENT_NAMES = {0: "PLAY", 8: "GOAL"}


def clock():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


class Finder:
    """Records the requests and sockets the site itself uses."""

    def __init__(self, out_dir, match):
        self.path = out_dir / f"tracker_log_{match}.txt"

    def log(self, text):
        print(text[:300], flush=True)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(f"{clock()} {text[:1500]}\n")

    def request(self, req):
        if req.resource_type in ("xhr", "fetch", "document"):
            if any(w in req.url.lower() for w in FIND_WORDS):
                self.log(f"REQUEST {req.url}")

    def websocket(self, ws):
        self.log(f"SOCKET {ws.url}")
        if "contenthub" in ws.url:
            return
        seen = {"SENT": 0, "GOT": 0}

        def show(kind, data):
            if seen[kind] < 5:
                seen[kind] += 1
                self.log(f"{kind} {ws.url[:60]} {data!r}")

        ws.on("framesent", lambda d: show("SENT", d))
        ws.on("framereceived", lambda d: show("GOT", d))


class Watcher:
    def __init__(self, match, out_dir):
        self.match = match
        self.exact = out_dir / "pitch_goals.txt"
        self.team_score = None
        self.feed_score = None
        self.count = 0
        self.teams = {}             # team_id -> "HOME name" / "AWAY name"
        self.info_shown = False
        self.unknown = out_dir / f"other_events_{match}.txt"
        self.last = time.time()

    # ---- team names ----------------------------------------------------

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
        elif not self.info_shown:
            self.info_shown = True
            print("INFO REPLY:", json.dumps(info)[:600], flush=True)

    def team(self, team_id):
        if team_id is None:
            return "-"
        return self.teams.get(str(team_id), f"team {team_id}")

    def scoreline(self, score):
        return ", ".join(f"{self.team(t)}: {g}" for t, g in score.items())

    # ---- pitch feed ----------------------------------------------------

    def pitch(self, item, snapshot=False):
        try:
            ev = json.loads(item) if isinstance(item, str) else item
            if str(ev.get("sportsbook_match_id")) != self.match:
                return
        except (ValueError, AttributeError):
            return
        self.count += 1
        self.last = time.time()
        data = ev.get("event_data") or {}
        flags = [k[3:].replace("_", " ") for k in (
                 "is_possession", "is_attack", "is_dangerous_attack")
                 if data.get(k)]
        kind = ev.get("event_type")
        name = EVENT_NAMES.get(kind, f"TYPE {kind}")
        if kind == 0 and flags:
            name = ", ".join(flags).upper()
        line = (f"{clock()} min {ev.get('event_match_minute')} | "
                f"{self.team(data.get('team_id'))} | {name}")
        print(line, flush=True)
        if kind not in EVENT_NAMES:
            # keep these so card/corner numbers can be worked out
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
        print(f"EXACT PITCH MESSAGE:\n{exact}", flush=True)
        with self.exact.open("a", encoding="utf-8") as fh:
            fh.write(f"--- {clock()} {old} -> {new}\n{exact}\n")

        if old is not None:
            scorers = [t for t in new if new[t] > old.get(t, 0)]
        elif ev.get("event_type") == 8 and not snapshot:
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

    # ---- frames ----------------------------------------------------------

    def frame(self, label, payload):
        if isinstance(payload, bytes):
            return
        for chunk in payload.split(RS):
            try:
                msg = json.loads(chunk)
                result = msg.get("result")
                if (label == "statsstream" and self.count == 0
                        and msg.get("type") != 6):
                    print("RAW PITCH:", chunk[:600], flush=True)
                if label == "contenthub":
                    self.content(msg.get("arguments", result))
                    continue
                if msg.get("error"):
                    print("PITCH ERROR:", msg["error"], flush=True)
                if msg.get("target") == "MatchEvent":
                    for item in msg.get("arguments") or []:
                        self.pitch(item)
                elif isinstance(result, dict):
                    self.pitch(result.get("data"), snapshot=True)
            except ValueError:
                continue
            except Exception as exc:
                print("frame error:", repr(exc), flush=True)


async def run(args, watcher, finder):
    def on_ws(ws):
        if finder:
            finder.websocket(ws)
            return
        for label in ("statsstream", "contenthub"):
            if label in ws.url:
                print(f"[connected] {ws.url}", flush=True)
                ws.on("framereceived",
                      lambda p, s=label: watcher.frame(s, p))
                ws.on("close", lambda _, s=label: print(f"[closed] {s}"))

    async with async_playwright() as p:
        ctx = await p.chromium.launch_persistent_context(
            "./betano-profile", channel="chrome", headless=False,
            args=["--disable-blink-features=AutomationControlled"],
            viewport={"width": 1440, "height": 900})
        ctx.on("page", lambda pg: pg.on("websocket", on_ws))
        if finder:
            ctx.on("request", finder.request)
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        page.on("websocket", on_ws)
        try:
            await page.goto("https://www.betano.ng/",
                            wait_until="domcontentloaded")
        except Exception as exc:
            print("navigate manually:", exc)
        if finder:
            print(f"Open match {args.event}, click Pitch, wait 30s, "
                  f"then close Chrome. Log: {finder.path}")
        else:
            print(f"Watching match {args.event}. No need to press Pitch.")

        while ctx.pages:
            if finder:
                await asyncio.sleep(1)
                continue
            current = ctx.pages[0]
            if "betano.ng" in current.url:
                if not watcher.teams:
                    try:
                        watcher.set_teams(await current.evaluate(
                            GET_INFO, INFO_URL.format(args.event)))
                    except Exception as exc:
                        print("team names not loaded yet:", exc)
                try:
                    await current.evaluate(OPEN_PITCH,
                                           [PITCH_URL, args.event])
                except Exception:
                    pass  # page still loading
            if time.time() - watcher.last > 30:
                print(f"[no pitch data for 30s, total so far "
                      f"{watcher.count}]", flush=True)
                watcher.last = time.time()
            await asyncio.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, help="football match ID")
    ap.add_argument("--find", action="store_true",
                    help="record the site's own tracker requests")
    args = ap.parse_args()
    out_dir = Path("captures")
    out_dir.mkdir(exist_ok=True)
    finder = Finder(out_dir, args.event) if args.find else None
    try:
        asyncio.run(run(args, Watcher(args.event, out_dir), finder))
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()

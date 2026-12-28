#!/usr/bin/env python3
"""
betano_tracker_sniff.py - live events from Betano's pitch feed or Sportradar.

py -m pip install playwright lz4
py betano_tracker_sniff.py --event MATCH_ID
"""
import argparse
import asyncio
import base64
import json
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import lz4.frame
from playwright.async_api import async_playwright

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
RS = "\x1e"
PITCH_URL = "wss://www.betano.ng/sbpitches/statsstream/matchhub"
INFO_URL = "/api/statsstream/{}/info/aggregated/?lang=en"
GISMO = re.compile(r"sportradar\.com/.*/gismo/(\w+)/(\d+)")
EVENT_NAMES = {0: "PLAY", 8: "GOAL"}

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

# runs inside the Betano page, so it uses the same session
GET_INFO = r"""async url => {
  const r = await fetch(url);
  return r.ok ? await r.json() : null;
}"""


def clock():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


class Watcher:
    def __init__(self, match, out_dir):
        self.match = match
        self.out_dir = out_dir
        self.teams = {}              # team_id -> "HOME name" / "AWAY name"
        self.team_score = None
        self.feed_score = None
        self.on_betano_feed = True   # False once Betano says it has no match
        self.sr_seen = set()
        self.sr_scores = {}
        self.last = time.time()

    # ---- Betano pitch feed ---------------------------------------------

    def set_teams(self, info):
        match = ((info or {}).get("data") or {}).get("match") or {}
        for side in ("home", "away"):
            team_id = match.get(f"{side}_team_id")
            if team_id:
                self.teams[str(team_id)] = (
                    f"{side.upper()} {match.get(side + '_team')}")
        if self.teams:
            print(" | ".join(self.teams.values()), flush=True)

    def team(self, team_id):
        if team_id is None:
            return "-"
        return self.teams.get(str(team_id), f"team {team_id}")

    def pitch(self, item, snapshot=False):
        try:
            ev = json.loads(item) if isinstance(item, str) else item
            if str(ev.get("sportsbook_match_id")) != self.match:
                return
        except (ValueError, AttributeError):
            return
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
            path = self.out_dir / f"other_events_{self.match}.txt"
            with path.open("a", encoding="utf-8") as fh:
                fh.write(f"{line} | {json.dumps(ev)}\n")
        if data.get("score"):
            self.score(ev, data, snapshot)

    def score(self, ev, data, snapshot):
        new = {str(r["team_id"]): int(r["goals"]) for r in data["score"]}
        old, self.team_score = self.team_score, new
        if old == new:
            return
        text = ", ".join(f"{self.team(t)}: {g}" for t, g in new.items())
        print(f"\n\a===== SCORE  {text} =====", flush=True)
        path = self.out_dir / "pitch_goals.txt"
        with path.open("a", encoding="utf-8") as fh:
            fh.write(f"--- {clock()} {old} -> {new}\n{json.dumps(ev)}\n")

        if old is not None:
            scorers = [t for t in new if new[t] > old.get(t, 0)]
        elif ev.get("event_type") == 8 and not snapshot:
            scorers = [str(data.get("team_id"))]
        else:
            scorers = []
        for team in scorers:
            print(f"\033[32m>>> GOAL: {self.team(team)} "
                  f"(min {ev.get('event_match_minute')})\033[0m", flush=True)

    # ---- Sportradar tracker --------------------------------------------

    async def sportradar(self, resp):
        found = GISMO.search(resp.url)
        if not found:
            return
        kind, sr_id = found.groups()
        if not kind.startswith(("match_", "stats_match")):
            return
        try:
            body = await resp.json()
            path = self.out_dir / f"sr_{sr_id}.jsonl"
            with path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"at": clock(), "kind": kind,
                                     "body": body}) + "\n")
            for doc in body.get("doc") or []:
                if isinstance(doc.get("data"), dict):
                    self.sr_data(sr_id, doc["data"])
        except Exception as exc:
            print(f"{kind}: could not read reply: {exc!r}", flush=True)

    def sr_data(self, sr_id, data):
        result = (data.get("match") or {}).get("result") or {}
        score = (result.get("home"), result.get("away"))
        if None not in score and self.sr_scores.get(sr_id) != score:
            self.sr_scores[sr_id] = score
            self.last = time.time()
            print(f"{clock()} [SR {sr_id}] SCORE {score[0]} - {score[1]}",
                  flush=True)

        for ev in data.get("events") or []:
            key = (sr_id, ev.get("_id"), ev.get("type"))
            if key in self.sr_seen:
                continue
            self.sr_seen.add(key)
            self.last = time.time()
            print(f"{clock()} [SR {sr_id}] min {ev.get('time')} | "
                  f"{ev.get('team') or '-'} | "
                  f"{ev.get('name') or ev.get('type')}", flush=True)

    # ---- contenthub: home/away score check -----------------------------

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

    # ---- websocket frames ----------------------------------------------

    def frame(self, label, payload):
        if isinstance(payload, bytes):
            return
        for chunk in payload.split(RS):
            try:
                msg = json.loads(chunk)
                result = msg.get("result")
                if label == "contenthub":
                    self.content(msg.get("arguments", result))
                    continue
                error = msg.get("error")
                if isinstance(result, dict):
                    error = error or result.get("error")
                if error:
                    self.pitch_error(error)
                if msg.get("target") == "MatchEvent":
                    for item in msg.get("arguments") or []:
                        self.pitch(item)
                elif isinstance(result, dict):
                    self.pitch(result.get("data"), snapshot=True)
            except ValueError:
                continue
            except Exception as exc:
                print("frame error:", repr(exc), flush=True)

    def pitch_error(self, error):
        if "not registered" not in str(error):
            print("PITCH ERROR:", error, flush=True)
        elif self.on_betano_feed:
            self.on_betano_feed = False
            print("\nBetano's feed does not have this match. Open the match "
                  "in Chrome and click Pitch to read Sportradar.\n",
                  flush=True)


async def run(args, watcher):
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
        ctx.on("response", watcher.sportradar)
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        page.on("websocket", on_ws)
        try:
            await page.goto("https://www.betano.ng/",
                            wait_until="domcontentloaded")
        except Exception as exc:
            print("navigate manually:", exc)
        print(f"Watching match {args.event}.")

        while ctx.pages:
            current = ctx.pages[0]
            if watcher.on_betano_feed and "betano.ng" in current.url:
                try:
                    if not watcher.teams:
                        watcher.set_teams(await current.evaluate(
                            GET_INFO, INFO_URL.format(args.event)))
                    await current.evaluate(OPEN_PITCH,
                                           [PITCH_URL, args.event])
                except Exception:
                    pass  # page still loading
            if time.time() - watcher.last > 30:
                print("[no new events for 30s]", flush=True)
                watcher.last = time.time()
            await asyncio.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, help="football match ID")
    args = ap.parse_args()
    out_dir = Path("captures")
    out_dir.mkdir(exist_ok=True)
    try:
        asyncio.run(run(args, Watcher(args.event, out_dir)))
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()

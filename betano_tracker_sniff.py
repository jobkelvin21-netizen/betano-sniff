#!/usr/bin/env python3
"""
betano_tracker_sniff.py - capture the exact goal message from the pitch feed.

py -m pip install playwright msgpack lz4

Learn once: run with an ID, open THAT match and press Pitch.
After that: run with any football match ID and stay on the live page.
    py betano_tracker_sniff.py --event MATCH_ID
"""
import argparse
import asyncio
import base64
import json
import sys
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

import lz4.frame

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
RS = "\x1e"
WINDOW = 60  # seconds allowed between the two feeds
SUB_FILE = Path("subscribe.json")

# opens our own pitch socket inside the page, only if none is open
OPEN_PITCH = r"""([url, frames]) => {
  const old = window.__pitch;
  if (old && old.readyState < 2) return;
  const ws = new WebSocket(url);
  window.__pitch = ws;
  ws.onopen = () => {
    frames.forEach(f => ws.send(f));
    const timer = setInterval(() => {
      if (ws.readyState === 1) ws.send('{"type":6}\x1e');
      else clearInterval(timer);
    }, 10000);
  };
}"""


def clock(t):
    return datetime.fromtimestamp(t).strftime("%H:%M:%S.%f")[:-3]


def pretty(obj):
    return json.dumps(obj, indent=2, ensure_ascii=False)


def decode_frame(payload):
    if isinstance(payload, bytes):
        try:
            import msgpack
            value = msgpack.unpackb(payload, raw=False)
            json.dumps(value)
            return [value]
        except Exception:
            return [{"_binary": base64.b64encode(payload).decode()}]
    out = []
    for chunk in payload.split(RS):
        if chunk.strip():
            try:
                out.append(json.loads(chunk))
            except ValueError:
                out.append({"_unparsed": chunk})
    return out


def unpack(value):
    """base64 + LZ4 -> JSON"""
    if isinstance(value, str) and value.startswith("BCJNG"):
        try:
            return json.loads(lz4.frame.decompress(base64.b64decode(value)))
        except Exception as exc:
            print("DECODE FAILED:", exc)
    return value


class Watcher:
    def __init__(self, match, out_dir):
        self.match = str(match)
        self.out = out_dir / "goals.jsonl"
        self.exact = out_dir / "pitch_goals.txt"
        self.feed_score = None          # {"HOME": n, "AWAY": n}
        self.team_score = None          # {team_id: n}
        self.sides = {}                 # team_id -> HOME / AWAY
        self.types = set()
        self.recent = deque(maxlen=30)
        self.side_goal = None           # (time, side)
        self.team_goal = None           # (time, team, event_type)

    def save(self, record):
        with self.out.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record) + "\n")

    def feed(self, label, msg, now):
        if not isinstance(msg, dict):
            return
        result = msg.get("result")
        if label == "statsstream":
            if msg.get("target") == "MatchEvent":
                for item in msg.get("arguments") or []:
                    self.pitch(item, now)
            elif isinstance(result, dict):
                self.pitch(result.get("data"), now)
            if msg.get("error"):
                print("PITCH ERROR:", msg["error"])
        else:
            self.content(msg.get("arguments", result), now)

    # ---- pitch feed ----------------------------------------------------

    def pitch(self, item, now):
        try:
            ev = json.loads(item) if isinstance(item, str) else item
            if str(ev.get("sportsbook_match_id")) != self.match:
                return
        except (ValueError, AttributeError):
            return
        kind = ev.get("event_type")
        if kind not in self.types:
            self.types.add(kind)
            print(f"\n[new pitch event_type {kind}]\n{pretty(ev)}", flush=True)
        rows = (ev.get("event_data") or {}).get("score")
        if rows:
            self.pitch_score(item, ev, rows, now)
        self.recent.append(ev)

    def pitch_score(self, item, ev, rows, now):
        new = {str(r["team_id"]): int(r["goals"]) for r in rows}
        old, self.team_score = self.team_score, new
        if old == new:
            return
        exact = item if isinstance(item, str) else json.dumps(item)
        print(f"\n\a===== {clock(now)} PITCH SCORE {old} -> {new} =====")
        print(f"EXACT PITCH MESSAGE:\n{exact}", flush=True)
        with self.exact.open("a", encoding="utf-8") as fh:
            fh.write(f"--- {clock(now)} {old} -> {new}\n{exact}\n")

        self.match_totals()
        if old is None:
            up = [t for t in new if new[t]] if sum(new.values()) == 1 else []
        else:
            up = [t for t in new if new[t] > old.get(t, 0)]
        self.save({"source": "pitch", "time": clock(now), "previous": old,
                   "event": ev, "before": list(self.recent)})
        if len(up) == 1:
            self.team_goal = (now, up[0], ev.get("event_type"))
            side = self.sides.get(up[0], "side not known yet")
            print(f">>> PITCH GOAL: team {up[0]} ({side}), "
                  f"event_type {ev.get('event_type')}", flush=True)
            self.link()

    # ---- contenthub (verification) -------------------------------------

    def content(self, node, now, inside=False):
        node = unpack(node)
        if isinstance(node, list):
            for item in node:
                self.content(item, now, inside)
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
                self.content_score(value, now)
            self.content(value, now, here)

    def content_score(self, score, now):
        try:
            new = {"HOME": int(score["home"]), "AWAY": int(score["away"])}
        except (TypeError, ValueError):
            return
        old, self.feed_score = self.feed_score, new
        if old == new:
            return
        print(f"\n[{clock(now)} contenthub score {old} -> {new}]", flush=True)
        self.match_totals()
        if old is None:
            return
        up = [s for s in new if new[s] > old[s]]
        self.save({"source": "contenthub", "time": clock(now),
                   "previous": old, "score": new})
        if len(up) == 1:
            self.side_goal = (now, up[0])
            print(f">>> contenthub says GOAL by {up[0]}", flush=True)
            self.link()

    # ---- who is home, who is away --------------------------------------

    def set_sides(self, team, side):
        other = "AWAY" if side == "HOME" else "HOME"
        self.sides = {t: side if t == team else other
                      for t in (self.team_score or {team: 0})}

    def match_totals(self):
        feed, teams = self.feed_score, self.team_score
        if (self.sides or not feed or not teams or feed["HOME"] == feed["AWAY"]
                or sorted(feed.values()) != sorted(teams.values())):
            return
        for team, goals in teams.items():
            if goals == feed["HOME"]:
                self.set_sides(team, "HOME")
        print("[sides]", self.sides, flush=True)

    def link(self):
        if not self.side_goal or not self.team_goal:
            return
        (t1, side), (t2, team, kind) = self.side_goal, self.team_goal
        if abs(t1 - t2) > WINDOW:
            return
        self.set_sides(team, side)
        result = {"goal": side, "team_id": team, "pitch_event_type": kind,
                  "first": "pitch" if t2 < t1 else "contenthub",
                  "gap_seconds": round(abs(t1 - t2), 3), "sides": self.sides}
        print(f"\n\033[32m*** VERIFIED GOAL ***\n{pretty(result)}\033[0m",
              flush=True)
        self.save({"verified": result})
        self.side_goal = self.team_goal = None


# ---- subscription -------------------------------------------------------

def learn(url, payload, match):
    """Save the request the site sends to open a match's pitch."""
    if not isinstance(payload, str):
        return
    for chunk in payload.split(RS):
        try:
            msg = json.loads(chunk)
        except ValueError:
            continue
        if not isinstance(msg, dict) or "target" not in msg:
            continue
        print(f"[PITCH SENT] {chunk}", flush=True)
        if match in chunk:
            SUB_FILE.write_text(json.dumps(
                {"url": url, "id": match, "request": chunk}), encoding="utf-8")
            print("[learned] saved to subscribe.json", flush=True)
        else:
            print("Your ID is not in that request. Send me the line above.")


def subscription(match):
    if not SUB_FILE.exists():
        return None
    saved = json.loads(SUB_FILE.read_text(encoding="utf-8"))
    handshake = json.dumps({"protocol": "json", "version": 1}) + RS
    request = saved["request"].replace(saved["id"], match) + RS
    return [saved["url"], [handshake, request]]


async def live(args, watcher, out_dir):
    from playwright.async_api import async_playwright

    raw = (out_dir / f"raw-{int(time.time())}.jsonl").open("a", encoding="utf-8")

    def on_frame(label, payload):
        try:
            now = time.time()
            messages = decode_frame(payload)
            raw.write(json.dumps({
                "ts": datetime.now(timezone.utc).isoformat(),
                "sock": label, "messages": messages}) + "\n")
            raw.flush()
            for msg in messages:
                watcher.feed(label, msg, now)
        except Exception as exc:
            print("frame error:", repr(exc), flush=True)

    def on_ws(ws):
        for label in ("statsstream", "contenthub"):
            if label in ws.url:
                name = "PITCH" if label == "statsstream" else label
                print(f"\n[{name} CONNECTED] {ws.url}", flush=True)
                ws.on("framereceived", lambda p, s=label: on_frame(s, p))
                if label == "statsstream":
                    ws.on("framesent",
                          lambda p: learn(ws.url, p, args.event))
                ws.on("close", lambda _, n=name: print(f"[{n} CLOSED]",
                                                       flush=True))

    async with async_playwright() as p:
        ctx = await p.chromium.launch_persistent_context(
            args.profile, channel="chrome", headless=False,
            args=["--disable-blink-features=AutomationControlled"],
            viewport={"width": 1440, "height": 900})
        ctx.on("page", lambda pg: pg.on("websocket", on_ws))
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        page.on("websocket", on_ws)
        try:
            await page.goto(args.url, wait_until="domcontentloaded")
        except Exception as exc:
            print("navigate manually:", exc)

        if SUB_FILE.exists():
            print(f"Stay on the live page. Connecting to {args.event}.")
        else:
            print(f"First time: open match {args.event} and press Pitch.")

        while ctx.pages:
            sub = subscription(args.event)
            current = ctx.pages[0]
            if sub and "betano.ng" in current.url:
                try:
                    await current.evaluate(OPEN_PITCH, sub)
                except Exception:
                    pass  # page is loading, try again shortly
            await asyncio.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, help="football match ID")
    ap.add_argument("--url", default="https://www.betano.ng/")
    ap.add_argument("--profile", default="./betano-profile")
    ap.add_argument("--outdir", default="./captures")
    args = ap.parse_args()
    out_dir = Path(args.outdir)
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        asyncio.run(live(args, Watcher(args.event, out_dir), out_dir))
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()

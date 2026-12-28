#!/usr/bin/env python3
"""
betano_team_names.py - does Betano send team names with the team IDs?

py -m pip install playwright lz4
py betano_team_names.py --event MATCH_ID

When the browser opens, click into the match. Press Ctrl+C after a minute.
Close the tracker first: both use the same browser profile.
"""
import argparse
import asyncio
import base64
import json
import sys
from pathlib import Path

import lz4.frame
from playwright.async_api import async_playwright

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
RS = "\x1e"
PITCH_URL = "wss://www.betano.ng/sbpitches/statsstream/matchhub"
NAME_KEYS = ("participants", "competitors", "teams", "homeTeam",
             "awayTeam", "home_team", "away_team", "teamName", "team_name")

OPEN_PITCH = r"""([url, match]) => {
  if (window.__pitch && window.__pitch.readyState < 2) return;
  const ws = window.__pitch = new WebSocket(url);
  ws.onopen = () => {
    ws.send('{"protocol":"json","version":1}\x1e');
    ws.send(JSON.stringify({arguments: [match], invocationId: "0",
                            target: "Subscribe", type: 1}) + "\x1e");
    setInterval(() => ws.readyState === 1 && ws.send('{"type":6}\x1e'), 10000);
  };
}"""


def expand(node):
    """Unpack JSON strings and lz4 blobs hidden inside messages."""
    if isinstance(node, str):
        try:
            if node.startswith("BCJNG"):
                return expand(json.loads(
                    lz4.frame.decompress(base64.b64decode(node))))
            if node[:1] in "{[":
                return expand(json.loads(node))
        except Exception:
            pass
        return node
    if isinstance(node, list):
        return [expand(x) for x in node]
    if isinstance(node, dict):
        return {k: expand(v) for k, v in node.items()}
    return node


class Finder:
    def __init__(self, match, out_dir):
        self.match = match
        self.messages = []          # (source, decoded message)
        self.team_ids = set()
        self.shown = set()
        self.log = (out_dir / f"raw_{match}.txt").open("a", encoding="utf-8")

    def add(self, source, msg):
        msg = expand(msg)
        self.messages.append((source, msg))
        self.log.write(f"--- {source}\n{json.dumps(msg, ensure_ascii=False)}\n")
        self.log.flush()
        if "statsstream" in source:
            self.learn_ids(msg)

    def learn_ids(self, node):
        if isinstance(node, list):
            for x in node:
                self.learn_ids(x)
        elif isinstance(node, dict):
            if str(node.get("sportsbook_match_id", self.match)) != self.match:
                return
            if node.get("team_id"):
                self.team_ids.add(str(node["team_id"]))
            for v in node.values():
                self.learn_ids(v)

    def search(self, source, node, inside=False):
        if isinstance(node, list):
            for x in node:
                self.search(source, x, inside)
            return
        if not isinstance(node, dict):
            return
        if "eventId" in node:
            inside = str(node["eventId"]) == self.match
        elif str(node.get("id")) == self.match:
            inside = True

        ids = {str(node.get(k)) for k in ("id", "teamId", "team_id")}
        if ids & self.team_ids and ("name" in node or "teamName" in node):
            self.show("TEAM ID WITH NAME", source, node)
        if inside:
            for key in NAME_KEYS:
                if node.get(key):
                    self.show(f"THIS MATCH '{key}'", source, {key: node[key]})
        for k, v in node.items():
            self.search(source, v, inside or k == self.match)

    def show(self, title, source, data):
        text = json.dumps(data, ensure_ascii=False)[:600]
        if text not in self.shown:
            self.shown.add(text)
            print(f"\n== {title} ({source[:90]})\n{text}", flush=True)

    def report(self):
        for source, msg in self.messages:
            self.search(source, msg)

    def frame(self, url, payload):
        if isinstance(payload, bytes):
            return
        for chunk in payload.split(RS):
            try:
                msg = json.loads(chunk)
            except ValueError:
                continue
            if msg != {"type": 6}:
                self.add(url, msg)

    async def response(self, res):
        if "betano.ng" not in res.url:
            return
        try:
            if "json" in res.headers.get("content-type", ""):
                self.add("HTTP " + res.url, await res.json())
        except Exception:
            pass


async def run(finder):
    async with async_playwright() as p:
        ctx = await p.chromium.launch_persistent_context(
            "./betano-profile", channel="chrome", headless=False,
            args=["--disable-blink-features=AutomationControlled"],
            viewport={"width": 1440, "height": 900})

        def watch(page):
            page.on("websocket", lambda ws: ws.on(
                "framereceived", lambda x: finder.frame(ws.url, x)))
            page.on("response", finder.response)

        ctx.on("page", watch)
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        watch(page)
        try:
            await page.goto("https://www.betano.ng/",
                            wait_until="domcontentloaded")
        except Exception as exc:
            print("navigate manually:", exc)

        while ctx.pages:
            try:
                if "betano.ng" in ctx.pages[0].url:
                    await ctx.pages[0].evaluate(
                        OPEN_PITCH, [PITCH_URL, finder.match])
            except Exception:
                pass  # page still loading
            await asyncio.sleep(5)
            finder.report()
            print(f"[{len(finder.messages)} messages, team ids "
                  f"{sorted(finder.team_ids)}]", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, help="football match ID")
    args = ap.parse_args()
    out_dir = Path("captures")
    out_dir.mkdir(exist_ok=True)
    finder = Finder(args.event, out_dir)
    try:
        asyncio.run(run(finder))
    except KeyboardInterrupt:
        pass
    finder.report()
    print("\nteam ids:", sorted(finder.team_ids),
          "| matches found:", len(finder.shown))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""py betano_types.py --event MATCH_ID"""
import argparse
import asyncio
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

from playwright.async_api import async_playwright

import betano_tracker_sniff as t

LABEL = re.compile(r"card|corner|kick|throw|offside|foul|penalty|substitut|"
                   r"injur|shot|save|goal|attack|possession|var\b", re.I)
seen = defaultdict(Counter)   # type -> labels seen on screen
teams = {}                    # team_id -> name
tasks = set()


async def read_screen(page, kind, team_id):
    name = teams.get(str(team_id), "").replace(" FC", "").lower()
    if not name:
        return
    found = set()
    for delay in (0.5, 1, 1.5):
        await asyncio.sleep(delay)
        for frame in page.frames:
            try:
                text = await frame.inner_text("body", timeout=1000)
            except Exception:
                continue
            lines = [x.strip() for x in text.splitlines() if x.strip()]
            for above, line in zip(lines, lines[1:]):
                if name in line.lower():
                    found.update(x for x in (above, line)
                                 if len(x) < 40 and LABEL.search(x))
    seen[kind].update(found)
    print(f"TYPE {kind} ({name}): screen showed {sorted(found) or 'nothing'}"
          f" | totals {seen[kind].most_common(3)}", flush=True)


def on_frame(page, payload):
    if isinstance(payload, bytes):
        return
    for chunk in payload.split(t.RS):
        try:
            msg = json.loads(chunk)
            if msg.get("target") != "MatchEvent":
                continue
            for item in msg["arguments"]:
                ev = json.loads(item)
                kind = ev.get("event_type")
                if kind not in (0, 8):
                    team_id = (ev.get("event_data") or {}).get("team_id")
                    task = asyncio.create_task(read_screen(page, kind, team_id))
                    tasks.add(task)
        except (ValueError, KeyError, AttributeError):
            continue


async def on_response(res, out):
    """Save the parts of Betano's own code that mention event types."""
    if "javascript" not in res.headers.get("content-type", ""):
        return
    try:
        code = await res.text()
    except Exception:
        return
    hits = list(re.finditer(r"event_type|DANGEROUS_?ATTACK|YELLOW_?CARD",
                            code, re.I))[:20]
    if hits:
        with out.open("a", encoding="utf-8") as fh:
            for m in hits:
                part = code[max(m.start() - 200, 0):m.end() + 400]
                fh.write(f"--- {res.url}\n{part}\n")
        print(f"[type code saved from {res.url[:70]}]")


async def run(match):
    Path("captures").mkdir(exist_ok=True)
    out = Path("captures") / "type_code.txt"
    async with async_playwright() as p:
        ctx = await p.chromium.launch_persistent_context(
            "./betano-profile", channel="chrome", headless=False,
            args=["--disable-blink-features=AutomationControlled"],
            viewport={"width": 1440, "height": 900})
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        page.on("response", lambda r: on_response(r, out))
        page.on("websocket", lambda ws: ws.on(
            "framereceived", lambda x: on_frame(page, x))
            if "statsstream" in ws.url else None)
        await page.goto("https://www.betano.ng/", wait_until="domcontentloaded")
        print("Now open the match and keep the pitch visible.")
        while ctx.pages:
            try:
                if not teams:
                    info = await page.evaluate(t.GET_INFO,
                                               t.INFO_URL.format(match))
                    data = info["data"]["match"]
                    for side in ("home", "away"):
                        teams[str(data[side + "_team_id"])] = data[side + "_team"]
                    print(teams)
                await page.evaluate(t.OPEN_PITCH, [t.PITCH_URL, match])
            except Exception:
                pass  # page still loading
            await asyncio.sleep(3)


ap = argparse.ArgumentParser()
ap.add_argument("--event", required=True)
try:
    asyncio.run(run(ap.parse_args().event))
except KeyboardInterrupt:
    for kind, labels in sorted(seen.items()):
        print(f"TYPE {kind}: {labels.most_common(3)}")

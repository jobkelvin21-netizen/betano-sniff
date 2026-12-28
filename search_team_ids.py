#!/usr/bin/env python3
"""
search_team_ids.py - look for a link between pitch team IDs and team names
in everything already saved by betano_team_names.py.

py search_team_ids.py --event MATCH_ID --names Felixstowe Oakley
"""
import argparse
import re
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, help="football match ID")
    ap.add_argument("--names", nargs="+", required=True,
                    help="one word from each team name")
    args = ap.parse_args()

    raw = Path("captures") / f"raw_{args.event}.txt"
    if not raw.exists():
        sys.exit(f"{raw} not found. Run betano_team_names.py first.")

    # each block is: source line, then the message
    blocks = []
    for block in raw.read_text(encoding="utf-8").split("--- "):
        source, _, body = block.partition("\n")
        if body:
            blocks.append((source, body))

    # learn the pitch team IDs from this match's stream messages
    ids = set()
    for source, body in blocks:
        if "statsstream" in source and args.event in body:
            ids.update(re.findall(r'"team_id": "?(\d+)', body))
    if not ids:
        sys.exit("No pitch team IDs saved for this match.")
    print("pitch team IDs:", sorted(ids))

    id_pattern = r"\b(" + "|".join(ids) + r")\b"
    name_pattern = "|".join(map(re.escape, args.names))

    seen = set()
    for source, body in blocks:
        # names inside the stream, pitch IDs everywhere else
        pattern = name_pattern if "statsstream" in source else id_pattern
        for m in re.finditer(pattern, body, re.IGNORECASE):
            text = body[max(m.start() - 150, 0):m.end() + 150]
            if text not in seen:
                seen.add(text)
                print(f"\n== found {m.group()} in {source[:90]}\n{text}")

    print(f"\n{len(seen)} places found" if seen else
          "\nNo link found in the saved data.")


if __name__ == "__main__":
    main()

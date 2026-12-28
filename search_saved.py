# py search_saved.py 70110 77232
import base64, json, re, sys
from pathlib import Path
import lz4.frame

def texts(node):
    if isinstance(node, dict):
        yield json.dumps(node)
        node = list(node.values())
    if isinstance(node, list):
        for item in node:
            yield from texts(item)
    elif isinstance(node, str) and node.startswith("BCJNG"):
        try:
            data = lz4.frame.decompress(base64.b64decode(node))
            yield from texts(json.loads(data))
        except Exception:
            pass

# whole numbers only, so 70110 does not match 97011078
wanted = re.compile(r"\b(" + "|".join(map(re.escape, sys.argv[1:])) + r")\b")

for path in Path("captures").glob("raw-*.jsonl"):
    for line in path.open(encoding="utf-8"):
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if "contenthub" not in rec["sock"]:
            continue
        hits = [t for t in texts(rec["messages"]) if wanted.search(t)]
        if hits:
            # the smallest object holding an ID is the most useful
            print(path.name, min(hits, key=len)[:800])
            sys.exit()
print("Team IDs not found in saved contenthub data.")

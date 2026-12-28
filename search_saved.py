# py search_saved.py 70110 77232
import base64, json, sys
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

for path in Path("captures").glob("raw-*.jsonl"):
    for line in path.open(encoding="utf-8"):
        rec = json.loads(line)
        if "contenthub" not in rec["sock"]:
            continue
        # smallest objects holding the ID come last
        hits = [t for t in texts(rec["messages"])
                if any(i in t for i in sys.argv[1:])]
        if hits:
            print(path.name, min(hits, key=len)[:800])
            sys.exit()
print("Team IDs not found in saved contenthub data.")

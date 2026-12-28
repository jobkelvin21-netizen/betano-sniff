import asyncio, json
import fb_odds

fb_odds.handle = lambda data, log: fb_odds.out(json.dumps(data)[:300], log)

try:
    with open("fb_raw.log", "a", encoding="utf-8") as log:
        asyncio.run(fb_odds.run(log))
except KeyboardInterrupt:
    pass

# py find_teams.py 70110 77232
import asyncio
import sys
from playwright.async_api import async_playwright

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
IDS = sys.argv[1:]


def check(source, text):
    for team in IDS:
        at = text.find(team)
        if at >= 0:
            print(f"\n=== {team} in {source}")
            print(text[max(0, at - 300):at + 300], flush=True)


async def on_response(response):
    if "json" in response.headers.get("content-type", ""):
        try:
            check(response.url, await response.text())
        except Exception:
            pass


def on_ws(ws):
    ws.on("framereceived",
          lambda p: isinstance(p, str) and check(ws.url, p))


async def main():
    async with async_playwright() as p:
        browser = await p.chromium.launch(channel="chrome", headless=False)
        page = await browser.new_page()
        page.on("response", on_response)
        page.on("websocket", on_ws)
        await page.goto("https://www.betano.ng/",
                        wait_until="domcontentloaded")
        print("Open the match and press Pitch.", flush=True)
        while not page.is_closed():
            await page.wait_for_timeout(300)


asyncio.run(main())

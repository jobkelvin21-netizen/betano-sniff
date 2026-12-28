#!/usr/bin/env python3
"""
py -m pip install cryptography websockets

First capture the SAME live match (once):
  py sb_odds.py capture "<sportybet url>"      -> sb_sub.json
  py fb_odds.py capture "<football.com url>"   -> fb_sub.json

py api_test.py sporty "<url>" --stake 10
py api_test.py fb     "<url>" --stake 10
py api_test.py fb     "<url>" --cashout BETID    (cash out only, no new bet)
"""
import argparse, asyncio, base64, getpass, hashlib, http.client, json, re, secrets
import threading, time, urllib.parse, uuid
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

import websockets
from cryptography.hazmat.primitives import padding as spad
from cryptography.hazmat.primitives.asymmetric import padding as apad
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicNumbers
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

SITES = {"sporty": ("www.sportybet.com", "2", "sb_sub.json"),
         "fb": ("www.football.com", "8", "fb_sub.json")}
MARKETS = {"8": ("6", "7", "8"), "62": ("6", "7", "8"), "18": ("12",), "68": ("12",)}
UA = ("Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/122.0.0.0 Mobile Safari/537.36")
N_HEX = ("c207d6f2db3fa03c7545b7e73d97550f30ef5c3019c4ba5f303fe7b1d2059c22"
         "eebde8a8cbd87310e91f84f7ecf697d365dfdb7ad5522b6fb185ea33281cf456"
         "ed845320a2e59cbaf507b1741554a478f7c21e06996018a20f00b0baffc65aeeb"
         "3b36193f6992b0f240ce84bce3bc07a4187d5ba5c5543884a6b624aab0507cf")
ORDER_PATH = "/api/ng/orders/order"
CASH_PATH = "/api/ng/realSportsGame/cashOut"

HOST = OPER = COOKIE = EVENT = ""
LIVE = {}                                   # (market, spec) -> latest socket data
INFO = {"score": "?", "clock": "?", "period": "?", "msgs": 0}
LOCK = threading.Lock()


# ================= browserless live odds =================
def on_data(data):
    with LOCK:
        INFO["msgs"] += 1
        if isinstance(data, dict):
            if "eventScore" in data:
                INFO.update(score=data["eventScore"],
                            clock=data.get("eventPlayedTime", "?"),
                            period=data.get("eventMatchStatus", "?"))
            return
        if not isinstance(data, list) or len(data) < 4:
            return
        t = str(data[0]).split("^")
        if len(t) < 8 or t[3] != EVENT or t[5] not in MARKETS:
            return
        key = (t[5], "" if t[6] == "~" else t[6])
        if t[-1] == "status" and key in LIVE:
            LIVE[key]["status"] = str(data[2])
        elif t[-1] == "odds":
            outs = {}
            for item in next((x for x in data if isinstance(x, list)), []):
                f = str(item).split("#")
                if len(f) > 6:
                    outs[f[0]] = (f[1], float(f[2] or 0), f[3], f[6])
            LIVE[key] = {"status": str(data[2]), "product": t[4],
                         "sport": f"sr:sport:{t[0]}", "name": data[3], "outs": outs}


def decode(text):
    try:
        body = json.loads(text[text.index("["):])[1]
        if isinstance(body.get("data"), str):
            body = json.loads(body["data"])
        raw = body["body"]
        return json.loads(base64.b64decode(raw + "=" * (-len(raw) % 4)))
    except Exception:
        return None


async def socket_loop(cfg):
    u = urlsplit(cfg["ws"])
    q = [(k, v) for k, v in parse_qsl(u.query) if k not in ("sid", "t")]
    eio = dict(q).get("EIO", "3")
    url = urlunsplit((u.scheme, u.netloc, u.path, urlencode(q), ""))

    async def ping(ws, every):
        while True:
            await asyncio.sleep(every)
            await ws.send("2")

    while True:
        task = None
        try:
            async with websockets.connect(
                    url, origin=cfg["origin"], user_agent_header=cfg["ua"],
                    ping_interval=None, max_size=None) as ws:
                info = json.loads((await ws.recv())[1:])
                if eio == "4" and not any(f.startswith("40") for f in cfg["sent"]):
                    await ws.send("40")
                for f in cfg["sent"]:
                    await ws.send(f)
                if eio == "3":
                    task = asyncio.create_task(
                        ping(ws, info.get("pingInterval", 25000) / 1000))
                while True:
                    msg = await asyncio.wait_for(ws.recv(), timeout=60)
                    if msg == "2":
                        await ws.send("3")
                        continue
                    data = decode(str(msg))
                    if data is not None:
                        on_data(data)
        except Exception as e:
            print(f"\n[socket] reconnecting: {type(e).__name__}: {e}")
            with LOCK:
                LIVE.clear()                 # never keep odds from a dead socket
            await asyncio.sleep(2)
        finally:
            if task:
                task.cancel()


def selections():
    rows = []
    with LOCK:
        for (mid, spec), m in LIVE.items():
            if m["status"] != "0":
                continue
            for oid, (desc, odds, active, prob) in m["outs"].items():
                if oid in MARKETS[mid] and active == "1" and odds > 1.01:
                    rows.append({"market": mid, "spec": spec, "outcome": oid,
                                 "name": f"{m['name']} - {desc}", "odds": odds,
                                 "prob": prob, "product": m["product"], "sport": m["sport"]})
    return rows


def live_line(bet):
    with LOCK:
        head = "[{score} {clock} {period}]".format(**INFO)
        m = LIVE.get((bet["market"], bet["spec"])) if bet else None
        if not m or bet["outcome"] not in m["outs"]:
            return head
        desc, odds, active, _ = m["outs"][bet["outcome"]]
    state = "open" if m["status"] == "0" and active == "1" else "LOCKED"
    return f"{head} {bet['name']} now {odds:.2f} ({state})"


# ================= API (same calls as betbot.py) =================
def b64e(b):
    return base64.b64encode(b).decode()


def aes_encrypt(plain, key):
    iv = secrets.token_bytes(16)
    p = spad.PKCS7(128).padder()
    data = p.update(plain.encode()) + p.finalize()
    c = Cipher(algorithms.AES(key), modes.CBC(iv)).encryptor()
    return b64e(iv + c.update(data) + c.finalize())


def aes_decrypt(payload, key):
    raw = base64.b64decode(payload.strip())
    d = Cipher(algorithms.AES(key), modes.CBC(raw[:16])).decryptor()
    data = d.update(raw[16:]) + d.finalize()
    u = spad.PKCS7(128).unpadder()
    return (u.update(data) + u.finalize()).decode()


def headers(extra=None):
    base = f"https://{HOST}"
    h = {"User-Agent": UA, "Accept": "application/json, text/plain, */*",
         "Origin": base, "Referer": base + "/ng/m/",
         "Platform": "wap", "ClientId": "wap", "OperId": OPER}
    if COOKIE:
        h["Cookie"] = COOKIE
    h.update(extra or {})
    return h


def cash_ref():
    return f"https://{HOST}/ng/m/my_accounts/open_bets?from=nav_bar"


def conn():
    return http.client.HTTPSConnection(HOST, timeout=20)


def send(c, method, path, body=None, extra=None):
    c.request(method, path, body=body, headers=headers(extra))
    r = c.getresponse()
    return r.status, r.read()


def parse(st, body, key=None):
    if key:
        try:
            return json.loads(aes_decrypt(body.decode(), key))
        except Exception:
            pass
    try:
        return json.loads(body)
    except Exception:
        return {"http": st, "raw": body.decode("utf-8", "ignore")[:300]}


def call(method, path, body=None, extra=None, key=None):
    c = conn()
    try:
        st, data = send(c, method, path, body, extra)
        return parse(st, data, key)
    finally:
        c.close()


def get(path, params, referer=None):
    params["_t"] = int(time.time() * 1000)
    return call("GET", f"{path}?{urllib.parse.urlencode(params)}",
                extra={"Referer": referer} if referer else None)


def channel(c, referer=None):
    aes = secrets.token_bytes(16)
    plain = "password=" + urllib.parse.quote(b64e(aes), safe="")
    rsa = RSAPublicNumbers(65537, int(N_HEX, 16)).public_key()
    extra = {"Content-Type": "text/plain"}
    if referer:
        extra["Referer"] = referer
    st, body = send(c, "POST", "/api/ng/base/cipher",
                    b64e(rsa.encrypt(plain.encode(), apad.PKCS1v15())).encode(), extra)
    cj = parse(st, body)
    if cj.get("bizCode") != 10000:
        raise RuntimeError(f"cipher failed: {cj}")
    return aes, cj["data"]["transId"]


def send_enc(c, aes, tid, path, payload, referer=None):
    extra = {"Content-Type": "application/json;charset=UTF-8",
             "encryption-type": "2", "transId": tid}
    if referer:
        extra["Referer"] = referer
    st, body = send(c, "POST", path,
                    aes_encrypt(json.dumps(payload, separators=(",", ":")), aes).encode(), extra)
    return parse(st, body, aes)


def login(phone, password):
    global COOKIE
    cj = call("POST", "/api/ng/patron/cipher", b"", {"Content-Type": "text/plain"})
    if not cj.get("data"):
        raise SystemExit(f"login cipher failed: {cj}")
    urs, key = cj["data"]["ursId"], base64.b64decode(cj["data"]["password"])
    bare = "".join(ch for ch in phone if ch.isdigit()).lstrip("0")
    if bare.startswith("234"):
        bare = bare[3:]
    resp = {}
    for user in (bare, "234" + bare, "0" + bare):
        device = str(uuid.uuid4())
        form = (f"username={user}&password={hashlib.md5(password.encode()).hexdigest()}"
                f"&keepSignedIn=false")
        resp = call("POST", "/api/ng/patron/accessToken", aes_encrypt(form, key).encode(),
                    {"Content-Type": "text/plain", "encryption-type": "1", "ursId": urs,
                     "Fingerprint": secrets.token_hex(16), "Cookie": f"deviceId={device}"},
                    key)
        if resp.get("bizCode") == 10000:
            d = resp["data"]
            COOKIE = (f"deviceId={device}; accessToken={d.get('accessToken', '')}; "
                      f"refreshToken={d.get('refreshToken', '')}; userId={d.get('userId', '')}")
            return
    raise SystemExit(f"LOGIN FAILED: bizCode {resp.get('bizCode')} {resp.get('message', '')}")


def balance():
    j = get("/api/ng/pocket/v1/wallet/assetsInfo", {})
    v = (j.get("data") or {}).get("balance")
    return float(v) / 10000 if v is not None else f"unknown: {str(j)[:200]}"


def place(s, stake):
    units = int(round(stake * 10000))
    sid = f"uof:{s['product']}/{s['sport']}/{s['market']}/{s['outcome']}"
    if s["spec"]:
        sid += f"?{s['spec']}"
    sel = {"eventId": EVENT, "id": sid, "odds": f"{s['odds']:.2f}", "probability": s["prob"],
           "banker": False, "betPosition": 0, "sportId": s["sport"]}
    if s["spec"]:
        sel["specifier"] = s["spec"]
    order = {"bizType": 1, "orderType": 1,
             "subBizType": 2 if s["product"] == "1" else 1,
             "paymentType": 0, "actualPayAmount": units, "isBonusFactor": False,
             "ticket": {"selections": [sel],
                        "bets": [{"selectedSystems": [1], "stake": {"value": units},
                                  "selectionRefs": [{"selectionIndex": 0}]}]}}
    resp = {}
    for _ in range(2):
        c = conn()
        try:
            aes, tid = channel(c)
            t0 = time.time()
            resp = send_enc(c, aes, tid, ORDER_PATH, order)
            print(f"order answered in {(time.time() - t0) * 1000:.0f} ms")
        finally:
            c.close()
        if resp.get("bizCode") != 19414:     # 19414 = not read, safe to resend once
            break
    return resp


# ================= cash out =================
def open_bets():
    """[(bet_id, raw text of that bet)]"""
    j = get("/api/ng/realSportsGame/cashAbleBets", {"pageSize": 30, "pageNum": 1}, cash_ref())
    found = []

    def walk(n):
        if isinstance(n, list):
            for v in n:
                walk(v)
        elif isinstance(n, dict):
            bid = n.get("id") or n.get("betId")
            if bid and "bet" in str(bid):
                found.append((str(bid), json.dumps(n)))
            for v in n.values():
                walk(v)

    walk(j.get("data"))
    return found


def find_bet_id(order_id, before):
    for _ in range(15):
        bets = open_bets()
        for bid, raw in bets:                # the bet carrying OUR order id
            if order_id and order_id in raw:
                return bid
        new = {bid for bid, raw in bets if bid not in before and EVENT in raw}
        if len(new) == 1:                    # or the only new bet on this match
            return new.pop()
        time.sleep(1)
    return None


def offer(bet_id):
    j = get("/api/ng/realSportsGame/cashAbleBet", {"betId": bet_id}, cash_ref())
    d = j.get("data") or {}
    return (float((d.get("cashOut") or {}).get("maxCashOutAmount") or 0),
            float(d.get("stake") or 0))


def cashout(bet_id, stake, amount):
    c = conn()
    try:
        aes, tid = channel(c, cash_ref())
        send_enc(c, aes, tid, CASH_PATH + "/data", {"betId": bet_id}, cash_ref())
        cur, last = str(float(amount)), {}
        for _ in range(5):
            last = send_enc(c, aes, tid, CASH_PATH,
                            {"betId": bet_id, "usedStake": str(float(stake)),
                             "isPartial": False, "amount": cur}, cash_ref())
            if last.get("bizCode") != 32000:  # 32000 = the offer moved
                break
            new = (last.get("data") or {}).get("maxCashOutAmount")
            if not new:
                break
            cur = str(float(new))
            time.sleep(0.4)
        return last, cur
    finally:
        c.close()


def cashout_menu(bet_id, bet):
    print(f"BET ID: {bet_id}")
    while True:
        amount, stake = offer(bet_id)
        print(live_line(bet))
        print(f"Cash-out offer: N{amount:.2f}" if amount > 0 else "No cash-out offer right now")
        cmd = input("c = cash out, Enter = refresh, q = quit: ").strip().lower()
        if cmd == "q":
            return
        if cmd == "c" and amount > 0:
            r, sent = cashout(bet_id, stake, amount)
            print("bizCode:", r.get("bizCode"), "|", r.get("innerMsg") or r.get("message") or "")
            if r.get("bizCode") == 10000:
                print(f"CASHED OUT N{sent}. Balance: {balance()}")
                return


def main():
    global HOST, OPER, EVENT
    ap = argparse.ArgumentParser()
    ap.add_argument("site", choices=SITES)
    ap.add_argument("url")
    ap.add_argument("--stake", type=float, default=10)
    ap.add_argument("--cashout", default="", help="bet id: cash out only")
    a = ap.parse_args()
    HOST, OPER, sub = SITES[a.site]
    m = re.search(r"sr:match:\d+", a.url)
    if not m:
        raise SystemExit("URL must contain sr:match:ID")
    EVENT = m.group(0)

    if not Path(sub).exists():
        raise SystemExit(f"{sub} not found. Run the capture command first.")
    cfg = json.loads(Path(sub).read_text())
    if not any(re.search(EVENT + r"(?!\d)", f) for f in cfg["sent"]):
        raise SystemExit(f"{sub} is for another match. Capture this one first.")
    threading.Thread(target=lambda: asyncio.run(socket_loop(cfg)), daemon=True).start()

    login(input("Phone: ").strip(), getpass.getpass("Password (hidden): "))
    print(f"LOGIN OK on {HOST} (OperId {OPER})\nBalance: {balance()}")

    if a.cashout:
        cashout_menu(a.cashout, None)
        return

    while True:                              # odds come from the socket only
        rows = selections()
        print("\n[{score} {clock} {period}] socket messages: {msgs}".format(**INFO))
        for i, s in enumerate(rows, 1):
            print(f"{i:2}. [{s['market']}] {s['name']} {s['spec']} @ {s['odds']:.2f}")
        pick = input("Number to bet, Enter = refresh, q = quit: ").strip().lower()
        if pick == "q":
            return
        if pick.isdigit() and 1 <= int(pick) <= len(rows):
            break
    want = rows[int(pick) - 1]
    if input(f"REAL bet N{a.stake:.2f} on {want['name']}? type yes: ").strip() != "yes":
        return

    before = {bid for bid, _ in open_bets()}
    fresh = next((s for s in selections()
                  if all(s[k] == want[k] for k in ("market", "spec", "outcome"))), None)
    if not fresh:
        raise SystemExit("Selection is now locked, nothing sent.")
    print(f"Sending at odds {fresh['odds']:.2f}")
    try:
        r = place(fresh, a.stake)
    except Exception as e:
        raise SystemExit(f"Error: {e}. Check open bets before trying again.")
    print("bizCode:", r.get("bizCode"), "|", r.get("innerMsg") or r.get("message") or "")
    if r.get("bizCode") != 10000:
        return
    order_id = str((r.get("data") or {}).get("orderId") or "")
    print("orderId:", order_id, "| Balance:", balance())
    bet_id = find_bet_id(order_id, before)
    if not bet_id:
        print("Bet placed but no cashable bet id found. Check open bets on the site.")
        return
    cashout_menu(bet_id, fresh)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass

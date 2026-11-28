import asyncio
import json
import os
import signal
import threading
from datetime import datetime, time as dtime
from queue import Queue
import pandas as pd
import pyotp
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2
from logzero import logger
import websockets
import credentials
# ── Token master ──────────────────────────────────────────────────────────────
def scrpt(spot_price):
    """Build NIFTY option token map + subscription list (exchangeType 2 = NFO)."""
    import requests

    url = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
    response = requests.get(url)
    data = response.json()

    nifty_options = [
        item for item in data
        if item.get("name") == "NIFTY" and item.get("instrumenttype") == "OPTIDX"
    ]

    expiry_dates = sorted(
        list(set(item["expiry"] for item in nifty_options)),
        key=lambda x: datetime.strptime(x, "%d%b%Y")
    )
    next_expiry = expiry_dates[0]

    filtered_nifty_options = [
        item for item in nifty_options if item["expiry"] == next_expiry
    ]

    chain = {}
    print("Building NIFTY tokens....")
    for option in filtered_nifty_options:
        symbol      = option["symbol"]
        token       = option["token"]
        strike_type = symbol[-2:]
        strike      = int(float(option['strike']) / 100)
        symbol      = f"NIFTY{strike}{strike_type}"
        chain[symbol] = str(token)

    strikes     = sorted({int(key.replace('NIFTY','')[:-2]) for key in chain.keys()})
    atm_strike  = min(strikes, key=lambda x: abs(x - int(spot_price)))
    range_limit = 15 * 50   # ATM ±500 pts = 21 strikes — covers full session without refresh
    lower, upper = atm_strike - range_limit, atm_strike + range_limit

    chain = {
        k: v for k, v in chain.items()
        if lower <= int(k.replace('NIFTY','')[:-2]) <= upper
    }

    # Index keys — excluded from NFO subscription, handled per exchange below
    _INDEX_KEYS = ("NIFTY", "BANKNIFTY", "SENSEX")
    chain.update({"NIFTY": "26000", "BANKNIFTY": "26009", "SENSEX": "99919000"})

    # Subscribe only the filtered option tokens — not index symbols
    filtered_tokens = [v for k, v in chain.items() if k not in _INDEX_KEYS]
    token_list = [{"exchangeType": 2, "tokens": filtered_tokens}]

    print(f"[scrpt] {len(filtered_tokens)} NIFTY option tokens  |  expiry: {next_expiry}  |  ATM: {atm_strike}")
    return chain, token_list


def scrpt_sensex(sensex_spot_price):
    """
    Build SENSEX option token map + subscription list (exchangeType 3 = BSE).

    Angel One ScripMaster fields for SENSEX options:
      name            → "SENSEX"
      instrumenttype  → "OPTIDX"
      exchange        → "BFO"          (BSE Futures & Options)
      strike          → stored in paise, divide by 100 for actual strike
      symbol          → e.g. "SENSEX25APR2482000CE"
      token           → BSE token (used as-is for exchangeType 4 = BSE_FO)

    ATM window: ±1000 pts in steps of 100 (21 strikes each side).
    """
    import requests

    url = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
    response = requests.get(url)
    data = response.json()

    sensex_options = [
        item for item in data
        if item.get("name") == "SENSEX" and item.get("instrumenttype") == "OPTIDX"
    ]

    if not sensex_options:
        logger.warning("[scrpt_sensex] No SENSEX options found in ScripMaster — skipping")
        return {}, []

    expiry_dates = sorted(
        list(set(item["expiry"] for item in sensex_options)),
        key=lambda x: datetime.strptime(x, "%d%b%Y")
    )
    next_expiry = expiry_dates[0]

    filtered = [item for item in sensex_options if item["expiry"] == next_expiry]

    chain = {}
    print("Building SENSEX tokens....")
    for option in filtered:
        raw_sym     = option["symbol"]          # e.g. "SENSEX25APR2482000CE"
        token       = option["token"]
        strike_type = raw_sym[-2:]              # "CE" or "PE"
        strike      = int(float(option["strike"]) / 100)
        symbol      = f"SENSEX{strike}{strike_type}"
        chain[symbol] = str(token)

    strikes    = sorted({int(k.replace("SENSEX","")[:-2]) for k in chain.keys()})
    atm_strike = min(strikes, key=lambda x: abs(x - int(sensex_spot_price)))
    range_limit = 4 * 100  # ATM ±2000 pts (SENSEX moves in 100-pt steps)
    lower, upper = atm_strike - range_limit, atm_strike + range_limit

    chain = {
        k: v for k, v in chain.items()
        if lower <= int(k.replace("SENSEX","")[:-2]) <= upper
    }

    filtered_tokens = list(chain.values())
    token_list = [{"exchangeType": 4, "tokens": filtered_tokens}]  # 4 = BSE_FO

    print(f"[scrpt_sensex] {len(filtered_tokens)} SENSEX option tokens  |  expiry: {next_expiry}  |  ATM: {atm_strike}")
    return chain, token_list


# ── CONFIG ────────────────────────────────────────────────────────────────────
API_KEY      = credentials.apikey()
CLIENT_CODE  = credentials.clientcode()
PASSWORD     = credentials.password()
TOTP_SECRET  = credentials.totp()

# Auto-shutdown time (IST) — safety net alongside run.sh scheduler
MARKET_CLOSE = dtime(15, 35)

# ── GLOBALS ───────────────────────────────────────────────────────────────────
live_ltp_data = {}
ltp_queue     = Queue()
clients       = set()

# ── SmartAPI Login ────────────────────────────────────────────────────────────
logger.info("Logging in to SmartAPI …")
otp          = pyotp.TOTP(TOTP_SECRET).now()
obj          = SmartConnect(API_KEY)
session_data = obj.generateSession(CLIENT_CODE, PASSWORD, otp)
AUTH_TOKEN   = session_data['data']['jwtToken']
FEED_TOKEN   = obj.getfeedToken()
logger.info("SmartAPI login successful ✅")

# ── Startup market snapshot ───────────────────────────────────────────────────
nifty_spot_ltp  = obj.ltpData("NSE", "NIFTY",   "99926000")["data"]["ltp"]
india_vix       = obj.ltpData("NSE", "India VIX","99926017")["data"]["ltp"]
sensex_spot_ltp = obj.ltpData("BSE", "SENSEX",  "99919000")["data"]["ltp"]

nifty_spot_rupees  = round(float(nifty_spot_ltp),  2)
sensex_spot_rupees = round(float(sensex_spot_ltp), 2)

logger.info(f"Startup → Nifty Spot: ₹{nifty_spot_rupees}  |  SENSEX: ₹{sensex_spot_rupees}  |  India VIX: {india_vix}")

with open("vixdata.json", "w") as f:
    json.dump({
        "VIX":        india_vix,
        "updated_at": datetime.now().strftime("%H:%M:%S")
    }, f, indent=4)

# ── Build token maps ──────────────────────────────────────────────────────────
nifty_chain,  nifty_token_list  = scrpt(nifty_spot_rupees)
sensex_chain, sensex_token_list = scrpt_sensex(sensex_spot_rupees)

# Merge both option chains into one token map (index symbols added separately)
_INDEX_KEYS = ("NIFTY", "BANKNIFTY", "SENSEX")
combined_chain = {}
combined_chain.update({k: v for k, v in nifty_chain.items()  if k not in _INDEX_KEYS})
combined_chain.update({k: v for k, v in sensex_chain.items() if k not in _INDEX_KEYS})
# Re-add index entries for the LTP lookup table
combined_chain.update({"NIFTY": "26000", "BANKNIFTY": "26009", "SENSEX": "99919000"})

with open("tokendata.json", "w") as f:
    json.dump(combined_chain, f, indent=4)

# ── Build final subscription list ─────────────────────────────────────────────
token_list = []
token_list.extend(nifty_token_list)                          # exchangeType 2 — NIFTY options (NFO)
token_list.extend(sensex_token_list)                         # exchangeType 4 — SENSEX options (BFO)
token_list.extend([
    {"exchangeType": 1, "tokens": ["26000"]},                # NIFTY index (NSE)
    {"exchangeType": 1, "tokens": ["26009"]},                # BANKNIFTY index (NSE)
    {"exchangeType": 3, "tokens": ["99919000"]},             # SENSEX index (BSE)
])

logger.info(f"Total subscription blocks: {len(token_list)}")

# ── Load Token Map into DataFrame ─────────────────────────────────────────────
with open("tokendata.json", "r") as f:
    token_map = json.load(f)
token_df = pd.DataFrame(list(token_map.items()), columns=["symbol", "token"])

# ── Background thread: LTP queue → live_ltp_data ─────────────────────────────
def update_live_data():
    while True:
        try:
            message = ltp_queue.get(timeout=0.1)
        except Exception:
            continue
        try:
            token = str(message["token"])
            ltp   = round(float(message["last_traded_price"]) / 100, 2)
            row   = token_df[token_df["token"] == token]
            if not row.empty:
                live_ltp_data[row.iloc[0]["symbol"]] = ltp
            else:
                _idx = {"26000": "NIFTY", "26009": "BANKNIFTY", "99919000": "SENSEX"}
                if token in _idx:
                    live_ltp_data[_idx[token]] = ltp
        except Exception as e:
            logger.warning(f"[LTP] parse error: {e}")

# ── SmartAPI WS setup ─────────────────────────────────────────────────────────
correlation_id = "LIVE_LTP_DATA"
mode           = 1
sws            = SmartWebSocketV2(AUTH_TOKEN, API_KEY, CLIENT_CODE, FEED_TOKEN)

def on_data(wsapp, message):  ltp_queue.put(message)
def on_open(wsapp):
    logger.info("SmartAPI WebSocket opened ✅")
    sws.subscribe(correlation_id, mode, token_list)
def on_error(wsapp, error):   logger.error(f"SmartAPI error: {error}")
def on_close(wsapp):
    logger.warning("SmartAPI WebSocket closed ❌ — reconnecting in 5s …")
    import time
    time.sleep(5)
    try:
        sws.connect()
    except Exception as e:
        logger.error(f"Reconnect failed: {e}")

sws.on_open  = on_open
sws.on_data  = on_data
sws.on_error = on_error
sws.on_close = on_close

def start_websocket():
    logger.info("📡 Connecting to SmartAPI WebSocket …")
    sws.connect()

# ── Async task: hourly VIX refresh ───────────────────────────────────────────
async def vix_refresh_loop():
    """
    Re-fetches India VIX from SmartAPI REST every 60 minutes.
    Writes {VIX, updated_at} to vixdata.json atomically via a .tmp file.
    First refresh happens 1 hour after startup.
    """
    while True:
        await asyncio.sleep(3600)
        try:
            raw = obj.ltpData("NSE", "India VIX", "99926017")["data"]["ltp"]
            vix = round(float(raw), 2)
            ts  = datetime.now().strftime("%H:%M:%S")
            tmp = "vixdata.json.tmp"
            with open(tmp, "w") as f:
                json.dump({"VIX": vix, "updated_at": ts}, f, indent=4)
            os.replace(tmp, "vixdata.json")
            logger.info(f"[VIX] refreshed → {vix}  ({ts})")
        except Exception as e:
            logger.warning(f"[VIX] refresh failed: {e}")

# ── Async task: auto-shutdown at 15:35 IST ───────────────────────────────────
async def market_close_watchdog():
    """
    Polls IST time every 30s. At or after 15:35 sends SIGTERM to self.
    This is a safety net — run.sh scheduler also kills the process at 15:35.
    Skipped entirely when TARS_FORCE=1 (set by run.sh --force).
    """
    if os.environ.get("TARS_FORCE") == "1":
        logger.info("⚙ TARS_FORCE=1 — market-close watchdog disabled, running indefinitely")
        return
    try:
        from zoneinfo import ZoneInfo
    except ImportError:
        from backports.zoneinfo import ZoneInfo
    IST = ZoneInfo("Asia/Kolkata")

    while True:
        await asyncio.sleep(30)
        now_ist = datetime.now(IST).time().replace(second=0, microsecond=0)
        if now_ist >= MARKET_CLOSE:
            logger.info("⏰ 15:35 IST reached — shutting down angelonewebsocket")
            os.kill(os.getpid(), signal.SIGTERM)
            return

# ── Relay WebSocket server ────────────────────────────────────────────────────
async def relay_server(websocket):
    clients.add(websocket)
    logger.info(f"🔗 Client connected ({len(clients)} total)")
    try:
        async def send_loop():
            last_sent = {}
            while True:
                await asyncio.sleep(0.5)
                if live_ltp_data and live_ltp_data != last_sent:
                    await websocket.send(json.dumps(live_ltp_data))
                    last_sent = dict(live_ltp_data)

        async def recv_drain():
            async for _ in websocket:
                pass

        await asyncio.gather(send_loop(), recv_drain())
    except Exception:
        logger.info("❌ Client disconnected")
    finally:
        clients.discard(websocket)

# ── Entry point ───────────────────────────────────────────────────────────────
async def main():
    threading.Thread(target=update_live_data, daemon=True).start()
    threading.Thread(target=start_websocket,  daemon=True).start()

    async with websockets.serve(relay_server, "0.0.0.0", 9000):
        logger.info("🚀 LTP Relay WebSocket running at ws://localhost:9000")
        await asyncio.gather(
            vix_refresh_loop(),
            market_close_watchdog(),
            asyncio.Future(),
        )

if __name__ == "__main__":
    asyncio.run(main())

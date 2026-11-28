import json
import sqlite3
import hashlib
import hmac
import secrets
from fastapi import FastAPI, Request, HTTPException, WebSocket, WebSocketDisconnect, Response
from fastapi.responses import HTMLResponse, JSONResponse, FileResponse, RedirectResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
from datetime import datetime, timedelta, timezone
import os
import re
import asyncio
import threading
import subprocess
from typing import Optional

#Drawing_API
from drawings_api import router as drawings_router

DB_PATH      = 'TARSDatabase.db'
CFG_PATH     = 'config.json'
SESSION_FILE = 'sessions.json'          # active session tokens
COOKIE_NAME  = 'tars_session'
SESSION_TTL  = 12 * 3600               # 12 hours in seconds

IST = timezone(timedelta(hours=5, minutes=30))   # module-level — shared by all helpers

# ── Auth helpers ──────────────────────────────────────────────────────────────
def _load_sessions() -> dict:
    try:
        with open(SESSION_FILE) as f:
            return json.load(f)
    except Exception:
        return {}

def _save_sessions(sessions: dict):
    with open(SESSION_FILE, 'w') as f:
        json.dump(sessions, f)

def _hash_password(pw: str) -> str:
    return hashlib.sha256(pw.encode()).hexdigest()

def _is_valid_session(token: str) -> bool:
    sessions = _load_sessions()
    entry    = sessions.get(token)
    if not entry:
        return False
    if datetime.now(timezone.utc).timestamp() > entry['expires']:
        # expired — clean up
        sessions.pop(token, None)
        _save_sessions(sessions)
        return False
    return True

def _create_session() -> str:
    token    = secrets.token_hex(32)
    sessions = _load_sessions()
    sessions[token] = {
        'expires': datetime.now(timezone.utc).timestamp() + SESSION_TTL
    }
    _save_sessions(sessions)
    return token

def _check_auth(request: Request) -> bool:
    token = request.cookies.get(COOKIE_NAME)
    return bool(token and _is_valid_session(token))

def _require_auth(request: Request):
    """Raise 401 if not authenticated. Use in API routes."""
    if not _check_auth(request):
        raise HTTPException(status_code=401, detail='Unauthorized')


# ── Trading guard ─────────────────────────────────────────────────────────────

def _check_trading_allowed():
    """
    Raise HTTP 403 if a cooloff or trade-lock is currently active.

    Rules (mirrors frontend logic exactly):
      - Cooloff:    config.json has 'cooloff_end' that hasn't expired yet.
      - Trade lock: today's closed-position count >= config.trade_lock_limit
                    (default 5, matches TRADE_LOCK_LIMIT in index.html).

    Called only from order-entry endpoints (place_order).
    Squareoff / modify / cancel are intentionally NOT gated —
    exits and adjustments must always be possible.
    """
    try:
        with open(CFG_PATH) as f:
            cfg = json.load(f)
    except Exception:
        return  # can't read config → don't block (fail open for safety)

    IST = timezone(timedelta(hours=5, minutes=30))
    now = datetime.now(IST)

    # ── 1. Cooloff check ──────────────────────────────────────────────────────
    cooloff_end_str = cfg.get("cooloff_end")
    if cooloff_end_str:
        try:
            cooloff_end = datetime.fromisoformat(cooloff_end_str)
            if cooloff_end.tzinfo is None:
                cooloff_end = cooloff_end.replace(tzinfo=IST)
            if now < cooloff_end:
                remaining_s  = int((cooloff_end - now).total_seconds())
                remaining_m  = remaining_s // 60
                remaining_s2 = remaining_s % 60
                raise HTTPException(
                    status_code=403,
                    detail=f"COOLOFF_ACTIVE: {remaining_m}:{remaining_s2:02d} remaining"
                )
        except HTTPException:
            raise
        except Exception:
            pass  # malformed date → ignore

    # ── 2. Trade-lock check ───────────────────────────────────────────────────
    trade_lock_limit = int(cfg.get("trade_lock_limit", 10))  # default matches frontend
    today = now.strftime("%Y-%m-%d")

    try:
        conn = sqlite3.connect(DB_PATH, timeout=3)
        conn.execute("PRAGMA journal_mode=WAL")
        cur  = conn.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM positions WHERE status='closed' AND timestamp LIKE ?",
            (f"{today}%",)
        )
        closed_count = cur.fetchone()[0]
        conn.close()
    except Exception:
        return  # DB error → don't block (fail open)

    if closed_count >= trade_lock_limit:
        raise HTTPException(
            status_code=403,
            detail=f"TRADE_LOCK: daily limit of {trade_lock_limit} trades reached ({closed_count} closed today)"
        )

    # ── 3. Portfolio max-loss check ───────────────────────────────────────────
    # Sum the max-loss of all open positions (|avg_price - sl| × qty).
    # If the total already meets or exceeds config.portfolio_max_loss, block.
    portfolio_max_loss = float(cfg.get("portfolio_max_loss", 10000))
    try:
        conn2 = sqlite3.connect(DB_PATH, timeout=3)
        conn2.execute("PRAGMA journal_mode=WAL")
        cur2  = conn2.cursor()
        cur2.execute("""
            SELECT avg_price, sl, qty
            FROM   positions
            WHERE  status = 'open'
              AND  sl IS NOT NULL AND sl >= 0
              AND  timestamp LIKE ?
        """, (f"{today}%",))
        open_risk = sum(
            abs(float(avg_price) - float(sl)) * int(qty)
            for avg_price, sl, qty in cur2.fetchall()
        )
        conn2.close()
    except Exception:
        open_risk = 0  # DB error → fail open

    if open_risk >= portfolio_max_loss:
        raise HTTPException(
            status_code=403,
            detail=(
                f"PORTFOLIO_MAX_LOSS: open position risk ₹{open_risk:,.0f} "
                f"already meets the ₹{portfolio_max_loss:,.0f} limit"
            )
        )


app = FastAPI()
templates = Jinja2Templates(directory=".")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
#----------Drawing_API------------

app.include_router(drawings_router)

# ── Live tick cache — background WS listener keeps this current ───────────────
latest_tick: dict = {}
_tick_count       = [0]   # mutable int for tick counter — avoids getattr overhead

# ── In-memory candle store ────────────────────────────────────────────────────
# Structure: { "NIFTY24700CE": { 1: [...completed candles], "live": {candle} } }
# Timeframes supported: 1, 3, 5, 15, 30, 60 (minutes)
_candle_store: dict = {}
_MARKET_OPEN_MIN = 9 * 60 + 15   # 09:15 IST in minutes-since-midnight
_candle_store_date: str = ""      # IST date the store was last cleared/loaded for

def _update_candles(symbol: str, ltp: float) -> None:
    """Called on every tick. Uses UTC timestamps and IST session bucket boundaries."""
    global _candle_store, _candle_store_date
    from datetime import datetime, timezone, timedelta
    utc_now = datetime.now(timezone.utc)
    ist = utc_now.astimezone(timezone(timedelta(hours=5, minutes=30)))
    mins = ist.hour * 60 + ist.minute
    if mins < _MARKET_OPEN_MIN:
        return  # pre-market

    # ── Day-rollover guard ────────────────────────────────────────────────────
    # If the IST date has changed since the store was last built, wipe it clean
    # so yesterday's candles never bleed into today's chart view.
    today_str = ist.strftime("%Y-%m-%d")
    if _candle_store_date and _candle_store_date != today_str:
        print(f"[candle_store] date rolled over {_candle_store_date} → {today_str}, clearing store")
        _candle_store.clear()
    _candle_store_date = today_str
    # ─────────────────────────────────────────────────────────────────────────

    if symbol not in _candle_store:
        _candle_store[symbol] = {}

    # Create bucket boundaries based on IST market clock, but store UTC timestamps.
    for tf in (1, 3, 5, 15, 30, 60):
        bucket_idx = (mins - _MARKET_OPEN_MIN) // tf
        bucket_min = _MARKET_OPEN_MIN + bucket_idx * tf
        bh, bm = divmod(bucket_min, 60)
        bucket_ist = ist.replace(hour=bh, minute=bm, second=0, microsecond=0)
        bucket_ts = int(bucket_ist.astimezone(timezone.utc).timestamp())

        store = _candle_store[symbol]
        if tf not in store:
            store[tf] = []

        live = store.get(f"live_{tf}")

        if live is None or live["t"] != bucket_ts:
            if live is not None:
                lst = store[tf]
                if lst and lst[-1]["t"] == live["t"]:
                    lst[-1] = dict(live)
                else:
                    lst.append(dict(live))
                if len(lst) > 500:
                    store[tf] = lst[-500:]
                _persist_candle(symbol, tf, live)
            store[f"live_{tf}"] = {"t": bucket_ts, "o": ltp, "h": ltp, "l": ltp, "c": ltp}
        else:
            live["h"] = max(live["h"], ltp)
            live["l"] = min(live["l"], ltp)
            live["c"] = ltp

# ── Candle persistence ────────────────────────────────────────────────────────

def _init_candle_db():
    """Create candles table if it doesn't exist."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS candles (
            symbol  TEXT    NOT NULL,
            tf      INTEGER NOT NULL,
            ts      INTEGER NOT NULL,
            open    REAL    NOT NULL,
            high    REAL    NOT NULL,
            low     REAL    NOT NULL,
            close   REAL    NOT NULL,
            date    TEXT    NOT NULL,
            PRIMARY KEY (symbol, tf, ts)
        )
    """)
    conn.commit()
    conn.close()

def _persist_candle(symbol: str, tf: int, candle: dict):
    """Write a completed candle to SQLite. Called only on bucket close — low frequency."""
    try:
        from datetime import datetime, timezone, timedelta
        ist = datetime.fromtimestamp(candle["t"], tz=timezone.utc).astimezone(timezone(timedelta(hours=5, minutes=30)))
        date_str = ist.strftime("%Y-%m-%d")
        conn = sqlite3.connect(DB_PATH)
        conn.execute("""
            INSERT OR REPLACE INTO candles (symbol, tf, ts, open, high, low, close, date)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (symbol, tf, candle["t"], candle["o"], candle["h"], candle["l"], candle["c"], date_str))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"[candle_persist] error: {e}")

def _load_candles_from_db(date_str: str = None):
    """Warm _candle_store from DB for a given date (default: today IST)."""
    global _candle_store_date
    try:
        from datetime import datetime, timezone, timedelta
        if not date_str:
            ist = datetime.now(timezone(timedelta(hours=5, minutes=30)))
            date_str = ist.strftime("%Y-%m-%d")
        conn   = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute("""
            SELECT symbol, tf, ts, open, high, low, close
            FROM   candles
            WHERE  date = ?
            ORDER  BY ts ASC
        """, (date_str,))
        rows = cursor.fetchall()
        conn.close()
        for symbol, tf, ts, o, h, l, c in rows:
            if symbol not in _candle_store:
                _candle_store[symbol] = {}
            if tf not in _candle_store[symbol]:
                _candle_store[symbol][tf] = []
            lst = _candle_store[symbol][tf]
            candle = {"t": ts, "o": o, "h": h, "l": l, "c": c}
            # deduplicate
            if lst and lst[-1]["t"] == ts:
                lst[-1] = candle
            else:
                lst.append(candle)
        _candle_store_date = date_str   # anchor the rollover guard to this date
        print(f"[candle_db] loaded {len(rows)} candles for {date_str}")
    except Exception as e:
        print(f"[candle_db] load error: {e}")

# ── WS broadcast to frontend clients ─────────────────────────────────────────
_ws_clients: set    = set()
_ws_live:    bool   = False   # True once the relay WS has delivered its first tick today
_ws_connect_date    = None    # IST date of the last successful WS connect-flush

async def _tick_listener():
    """Subscribe to relay WS, update tick/candle store, broadcast to UI clients."""
    global _ws_live, _ws_connect_date
    import websockets as _ws
    while True:
        try:
            async with _ws.connect("ws://localhost:9000/ws",
                                   ping_interval=20, ping_timeout=20) as ws:
                _ws_live = False
                _first_tick = True          # reset on every (re-)connect
                async for msg in ws:
                    try:
                        data = json.loads(msg)

                        # ── First tick after (re-)connect: flush stale cache ──────────────
                        # On the very first message from the relay we know exactly which
                        # symbols are being streamed today.  Everything currently sitting in
                        # latest_tick that isn't an index / VIX / actively ticked symbol is
                        # stale (possibly from a previous expiry) and must go.
                        if _first_tick:
                            _first_tick  = False
                            _ws_live     = True
                            today_ist    = datetime.now(IST).date()
                            _ws_connect_date = today_ist
                            # Build the clean set: keep indexes + VIX, then overlay live data
                            _KEEP = _INDEX_KEYS | {"VIX"}
                            clean = {k: v for k, v in latest_tick.items() if k in _KEEP}
                            clean.update(data)
                            latest_tick.clear()
                            latest_tick.update(clean)
                            # Persist the cleaned cache immediately so /api/last-tick is
                            # also clean for any clients that poll during this session.
                            asyncio.create_task(
                                _save_last_tick_snapshot(dict(latest_tick))
                            )
                            print(
                                f"[ws-connect] Flushed stale cache on WS connect "
                                f"({len(latest_tick)} live symbols after flush)"
                            )
                        else:
                            latest_tick.update(data)

                        # Every 2000 ticks prune expired symbols from live dict
                        _tick_count[0] += 1
                        if _tick_count[0] % 2000 == 0:
                            pruned = _prune_expired_symbols(dict(latest_tick))
                            latest_tick.clear()
                            latest_tick.update(pruned)
                        for sym, val in data.items():
                            try:
                                _update_candles(sym, float(val))
                            except (TypeError, ValueError):
                                pass
                        # Broadcast raw message to all connected UI clients
                        if _ws_clients:
                            dead = set()
                            for client in list(_ws_clients):
                                try:
                                    await client.send_text(msg)
                                except Exception:
                                    dead.add(client)
                            _ws_clients -= dead
                    except Exception:
                        pass
        except Exception:
            _ws_live = False
            await asyncio.sleep(2)


@app.websocket("/ws")
async def ws_proxy(websocket: WebSocket):
    """Proxy WS endpoint — forwards ticks from angelonewebsocket to browser clients."""
    # Auth check via cookie before accepting
    token = websocket.cookies.get(COOKIE_NAME)
    if not token or not _is_valid_session(token):
        await websocket.close(code=4401)
        return
    await websocket.accept()
    _ws_clients.add(websocket)
    # Send current tick immediately on connect so the client doesn't wait
    # for the next live tick — critical after market hours when ticks are
    # infrequent or angelonewebsocket is not running.
    if latest_tick:
        try:
            await websocket.send_text(json.dumps(dict(latest_tick)))
        except Exception:
            pass
    try:
        while True:
            await asyncio.wait_for(websocket.receive_text(), timeout=30)
    except Exception:
        pass
    finally:
        _ws_clients.discard(websocket)

@app.on_event("startup")
async def _start_tick_listener():
    _init_candle_db()
    _load_candles_from_db()
    # Seed latest_tick from last session's snapshot so pages get data
    # immediately on load — even before angelonewebsocket connects.
    # This is what feeds /api/last-tick fallback AND the WS broadcast on connect.
    if os.path.exists(LAST_TICK_PATH):
        try:
            with open(LAST_TICK_PATH) as f:
                saved = json.load(f)
            saved.pop("_saved_at", None)
            saved = _prune_expired_symbols(saved)
            latest_tick.update(saved)
            print(f"[startup] Seeded latest_tick from {LAST_TICK_PATH} ({len(latest_tick)} live symbols)")
        except Exception as e:
            print(f"[startup] Could not seed latest_tick: {e}")
    asyncio.create_task(_tick_listener())
    asyncio.create_task(_auto_squareoff_task())


LAST_TICK_PATH = "last_tick_cache.json"

_INDEX_KEYS = {"NIFTY", "BANKNIFTY", "SENSEX"}

_EXP_RE = re.compile(r"(\d{2})([A-Z]{3})(\d{2})(?:CE|PE)")   # compiled once
_MONTHS = {"JAN":1,"FEB":2,"MAR":3,"APR":4,"MAY":5,"JUN":6,
           "JUL":7,"AUG":8,"SEP":9,"OCT":10,"NOV":11,"DEC":12}

def _prune_expired_symbols(tick: dict) -> dict:
    """Remove option symbols whose expiry date is strictly in the past. O(n) single pass.
    Uses module-level IST so it is safe to call from any context.
    """
    today  = datetime.now(IST).date()
    pruned = {}
    for k, v in tick.items():
        if k in _INDEX_KEYS or k in ("_saved_at", "VIX"):
            pruned[k] = v
            continue
        m = _EXP_RE.search(k)
        if not m:
            pruned[k] = v
            continue
        mon = _MONTHS.get(m.group(2), 0)
        if mon == 0:
            pruned[k] = v
            continue
        try:
            if datetime(2000 + int(m.group(3)), mon, int(m.group(1))).date() >= today:
                pruned[k] = v
        except ValueError:
            pruned[k] = v
    return pruned

async def _save_last_tick_snapshot(snapshot: dict):
    """Write the tick snapshot to disk. Called 5 s after capture to stay clear of candle flush."""
    await asyncio.sleep(5)
    try:
        IST = timezone(timedelta(hours=5, minutes=30))
        snapshot["_saved_at"] = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
        tmp = LAST_TICK_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(snapshot, f, indent=2)
        os.replace(tmp, LAST_TICK_PATH)
        print(f"[last-tick] Snapshot saved → {LAST_TICK_PATH}  ({len(snapshot)-1} symbols)")
    except Exception as e:
        print(f"[last-tick] Save error: {e}")


async def _auto_squareoff_task():
    """Fires at 15:25 IST every day — squares off all open positions before market close.
    Also captures a last-tick snapshot at 15:30 IST (written async, non-blocking).
    Also runs a market-open prune at 09:15 IST as a safety net for long-running servers
    (handles the case where the server ran overnight and _tick_listener hasn't reconnected yet).
    """
    SQ_HOUR,   SQ_MIN   = 15, 25
    SNAP_HOUR, SNAP_MIN = 15, 30
    OPEN_HOUR, OPEN_MIN =  9, 15
    fired_today      = None
    tick_saved_today = None
    pruned_today     = None          # guards the market-open prune
    while True:
        await asyncio.sleep(20)   # check every 20 seconds
        ist   = datetime.now(IST)
        today = ist.date()

        # ── Market-open prune at 09:15 (safety net only — WS flush is primary) ─
        # If the WS hasn't reconnected yet by open time we still want stale expiry
        # symbols gone from latest_tick so /api/last-tick is clean.
        if pruned_today != today and not _ws_live:
            if ist.hour > OPEN_HOUR or (ist.hour == OPEN_HOUR and ist.minute >= OPEN_MIN):
                pruned_today = today
                pruned = _prune_expired_symbols(dict(latest_tick))
                latest_tick.clear()
                latest_tick.update(pruned)
                print(f"[market-open] Safety prune done — {len(latest_tick)} symbols remain")

        # ── Last-tick snapshot at 15:30 (independent of squareoff flag) ──────
        if tick_saved_today != today:
            if ist.hour > SNAP_HOUR or (ist.hour == SNAP_HOUR and ist.minute >= SNAP_MIN):
                tick_saved_today = today
                snapshot = _prune_expired_symbols(dict(latest_tick))
                asyncio.create_task(_save_last_tick_snapshot(snapshot))

        if fired_today == today:
            continue
        if ist.hour > SQ_HOUR or (ist.hour == SQ_HOUR and ist.minute >= SQ_MIN):
            fired_today = today
            try:
                # Call our own squareoff_all endpoint internally
                open_positions = []
                conn = sqlite3.connect(DB_PATH, timeout=5)
                conn.execute("PRAGMA journal_mode=WAL")
                cur = conn.cursor()
                cur.execute("SELECT id FROM positions WHERE status='open'")
                open_positions = [r[0] for r in cur.fetchall()]
                # ── Cancel all pending/open LMT orders ───────────────
                cur.execute("""
                    UPDATE orders
                    SET    status='cancelled', remark='Auto-cancelled at market close'
                    WHERE  status IN ('pending','open')
                    AND    mode='LMT'
                    AND    timestamp LIKE ?
                """, (f"{today}%",))
                cancelled_lmt = cur.rowcount
                conn.commit()
                if cancelled_lmt:
                    # Restore capital for cancelled LMT orders (capital was deducted by EE)
                    cur.execute("""
                        SELECT price, qty, symbol FROM orders
                        WHERE  status='cancelled'
                        AND    mode='LMT'
                        AND    remark='Auto-cancelled at market close'
                        AND    timestamp LIKE ?
                    """, (f"{today}%",))
                    cancelled_rows = cur.fetchall()
                    try:
                        cfg2 = json.load(open(CFG_PATH))
                    except Exception:
                        cfg2 = {}
                    for price, qty, symbol in cancelled_rows:
                        lot = cfg2.get("sensex_lot_size", 20) if symbol.upper().startswith("SENSEX") \
                              else cfg2.get("nifty_lot_size", 75)
                        cfg2["CAPITAL"] = float(cfg2.get("CAPITAL", 0)) + float(price) * int(qty) * int(lot)
                    with open(CFG_PATH, "w") as _f:
                        json.dump(cfg2, _f, indent=2)
                    print(f"[auto-sq] Cancelled {cancelled_lmt} pending LMT order(s) — capital restored.")
                conn.close()

                if not open_positions:
                    print(f"[auto-sq {ist.strftime('%H:%M')} IST] No open positions.")
                    continue
                print(f"[auto-sq {ist.strftime('%H:%M')} IST] Squaring off {len(open_positions)} position(s)…")
                for pid in open_positions:
                    _do_squareoff(pid)
                print(f"[auto-sq] Done — all positions closed.")
            except Exception as e:
                print(f"[auto-sq] ERROR: {e}")


def get_current_ist_time():
    ist_offset   = timedelta(hours=5, minutes=30)
    ist_timezone = timezone(ist_offset)
    ist_now      = datetime.now(ist_timezone)
    return ist_now.strftime('%Y-%m-%d %H:%M:%S IST')

def today_prefix():
    """Return today's date as YYYY-MM-DD in IST."""
    ist_offset = timedelta(hours=5, minutes=30)
    return datetime.now(timezone(ist_offset)).strftime('%Y-%m-%d')

def get_lot_size(symbol: str = "") -> int:
    """Return lot size for the given symbol (SENSEX → sensex_lot_size, else nifty_lot_size)."""
    try:
        with open(CFG_PATH, 'r') as f:
            cfg = json.load(f)
        if symbol.upper().startswith("SENSEX"):
            return int(cfg.get('sensex_lot_size', 20))
        return int(cfg.get('nifty_lot_size', 75))
    except Exception:
        return 1

def cfg_lot_size(cfg: dict, symbol: str = "") -> int:
    """Derive lot size from an already-loaded config dict."""
    if symbol.upper().startswith("SENSEX"):
        return int(cfg.get('sensex_lot_size', 20))
    return int(cfg.get('nifty_lot_size', 75))


# === Pydantic Models ===

class Order(BaseModel):
    symbol:              str
    ordertype:           str             # BUY / SELL
    mode:                str             # MKT / LMT
    qty:                 int
    price:               float
    stoploss:            Optional[float] = None
    takeprofit:          Optional[float] = None
    spot_entry_trigger:  Optional[float] = None  # Nifty/Sensex spot level to enter on

class SquareOffData(BaseModel):
    id: int  # backend reads live LTP itself — no price from frontend

class ModifyPosition(BaseModel):
    id: int
    tp: Optional[float] = None
    sl: Optional[float] = None   # allowed for BE shift (move SL to entry)


# ==== Database Helpers ====

def insert_order(order: Order):
    conn   = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS orders (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        symbol      TEXT    NOT NULL,
        side        TEXT    NOT NULL,
        mode        TEXT    NOT NULL,
        qty         INTEGER NOT NULL,
        price       FLOAT   NOT NULL,
        stoploss    FLOAT,
        takeprofit  FLOAT,
        status      TEXT,
        timestamp   TEXT,
        remark      TEXT        -- populated by ExecutionEngine
    );
    """)

    status = "completed" if order.mode == "MKT" else "pending"
    nifty_spot = latest_tick.get("NIFTY", None)

    # Ensure spot_entry column exists in orders (migration guard)
    cursor.execute("PRAGMA table_info(orders)")
    existing_cols = {r[1] for r in cursor.fetchall()}
    if "spot_entry" not in existing_cols:
        cursor.execute("ALTER TABLE orders ADD COLUMN spot_entry REAL")

    # trigger_dir: direction price must move to fill this LMT order.
    # For spot-triggered entries, this compares Nifty/Sensex spot vs spot_entry_trigger.
    # For standard LMT, compares option LTP vs limit price.
    #   'above' → fire when price >= trigger level
    #   'below' → fire when price <= trigger level
    if "trigger_dir" not in existing_cols:
        cursor.execute("ALTER TABLE orders ADD COLUMN trigger_dir TEXT")
    if "spot_entry_trigger" not in existing_cols:
        cursor.execute("ALTER TABLE orders ADD COLUMN spot_entry_trigger REAL")

    # Determine trigger_dir from spot if spot_entry_trigger is set, else from option LTP
    spot_trigger = order.spot_entry_trigger if hasattr(order, 'spot_entry_trigger') else None
    if spot_trigger:
        current_spot = nifty_spot or 0
        trigger_dir = "above" if spot_trigger > current_spot else "below"
    else:
        current_ltp = latest_tick.get(order.symbol) or latest_tick.get(order.symbol.replace("NIFTY",""), 0) or 0
        trigger_dir = "above" if order.price > current_ltp else "below"

    cursor.execute("""
        INSERT INTO orders
        (symbol, side, mode, qty, price, stoploss, takeprofit, status, timestamp, spot_entry, trigger_dir, spot_entry_trigger)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        order.symbol, order.ordertype, order.mode,
        order.qty, order.price, order.stoploss, order.takeprofit,
        status, get_current_ist_time(), nifty_spot, trigger_dir, spot_trigger
    ))

    conn.commit()
    conn.close()


# === Page Routes ===

@app.get("/sw.js")
async def service_worker():
    return FileResponse(
        "sw.js",
        media_type="application/javascript",
        headers={"Service-Worker-Allowed": "/", "Cache-Control": "no-cache"},
    )

@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    if _check_auth(request):
        return RedirectResponse("/", status_code=302)
    with open("login.html") as f:
        return HTMLResponse(f.read())


class LoginData(BaseModel):
    password: str

@app.post("/login")
async def do_login(data: LoginData, response: Response, request: Request):
    cfg = json.load(open(CFG_PATH))
    stored_hash = cfg.get("password_hash", "")
    if not stored_hash:
        raise HTTPException(status_code=500, detail="No password set in config.json")
    if not hmac.compare_digest(_hash_password(data.password), stored_hash):
        raise HTTPException(status_code=401, detail="Wrong password")
    token = _create_session()
    response = JSONResponse({"status": "ok"})
    response.set_cookie(
        key      = COOKIE_NAME,
        value    = token,
        httponly = True,
        samesite = "lax",
        max_age  = SESSION_TTL,
    )
    return response


@app.post("/logout")
async def do_logout(request: Request, response: Response):
    token    = request.cookies.get(COOKIE_NAME)
    sessions = _load_sessions()
    sessions.pop(token, None)
    _save_sessions(sessions)
    resp = JSONResponse({"status": "ok"})
    resp.delete_cookie(COOKIE_NAME)
    return resp


@app.get("/", response_class=HTMLResponse)
async def root(request: Request):
    if not _check_auth(request):
        return RedirectResponse("/login", status_code=302)
    return FileResponse("index.html")

@app.get("/monitor", response_class=HTMLResponse)
async def monitor_page(request: Request):
    if not _check_auth(request):
        return RedirectResponse("/login", status_code=302)
    with open("monitor.html") as f:
        return HTMLResponse(f.read())


@app.get("/monitor_data")
async def monitor_data(request: Request):
    _require_auth(request)
    """Snapshot of all system state for the monitor page."""
    import os, time, psutil
    pid_dir = ".pids"
    services = {}
    for svc in ["main", "angelonewebsocket", "ExecutionEngine", "OrderWatcher", "scheduler"]:
        pid_file = os.path.join(pid_dir, f"{svc}.pid")
        pid = None
        alive = False
        mem_mb = None
        cpu = None
        if os.path.exists(pid_file):
            try:
                pid = int(open(pid_file).read().strip())
                p = psutil.Process(pid)
                alive = p.is_running() and p.status() != psutil.STATUS_ZOMBIE
                mem_mb = round(p.memory_info().rss / 1024 / 1024, 1)
                cpu = p.cpu_percent(interval=0.1)
            except Exception:
                alive = False
        services[svc] = {"pid": pid, "alive": alive, "mem_mb": mem_mb, "cpu": cpu}

    # VIX
    vix_data = {}
    try:
        with open("vixdata.json") as f:
            vix_data = json.load(f)
    except Exception:
        pass

    # Tick health
    tick_count = len(latest_tick)
    candle_count = len(_candle_store)
    sample = dict(list(latest_tick.items())[:6])

    # Log tail (last 8 lines each)
    def tail_log(name, n=8):
        path = f"logs/{name}.log"
        if not os.path.exists(path):
            return []
        try:
            with open(path) as f:
                lines = f.readlines()
            return [l.rstrip() for l in lines[-n:]]
        except Exception:
            return []

    from datetime import datetime, timezone, timedelta
    IST = timezone(timedelta(hours=5, minutes=30))
    now_ist = datetime.now(IST).strftime("%H:%M:%S IST  %d %b %Y")

    return JSONResponse({
        "time":         now_ist,
        "services":     services,
        "vix":          vix_data,
        "tick_count":   tick_count,
        "candle_count": candle_count,
        "tick_sample":  sample,
        "logs": {
            "main":               tail_log("main"),
            "angelonewebsocket":  tail_log("angelonewebsocket"),
            "ExecutionEngine":    tail_log("ExecutionEngine"),
            "OrderWatcher":       tail_log("OrderWatcher"),
            "scheduler":          tail_log("scheduler"),
        }
    })


@app.post("/restart")
async def restart_service(request: Request):
    _require_auth(request)
    """Trigger systemctl restart tars — emergency restart switch."""
    try:
        result = subprocess.run(
            ["sudo", "systemctl", "restart", "tars"],
            capture_output=True, text=True, timeout=15
        )
        if result.returncode == 0:
            return JSONResponse({"status": "restarting"})
        else:
            raise HTTPException(status_code=500,
                detail=f"systemctl failed: {result.stderr.strip() or 'unknown error'}")
    except subprocess.TimeoutExpired:
        raise HTTPException(status_code=500, detail="systemctl timed out")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ── Cooloff endpoints ─────────────────────────────────────────────────────────

@app.post("/cooloff/start")
async def cooloff_start(request: Request):
    _require_auth(request)
    from datetime import datetime, timezone, timedelta
    try:
        IST = timezone(timedelta(hours=5, minutes=30))
        now = datetime.now(IST)
        with open(CFG_PATH, "r") as f:
            cfg = json.load(f)
        # If a cooloff is already active and not yet expired, keep it — don't reset
        existing = cfg.get("cooloff_end")
        if existing:
            try:
                existing_dt = datetime.fromisoformat(existing)
                if existing_dt.tzinfo is None:
                    existing_dt = existing_dt.replace(tzinfo=IST)
                if existing_dt > now:
                    return JSONResponse({"status": "already_active", "cooloff_end": existing})
            except Exception:
                pass
        cooloff_end = (now + timedelta(minutes=15)).isoformat()
        cfg["cooloff_end"] = cooloff_end
        tmp = CFG_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(cfg, f, indent=2)
        os.replace(tmp, CFG_PATH)
        return JSONResponse({"status": "started", "cooloff_end": cooloff_end})
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/cooloff")
async def cooloff_clear(request: Request):
    _require_auth(request)
    try:
        with open(CFG_PATH, "r") as f:
            cfg = json.load(f)
        cfg.pop("cooloff_end", None)
        tmp = CFG_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(cfg, f, indent=2)
        os.replace(tmp, CFG_PATH)
        return JSONResponse({"status": "cleared"})
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/order", response_class=HTMLResponse)
async def order_page(request: Request):
    if not _check_auth(request):
        return RedirectResponse("/login", status_code=302)
    return templates.TemplateResponse("order.html", {"request": request})

@app.get("/chart", response_class=HTMLResponse)
async def chart_page(request: Request):
    if not _check_auth(request):
        return RedirectResponse("/login", status_code=302)
    return templates.TemplateResponse("chart.html", {"request": request})

@app.get("/history", response_class=HTMLResponse)
async def history_page(request: Request):
    if not _check_auth(request):
        return RedirectResponse("/login", status_code=302)
    return FileResponse("order_history.html")

@app.get("/reports", response_class=HTMLResponse)
async def reports_page(request: Request):
    if not _check_auth(request):
        return RedirectResponse("/login", status_code=302)
    return FileResponse("report.html")

@app.get("/trades_chart", response_class=HTMLResponse)
async def trades_chart_page(request: Request):
    if not _check_auth(request):
        return RedirectResponse("/login", status_code=302)
    return FileResponse("trades_chart.html")


# === API Routes ===

@app.post("/place_order")
async def place_order(request: Request, order: Order):
    _require_auth(request)
    _check_trading_allowed()   # ← blocks if cooloff or trade-lock is active
    insert_order(order)
    return {
        "status": "success", "symbol": order.symbol,
        "side": order.ordertype, "mode": order.mode,
        "qty": order.qty, "price": order.price,
        "stoploss": order.stoploss, "takeprofit": order.takeprofit
    }

@app.get("/api/last-tick")
async def get_last_tick(request: Request):
    """
    Serve the last-tick snapshot saved at 15:30 IST.
    No auth required — read-only static price data, called by the Service Worker
    which has no session cookie. Poses no security risk.
    Falls back to the live in-memory tick cache if the file doesn't exist yet.
    Includes _ws_live so the frontend can distinguish a live stream from cached data.
    """
    payload: dict = {}
    if os.path.exists(LAST_TICK_PATH):
        try:
            with open(LAST_TICK_PATH) as f:
                payload = json.load(f)
            payload.pop("_saved_at", None)   # strip metadata before sending to frontend
        except Exception:
            payload = {}
    if not payload and latest_tick:
        payload = dict(latest_tick)
    payload["_ws_live"] = _ws_live   # True once relay WS has delivered its first tick
    return JSONResponse(payload)


class ModifyOrder(BaseModel):
    id:    int
    price: float

@app.post("/modify_order")
async def modify_order(request: Request, data: ModifyOrder):
    _require_auth(request)
    """Update the limit price of a pending LMT order."""
    try:
        conn   = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute(
            "SELECT id, status, mode, price, qty, symbol FROM orders WHERE id = ?",
            (data.id,)
        )
        row = cursor.fetchone()
        if not row:
            conn.close()
            raise HTTPException(status_code=404, detail=f"Order #{data.id} not found")
        oid, status, mode, old_price, qty, symbol = row
        if status != "open" or mode != "LMT":
            conn.close()
            raise HTTPException(status_code=400,
                detail=f"Order #{oid} is not a pending LMT order (status={status}, mode={mode})")

        # Adjust reserved capital: refund old reservation, reserve new price
        try:
            with open(CFG_PATH) as f:
                cfg = json.load(f)
            lot_size       = cfg_lot_size(cfg, symbol)
            old_res        = round(old_price * qty * lot_size, 2)
            new_res        = round(data.price * qty * lot_size, 2)
            cfg["CAPITAL"] = round(float(cfg.get("CAPITAL", 0)) + old_res - new_res, 2)
            tmp = CFG_PATH + ".tmp"
            with open(tmp, "w") as f:
                json.dump(cfg, f, indent=2)
            os.replace(tmp, CFG_PATH)
        except Exception as cfg_err:
            print(f"[modify_order] config adjust error: {cfg_err}")

        cursor.execute("UPDATE orders SET price = ? WHERE id = ?", (data.price, oid))
        conn.commit()
        conn.close()
        return JSONResponse({"status": "updated", "id": oid, "price": data.price})
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/debug/ticks")
async def debug_ticks():
    """Shows what symbols are in the live tick cache and candle store."""
    return JSONResponse({
        "tick_symbols":   sorted(latest_tick.keys()),
        "candle_symbols": sorted(_candle_store.keys()),
        "tick_sample":    dict(list(latest_tick.items())[:5]),
    })


@app.get("/chart_data")
async def chart_data(request: Request, symbol: str, tf: int = 5, date: str = None):
    _require_auth(request)
    """
    Return completed candles + live candle.
    Reads from in-memory store (today) or SQLite (past dates).
    Accepts both bare strike (23750CE) and full symbol (NIFTY23750CE).
    tf = timeframe in minutes: 1, 3, 5, 15, 30, 60
    date = YYYY-MM-DD (optional, defaults to today from in-memory store)
    """
    if tf not in (1, 3, 5, 15, 30, 60):
        tf = 5

    # Normalize: try as-is, then with NIFTY prefix, then without
    def _resolve(sym):
        if sym in _candle_store:
            return sym
        prefixed = "NIFTY" + sym
        if prefixed in _candle_store:
            return prefixed
        bare = sym.replace("NIFTY", "", 1)
        if bare in _candle_store:
            return bare
        return None

    # Past-date request — serve from SQLite, return in original {t,o,h,l,c} shape
    ist_today = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y-%m-%d")
    is_past   = date and date != ist_today

    if is_past:
        try:
            conn   = sqlite3.connect(DB_PATH)
            cursor = conn.cursor()
            for sym_try in [symbol, "NIFTY" + symbol, symbol.replace("NIFTY", "", 1)]:
                cursor.execute("""
                    SELECT ts, open, high, low, close FROM candles
                    WHERE symbol = ? AND tf = ? AND date = ?
                    ORDER BY ts ASC
                """, (sym_try, tf, date))
                rows = cursor.fetchall()
                if rows:
                    break
            conn.close()
            # Return in original shape {t,o,h,l,c} — same as in-memory store
            candles = [{"t": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4]} for r in rows]
            return JSONResponse({"symbol": symbol, "tf": tf, "candles": candles, "live": None})
        except Exception as e:
            return JSONResponse({"symbol": symbol, "tf": tf, "candles": [], "live": None})

    # Today — serve from in-memory store, original shape (unchanged from original code)
    key       = _resolve(symbol)
    sym_store = _candle_store.get(key, {}) if key else {}
    completed = sym_store.get(tf, [])
    live      = sym_store.get(f"live_{tf}")
    return JSONResponse({
        "symbol":   key or symbol,
        "tf":       tf,
        "candles":  completed,
        "live":     live,
    })


@app.get("/vix")
async def get_vix(request: Request):
    _require_auth(request)
    with open("vixdata.json", "r") as file:
        data = json.load(file)
    return {"vix": data.get("VIX")}


# ── PWA static files ──────────────────────────────────────────────────────────
@app.get("/manifest.json")
async def pwa_manifest():
    from fastapi.responses import FileResponse
    return FileResponse("manifest.json", media_type="application/manifest+json")

@app.get("/sw.js")
async def pwa_sw():
    from fastapi.responses import FileResponse
    # Service-Worker-Allowed header lets SW control the full scope
    headers = {"Service-Worker-Allowed": "/",
               "Cache-Control": "no-cache"}
    return FileResponse("sw.js", media_type="application/javascript", headers=headers)

@app.get("/icons/{filename}")
async def pwa_icon(filename: str):
    from fastapi.responses import FileResponse
    import pathlib
    safe = pathlib.Path("icons") / pathlib.Path(filename).name   # prevent traversal
    if not safe.exists():
        from fastapi import HTTPException
        raise HTTPException(404)
    return FileResponse(str(safe), media_type="image/png",
                        headers={"Cache-Control": "public, max-age=604800"})

@app.get("/offline")
async def pwa_offline():
    """Served by SW when app is cached but server unreachable."""
    from fastapi.responses import HTMLResponse
    html = """<!DOCTYPE html>
<html lang='en'><head>
<meta charset='UTF-8'/><meta name='viewport' content='width=device-width,initial-scale=1'/>
<meta name='theme-color' content='#090b0f'/><title>TARS — Offline</title>
<style>*{box-sizing:border-box;margin:0;padding:0}
body{background:#090b0f;color:#c9d1d9;font-family:sans-serif;min-height:100vh;
display:flex;flex-direction:column;align-items:center;justify-content:center;
gap:24px;padding:32px;text-align:center}
.d{font-size:3.5rem;color:#00e5ff}.h{font-size:1.1rem;letter-spacing:.2em;color:#00e5ff}
p{font-size:.85rem;color:#6b7280;max-width:280px;line-height:1.6}
button{margin-top:8px;padding:10px 28px;background:transparent;border:1px solid #1c2230;
border-radius:4px;color:#c9d1d9;font-size:.85rem;cursor:pointer}
</style></head>
<body><div class='d'>◈</div><div class='h'>TARS TERMINAL</div>
<p>Cannot reach the trading server.<br>Check that TARS is running.</p>
<button onclick='location.reload()'>Retry</button></body></html>"""
    return HTMLResponse(html)


@app.get("/config")
async def get_config(request: Request):
    _require_auth(request)
    """
    Serve config.json to the frontend.
    Exposes: CAPITAL, lot_size, sl_gap, daily_loss_limit, todays_loss, last_reset_date, default_capital.
    """
    try:
        with open(CFG_PATH, "r") as f:
            cfg = json.load(f)
        # Strip internal-only keys before sending to frontend
        cfg.pop("locked_capital", None)
        return JSONResponse(content=cfg)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to read config: {str(e)}")


@app.get("/funds")
async def get_funds(request: Request):
    _require_auth(request)
    """
    Capital summary for the dashboard funds strip.
    """
    try:
        with open(CFG_PATH, "r") as f:
            cfg = json.load(f)

        available       = float(cfg.get("CAPITAL", 0))
        default_capital = float(cfg.get("default_capital", 50000))
        todays_loss     = float(cfg.get("todays_loss", 0))

        today = today_prefix()
        conn  = sqlite3.connect(DB_PATH)
        cur   = conn.cursor()

        cur.execute("""
            SELECT symbol, qty, price
            FROM   orders
            WHERE  status = 'open' AND mode = 'LMT' AND timestamp LIKE ?
        """, (f"{today}%",))
        lmt_pending = round(sum(
            qty * price * cfg_lot_size(cfg, sym)
            for sym, qty, price in cur.fetchall()
        ), 2)

        cur.execute("""
            SELECT COALESCE(SUM(avg_price * qty), 0)
            FROM   positions
            WHERE  status = 'open' AND timestamp LIKE ?
        """, (f"{today}%",))
        deployed = round(float(cur.fetchone()[0]), 2)

        cur.execute("""
            SELECT COALESCE(SUM(pnl), 0)
            FROM   positions
            WHERE  status = 'closed' AND timestamp LIKE ?
        """, (f"{today}%",))
        realised_pnl = round(float(cur.fetchone()[0]), 2)
        conn.close()

        return JSONResponse(content={
            "available":       round(available, 2),
            "lmt_pending":     lmt_pending,
            "deployed":        deployed,
            "realised_pnl":    realised_pnl,
            "todays_loss":     round(todays_loss, 2),
            "default_capital": default_capital,
            "nifty_lot_size":  int(cfg.get("nifty_lot_size", 75)),
            "sensex_lot_size": int(cfg.get("sensex_lot_size", 20)),
        })
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch funds: {str(e)}")


@app.get("/positions")
async def get_positions(request: Request):
    _require_auth(request)
    """
    Return today's open positions from the positions table.
    """
    try:
        today      = today_prefix()
        conn       = sqlite3.connect(DB_PATH)
        cursor     = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS positions (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol    TEXT    NOT NULL,
                side      TEXT    NOT NULL,
                qty       INTEGER NOT NULL,
                avg_price REAL    NOT NULL,
                sl        REAL,
                tp        REAL,
                pnl       REAL    DEFAULT 0.0,
                status    TEXT    DEFAULT 'open',
                timestamp TEXT    NOT NULL
            )
        """)

        try:
            cursor.execute("ALTER TABLE positions ADD COLUMN exit_price REAL")
        except sqlite3.OperationalError:
            pass

        cursor.execute("""
            SELECT id, symbol, side, qty, avg_price, sl, tp, pnl, status, timestamp
            FROM   positions
            WHERE  status = 'open'
              AND  timestamp LIKE ?
            ORDER  BY id ASC
        """, (f"{today}%",))
        rows = cursor.fetchall()

        cursor.execute("""
            SELECT COALESCE(SUM(pnl), 0)
            FROM   positions
            WHERE  status = 'closed'
              AND  timestamp LIKE ?
        """, (f"{today}%",))
        realised_pnl = round(float(cursor.fetchone()[0]), 2)

        cursor.execute("""
            SELECT id, symbol, side, qty, avg_price, pnl, timestamp, exit_price
            FROM   positions
            WHERE  status = 'closed'
              AND  timestamp LIKE ?
            ORDER  BY id ASC
        """, (f"{today}%",))
        closed_rows = cursor.fetchall()
        conn.close()

        positions = [
            {
                "id":        row[0],
                "symbol":    row[1],
                "side":      row[2],
                "qty":       row[3],
                "avg_price": row[4],
                "sl":        row[5],
                "tp":        row[6],
                "pnl":       row[7],
                "status":    row[8],
                "timestamp": row[9],
                "lot_size":  get_lot_size(row[1])
            }
            for row in rows
        ]
        closed_positions = [
            {
                "id":        r[0],
                "symbol":    r[1],
                "side":      r[2],
                "qty":       r[3],
                "avg_price": r[4],
                "pnl":       r[5],
                "timestamp": r[6],
                "exit_price": r[7],
            }
            for r in closed_rows
        ]
        return JSONResponse(content={
            "positions":         positions,
            "realised_pnl":      realised_pnl,
            "closed_positions":  closed_positions,
        })

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch positions: {str(e)}")


def _do_squareoff(pos_id: int) -> dict:
    """
    Core squareoff logic — shared by single and squareoff-all.
    Intentionally NOT gated by _check_trading_allowed() — exits must always work.
    """
    tick = dict(latest_tick)

    conn   = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("PRAGMA table_info(positions)")
    cols = {r[1] for r in cursor.fetchall()}
    for col, typ in [("exit_price","REAL"),("exit_time","TEXT"),("exit_reason","TEXT"),("spot_entry","REAL"),("spot_exit","REAL")]:
        if col not in cols:
            cursor.execute(f"ALTER TABLE positions ADD COLUMN {col} {typ}")

    cursor.execute(
        "SELECT symbol, side, qty, avg_price, sl, tp FROM positions WHERE id=? AND status='open'",
        (pos_id,)
    )
    row = cursor.fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail=f"Position {pos_id} not found or already closed")

    symbol, side, qty, avg_price, sl, tp = row

    try:
        with open(CFG_PATH) as f: _cfg_tmp = json.load(f)
        lot_size = cfg_lot_size(_cfg_tmp, symbol)
    except:
        lot_size = 1
    lots = max(1, round(qty / lot_size))

    def _ltp_key(s):
        if s in tick: return s                          # exact match first
        if s.startswith("SENSEX"): return s if s in tick else None  # SENSEX — no prefix mangling
        prefixed = "NIFTY" + s
        bare     = s.replace("NIFTY", "", 1) if s.startswith("NIFTY") else s
        if prefixed in tick: return prefixed
        if bare    in tick: return bare
        return None
    key      = _ltp_key(symbol)
    exit_ltp = round(float(tick[key]), 2) if key else round(float(avg_price), 2)
    pnl      = round((exit_ltp-avg_price)*qty if side=="BUY" else (avg_price-exit_ltp)*qty, 2)
    # Capital returned must restore the blocked entry margin adjusted by pnl,
    # not exit_ltp*qty — that inverts the pnl effect on SELL positions.
    cap_ret  = round(avg_price * qty + pnl, 2)
    exit_time = get_current_ist_time()
    exit_side = "SELL" if side=="BUY" else "BUY"
    nifty_spot_exit = tick.get("NIFTY", None)

    cursor.execute("""
        UPDATE positions SET status='closed', pnl=?, exit_price=?, exit_time=?, exit_reason='manual', spot_exit=?
        WHERE id=?
    """, (pnl, exit_ltp, exit_time, nifty_spot_exit, pos_id))

    cursor.execute("""
        INSERT INTO orders (symbol,side,mode,qty,price,stoploss,takeprofit,status,remark,timestamp)
        VALUES (?,?,'MKT',?,?,?,?,'completed','squareoff',?)
    """, (symbol, exit_side, lots, exit_ltp, sl, tp, exit_time))

    conn.commit()
    conn.close()

    cfg = {}
    try:
        with open(CFG_PATH) as f: cfg = json.load(f)
        cfg["CAPITAL"] = round(float(cfg.get("CAPITAL", 0)) + cap_ret, 2)
        if pnl < 0:
            cfg["todays_loss"] = round(float(cfg.get("todays_loss", 0)) + abs(pnl), 2)
        tmp = CFG_PATH + ".tmp"
        with open(tmp, "w") as f: json.dump(cfg, f, indent=2)
        os.replace(tmp, CFG_PATH)
    except Exception as e:
        print(f"[squareoff] config error: {e}")

    return {"id": pos_id, "pnl": pnl, "exit_ltp": exit_ltp, "capital_now": cfg.get("CAPITAL", 0)}


@app.post("/squareoff")
async def squareoff(request: Request, data: SquareOffData):
    _require_auth(request)
    # NOTE: no _check_trading_allowed() here — exits always permitted
    result = _do_squareoff(data.id)
    sign   = "+" if result["pnl"] >= 0 else ""
    result["message"] = f"Position {data.id} squared off  PNL {sign}₹{result['pnl']:.2f}"
    return result


@app.post("/squareoff_all")
async def squareoff_all(request: Request):
    _require_auth(request)
    # NOTE: no _check_trading_allowed() here — exits always permitted
    today = today_prefix()
    conn  = sqlite3.connect(DB_PATH)
    cur   = conn.cursor()
    cur.execute("SELECT id FROM positions WHERE status='open' AND timestamp LIKE ?", (f"{today}%",))
    ids   = [r[0] for r in cur.fetchall()]
    conn.close()

    results, errors = [], []
    for pid in ids:
        try:
            results.append(_do_squareoff(pid))
        except Exception as e:
            errors.append({"id": pid, "error": str(e)})

    total_pnl = round(sum(r["pnl"] for r in results), 2)
    return {"closed": len(results), "errors": errors,
            "total_pnl": total_pnl, "results": results}


@app.post("/modify_position")
async def modify_position(request: Request, data: ModifyPosition):
    _require_auth(request)
    # NOTE: no _check_trading_allowed() here — modifying SL/TP on open positions always permitted
    try:
        conn   = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute("SELECT id FROM positions WHERE id=? AND status='open'",(data.id,))
        if not cursor.fetchone():
            conn.close()
            raise HTTPException(status_code=404, detail=f"Position {data.id} not found")
        if data.tp is not None and data.sl is not None:
            cursor.execute("UPDATE positions SET tp=?, sl=? WHERE id=?", (data.tp, data.sl, data.id))
        elif data.sl is not None:
            cursor.execute("UPDATE positions SET sl=? WHERE id=?", (data.sl, data.id))
        else:
            cursor.execute("UPDATE positions SET tp=? WHERE id=?", (data.tp, data.id))
        conn.commit(); conn.close()
        return {"message": f"Position {data.id} updated", "tp": data.tp, "sl": data.sl}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/open_orders")
async def get_open_orders(request: Request):
    _require_auth(request)
    try:
        ist_offset  = timedelta(hours=5, minutes=30)
        today       = datetime.now(timezone(ist_offset)).strftime("%Y-%m-%d")
        conn        = sqlite3.connect(DB_PATH)
        cursor      = conn.cursor()
        cursor.execute("""
            SELECT id, symbol, side, qty, price, stoploss, takeprofit, timestamp
            FROM   orders
            WHERE  status = 'open' AND mode = 'LMT'
              AND  timestamp LIKE ?
            ORDER  BY id DESC
        """, (f"{today}%",))
        rows = cursor.fetchall()
        conn.close()
        return JSONResponse(content=[
            {"id": r[0], "symbol": r[1], "side": r[2], "qty": r[3],
             "price": r[4], "sl": r[5], "tp": r[6], "timestamp": r[7]}
            for r in rows
        ])
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


class CancelOrder(BaseModel):
    id: int

@app.post("/cancel_order")
async def cancel_order(request: Request, data: CancelOrder):
    _require_auth(request)
    # NOTE: cancel is allowed even during lock/cooloff — it's removing an order, not adding one
    try:
        conn   = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()

        cursor.execute(
            "SELECT id, symbol, side, qty, price, status, mode FROM orders WHERE id = ?",
            (data.id,)
        )
        row = cursor.fetchone()
        if not row:
            conn.close()
            raise HTTPException(status_code=404, detail=f"Order #{data.id} not found")

        oid, symbol, side, qty, price, status, mode = row
        if status != "open" or mode != "LMT":
            conn.close()
            raise HTTPException(status_code=400,
                detail=f"Order #{oid} is not an open LMT order (status={status}, mode={mode})")

        cursor.execute(
            "UPDATE orders SET status='cancelled', remark='Cancelled by user' WHERE id=?",
            (oid,)
        )
        conn.commit()
        conn.close()

        try:
            with open(CFG_PATH) as f:
                cfg = json.load(f)
            lot_size     = cfg_lot_size(cfg, symbol)
            restore      = round(price * qty * lot_size, 2)
            cfg["CAPITAL"] = round(float(cfg.get("CAPITAL", 0)) + restore, 2)
            tmp = CFG_PATH + ".tmp"
            with open(tmp, "w") as f:
                json.dump(cfg, f, indent=2)
            os.replace(tmp, CFG_PATH)
        except Exception as cfg_err:
            pass

        return JSONResponse(content={
            "status": "cancelled",
            "id": oid,
            "symbol": symbol,
        })

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/order_history")
async def get_order_history(
    request: Request,
    status: Optional[str] = None,
    date:   Optional[str] = None,
    limit:  int           = 200
):
    _require_auth(request)
    try:
        conn     = sqlite3.connect(DB_PATH)
        cursor   = conn.cursor()

        query  = """
            SELECT id, symbol, side, mode, qty, price,
                   stoploss, takeprofit, status, timestamp, remark
            FROM   orders WHERE 1=1
        """
        params = []

        if status:
            query += " AND status = ?"
            params.append(status)

        date_filter = date or today_prefix()
        query += " AND timestamp LIKE ?"
        params.append(f"{date_filter}%")

        query += " ORDER BY id DESC LIMIT ?"
        params.append(limit)

        cursor.execute(query, params)
        rows = cursor.fetchall()
        conn.close()

        orders = [
            {
                "id": row[0], "symbol": row[1], "side": row[2],
                "mode": row[3], "qty": row[4], "price": row[5],
                "stoploss": row[6], "takeprofit": row[7],
                "status": row[8], "timestamp": row[9], "remark": row[10],
                "lot_size": get_lot_size(row[1]),
                "deployed": round(row[4] * get_lot_size(row[1]) * row[5], 2) if row[5] else 0
            }
            for row in rows
        ]

        return JSONResponse(content={
            "orders": orders, "total": len(orders),
            "date": date_filter
        })

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch order history: {str(e)}")


@app.get("/api/reports")
async def get_reports(date: Optional[str] = None):
    try:
        d        = date or today_prefix()
        conn     = sqlite3.connect(DB_PATH)
        cur      = conn.cursor()

        cur.execute("PRAGMA table_info(positions)")
        cols = {r[1] for r in cur.fetchall()}
        for col, typ in [("exit_price","REAL"),("exit_time","TEXT"),("exit_reason","TEXT")]:
            if col not in cols:
                cur.execute(f"ALTER TABLE positions ADD COLUMN {col} {typ}")

        cur.execute("""
            SELECT id, symbol, side, qty, avg_price, exit_price,
                sl, tp, pnl, exit_time, exit_reason, timestamp, spot_entry, spot_exit
            FROM   positions
            WHERE  status = 'closed'
            AND  exit_time LIKE ?
            ORDER  BY exit_time ASC
        """, (f"{d}%",))
        pos_rows = cur.fetchall()

        cur.execute("""
            SELECT id, symbol, side, mode, qty, price,
                   stoploss, takeprofit, status, timestamp, remark
            FROM   orders
            WHERE  timestamp LIKE ?
            ORDER  BY id DESC
        """, (f"{d}%",))
        ord_rows = cur.fetchall()

        conn.close()

        trades = []
        pnls   = []
        cum_pnl = 0.0
        equity_curve = []
        by_symbol = {}
        by_side   = {"BUY": {"count":0,"pnl":0.0,"wins":0}, "SELL": {"count":0,"pnl":0.0,"wins":0}}
        CHARGE_PER_TRADE = 40.0

        for r in pos_rows:
            pos_id, symbol, side, qty, entry, exit_px, sl, tp, pnl, exit_time, exit_reason, ts, spot_entry, spot_exit = r
            pnl = pnl or 0.0
            net = round(pnl - CHARGE_PER_TRADE, 2)
            deployed = round(entry * qty, 2)
            returned = round((exit_px or 0) * qty, 2)
            duration_s = None
            try:
                t0  = datetime.strptime(ts.replace(" IST",""), "%Y-%m-%d %H:%M:%S")
                t1  = datetime.strptime((exit_time or ts).replace(" IST",""), "%Y-%m-%d %H:%M:%S")
                duration_s = int((t1 - t0).total_seconds())
            except Exception:
                pass

            trades.append({
                "id": pos_id, "symbol": symbol, "side": side,
                "qty": qty, "entry": entry, "exit": exit_px,
                "sl": sl, "tp": tp, "pnl": pnl, "net_pnl": net,
                "deployed": deployed, "returned": returned,
                "exit_reason": exit_reason or "MANUAL",
                "exit_time": exit_time, "open_time": ts,
                "duration_s": duration_s,
                "spot_entry": spot_entry, "spot_exit": spot_exit,
            })
            pnls.append(pnl)
            cum_pnl = round(cum_pnl + pnl, 2)
            equity_curve.append({"time": exit_time or ts, "cum_pnl": cum_pnl})

            if symbol not in by_symbol:
                by_symbol[symbol] = {"count":0,"pnl":0.0,"wins":0,"losses":0}
            by_symbol[symbol]["count"] += 1
            by_symbol[symbol]["pnl"]   = round(by_symbol[symbol]["pnl"] + pnl, 2)
            if pnl > 0:  by_symbol[symbol]["wins"]   += 1
            if pnl < 0:  by_symbol[symbol]["losses"] += 1

            s = side if side in by_side else "BUY"
            by_side[s]["count"] += 1
            by_side[s]["pnl"]    = round(by_side[s]["pnl"] + pnl, 2)
            if pnl > 0: by_side[s]["wins"] += 1

        n       = len(pnls)
        winners = [p for p in pnls if p > 0]
        losers  = [p for p in pnls if p < 0]
        gross   = round(sum(pnls), 2)
        charges = round(n * CHARGE_PER_TRADE, 2)
        net_pnl = round(gross - charges, 2)

        summary = {
            "date":            d,
            "total_trades":    n,
            "winners":         len(winners),
            "losers":          len(losers),
            "breakeven":       n - len(winners) - len(losers),
            "win_rate":        round(len(winners)/n*100, 1) if n else 0,
            "gross_pnl":       gross,
            "charges":         charges,
            "net_pnl":         net_pnl,
            "avg_win":         round(sum(winners)/len(winners), 2) if winners else 0,
            "avg_loss":        round(sum(losers)/len(losers), 2)   if losers  else 0,
            "max_win":         round(max(winners), 2) if winners else 0,
            "max_loss":        round(min(losers),  2) if losers  else 0,
            "profit_factor":   round(sum(winners)/abs(sum(losers)), 2) if losers and sum(losers) != 0 else None,
            "charge_per_trade": CHARGE_PER_TRADE,
        }

        orders = [
            {
                "id": r[0], "symbol": r[1], "side": r[2], "mode": r[3],
                "qty": r[4], "price": r[5], "stoploss": r[6], "takeprofit": r[7],
                "status": r[8], "timestamp": r[9], "remark": r[10],
                "lot_size": get_lot_size(r[1]),
                "deployed": round((r[4] or 0) * get_lot_size(r[1]) * (r[5] or 0), 2)
            }
            for r in ord_rows
        ]

        return JSONResponse(content={
            "summary":      summary,
            "trades":       trades,
            "orders":       orders,
            "equity_curve": equity_curve,
            "by_symbol":    by_symbol,
            "by_side":      by_side,
        })

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/reports/monthly")
async def get_monthly_report(year: Optional[int] = None, month: Optional[int] = None):
    try:
        ist_offset = timedelta(hours=5, minutes=30)
        now        = datetime.now(timezone(ist_offset))
        y = year  or now.year
        m = month or now.month

        month_prefix = f"{y:04d}-{m:02d}"

        conn     = sqlite3.connect(DB_PATH)
        cur      = conn.cursor()

        cur.execute("PRAGMA table_info(positions)")
        cols = {r[1] for r in cur.fetchall()}
        for col, typ in [("exit_price","REAL"),("exit_time","TEXT"),("exit_reason","TEXT")]:
            if col not in cols:
                cur.execute(f"ALTER TABLE positions ADD COLUMN {col} {typ}")

        cur.execute("""
            SELECT id, symbol, side, qty, avg_price, exit_price,
                   pnl, exit_time, exit_reason, timestamp
            FROM   positions
            WHERE  status = 'closed'
              AND  timestamp LIKE ?
            ORDER  BY timestamp ASC
        """, (f"{month_prefix}%",))
        rows = cur.fetchall()

        cur.execute("""
            SELECT substr(timestamp, 1, 10), COUNT(*), status
            FROM   orders
            WHERE  timestamp LIKE ?
            GROUP  BY substr(timestamp, 1, 10), status
        """, (f"{month_prefix}%",))
        ord_rows = cur.fetchall()
        conn.close()

        CHARGE = 40.0

        from collections import defaultdict
        day_data = defaultdict(lambda: {
            "trades": 0, "winners": 0, "losers": 0,
            "gross_pnl": 0.0, "net_pnl": 0.0
        })
        all_pnls   = []
        cum_pnl    = 0.0
        equity     = []

        for r in rows:
            pos_id, symbol, side, qty, entry, exit_px, pnl, exit_time, exit_reason, ts = r
            pnl  = pnl or 0.0
            date = (exit_time or ts)[:10]

            day_data[date]["trades"]    += 1
            day_data[date]["gross_pnl"] = round(day_data[date]["gross_pnl"] + pnl, 2)
            if pnl > 0: day_data[date]["winners"] += 1
            if pnl < 0: day_data[date]["losers"]  += 1
            all_pnls.append(pnl)

            cum_pnl = round(cum_pnl + pnl, 2)
            equity.append({"date": date, "cum_pnl": cum_pnl})

        for date, d in day_data.items():
            d["net_pnl"] = round(d["gross_pnl"] - d["trades"] * CHARGE, 2)

        order_counts = defaultdict(int)
        for date_str, count, status in ord_rows:
            if date_str:
                order_counts[date_str] += count

        n        = len(all_pnls)
        winners  = [p for p in all_pnls if p > 0]
        losers   = [p for p in all_pnls if p < 0]
        gross    = round(sum(all_pnls), 2)
        charges  = round(n * CHARGE, 2)
        net      = round(gross - charges, 2)
        trade_days = len(day_data)

        sorted_days = sorted(day_data.keys())
        max_win_streak = max_loss_streak = cur_win = cur_loss = best_win = best_loss = 0
        for d in sorted_days:
            if day_data[d]["net_pnl"] > 0:
                cur_win += 1; cur_loss = 0
                best_win = max(best_win, cur_win)
            elif day_data[d]["net_pnl"] < 0:
                cur_loss += 1; cur_win = 0
                best_loss = max(best_loss, cur_loss)
            else:
                cur_win = cur_loss = 0

        summary = {
            "year": y, "month": m,
            "month_label": datetime(y, m, 1).strftime("%B %Y"),
            "total_trades": n,
            "trade_days":   trade_days,
            "winners": len(winners), "losers": len(losers),
            "win_rate": round(len(winners)/n*100, 1) if n else 0,
            "gross_pnl": gross, "charges": charges, "net_pnl": net,
            "avg_win":  round(sum(winners)/len(winners), 2) if winners else 0,
            "avg_loss": round(sum(losers)/len(losers),   2) if losers  else 0,
            "max_win":  round(max(winners), 2) if winners else 0,
            "max_loss": round(min(losers),  2) if losers  else 0,
            "profit_factor": round(sum(winners)/abs(sum(losers)), 2) if losers and sum(losers) != 0 else None,
            "best_win_streak":  best_win,
            "best_loss_streak": best_loss,
            "charge_per_trade": CHARGE,
        }

        return JSONResponse(content={
            "summary":      summary,
            "days":         dict(day_data),
            "order_counts": dict(order_counts),
            "equity_curve": equity,
        })

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/reports/range")
async def get_range_report(date_from: Optional[str] = None, date_to: Optional[str] = None):
    try:
        ist_offset = timedelta(hours=5, minutes=30)
        now        = datetime.now(timezone(ist_offset))
        d_from = date_from or now.strftime("%Y-%m-%d")
        d_to   = date_to   or now.strftime("%Y-%m-%d")

        conn     = sqlite3.connect(DB_PATH)
        cur      = conn.cursor()

        cur.execute("PRAGMA table_info(positions)")
        cols = {r[1] for r in cur.fetchall()}
        for col, typ in [("exit_price","REAL"),("exit_time","TEXT"),("exit_reason","TEXT")]:
            if col not in cols:
                cur.execute(f"ALTER TABLE positions ADD COLUMN {col} {typ}")

        cur.execute("""
            SELECT id, symbol, side, qty, avg_price, exit_price,
                   sl, tp, pnl, exit_time, exit_reason, timestamp
            FROM   positions
            WHERE  status = 'closed'
              AND  substr(COALESCE(exit_time, timestamp), 1, 10) >= ?
              AND  substr(COALESCE(exit_time, timestamp), 1, 10) <= ?
            ORDER  BY COALESCE(exit_time, timestamp) ASC
        """, (d_from, d_to))
        pos_rows = cur.fetchall()

        cur.execute("""
            SELECT id, symbol, side, mode, qty, price,
                   stoploss, takeprofit, status, timestamp, remark
            FROM   orders
            WHERE  substr(timestamp, 1, 10) >= ?
              AND  substr(timestamp, 1, 10) <= ?
            ORDER  BY id DESC
        """, (d_from, d_to))
        ord_rows = cur.fetchall()

        conn.close()

        from collections import defaultdict
        CHARGE = 40.0
        day_data  = defaultdict(lambda: {"trades":0,"winners":0,"losers":0,"gross_pnl":0.0,"net_pnl":0.0})
        by_symbol = {}
        by_side   = {"BUY":{"count":0,"pnl":0.0,"wins":0},"SELL":{"count":0,"pnl":0.0,"wins":0}}
        all_pnls  = []
        cum_pnl   = 0.0
        equity    = []
        trades    = []

        for r in pos_rows:
            pos_id, symbol, side, qty, entry, exit_px, sl, tp, pnl, exit_time, exit_reason, ts = r
            pnl   = pnl or 0.0
            date  = (exit_time or ts)[:10]
            net   = round(pnl - CHARGE, 2)
            deployed = round(entry * qty, 2)

            duration_s = None
            try:
                t0 = datetime.strptime(ts.replace(" IST",""),"%Y-%m-%d %H:%M:%S")
                t1 = datetime.strptime((exit_time or ts).replace(" IST",""),"%Y-%m-%d %H:%M:%S")
                duration_s = int((t1-t0).total_seconds())
            except: pass

            trades.append({
                "id":pos_id,"symbol":symbol,"side":side,"qty":qty,
                "entry":entry,"exit":exit_px,"sl":sl,"tp":tp,
                "pnl":pnl,"net_pnl":net,"deployed":deployed,
                "returned":round((exit_px or 0)*qty,2),
                "exit_reason":exit_reason or "MANUAL",
                "exit_time":exit_time,"open_time":ts,"duration_s":duration_s,
            })
            all_pnls.append(pnl)
            cum_pnl = round(cum_pnl+pnl,2)
            equity.append({"time":exit_time or ts,"cum_pnl":cum_pnl,"date":date})

            day_data[date]["trades"]    += 1
            day_data[date]["gross_pnl"] = round(day_data[date]["gross_pnl"]+pnl,2)
            if pnl>0: day_data[date]["winners"]+=1
            if pnl<0: day_data[date]["losers"] +=1

            if symbol not in by_symbol:
                by_symbol[symbol]={"count":0,"pnl":0.0,"wins":0,"losses":0}
            by_symbol[symbol]["count"]+=1
            by_symbol[symbol]["pnl"]=round(by_symbol[symbol]["pnl"]+pnl,2)
            if pnl>0: by_symbol[symbol]["wins"]  +=1
            if pnl<0: by_symbol[symbol]["losses"]+=1

            s = side if side in by_side else "BUY"
            by_side[s]["count"]+=1
            by_side[s]["pnl"]=round(by_side[s]["pnl"]+pnl,2)
            if pnl>0: by_side[s]["wins"]+=1

        for date,d in day_data.items():
            d["net_pnl"] = round(d["gross_pnl"]-d["trades"]*CHARGE,2)

        n       = len(all_pnls)
        winners = [p for p in all_pnls if p>0]
        losers  = [p for p in all_pnls if p<0]
        gross   = round(sum(all_pnls),2)
        charges = round(n*CHARGE,2)
        net     = round(gross-charges,2)

        sorted_days = sorted(day_data.keys())
        best_win=best_loss=cur_win=cur_loss=0
        for d in sorted_days:
            if day_data[d]["net_pnl"]>0:
                cur_win+=1; cur_loss=0; best_win=max(best_win,cur_win)
            elif day_data[d]["net_pnl"]<0:
                cur_loss+=1; cur_win=0; best_loss=max(best_loss,cur_loss)
            else:
                cur_win=cur_loss=0

        summary = {
            "date_from":d_from,"date_to":d_to,
            "total_trades":n,"trade_days":len(day_data),
            "winners":len(winners),"losers":len(losers),
            "breakeven":n-len(winners)-len(losers),
            "win_rate":round(len(winners)/n*100,1) if n else 0,
            "gross_pnl":gross,"charges":charges,"net_pnl":net,
            "avg_win":round(sum(winners)/len(winners),2) if winners else 0,
            "avg_loss":round(sum(losers)/len(losers),2)  if losers  else 0,
            "max_win":round(max(winners),2) if winners else 0,
            "max_loss":round(min(losers),2) if losers  else 0,
            "profit_factor":round(sum(winners)/abs(sum(losers)),2) if losers and sum(losers)!=0 else None,
            "best_win_streak":best_win,"best_loss_streak":best_loss,
            "charge_per_trade":CHARGE,
        }

        orders = [{"id":r[0],"symbol":r[1],"side":r[2],"mode":r[3],
                   "qty":r[4],"price":r[5],"stoploss":r[6],"takeprofit":r[7],
                   "status":r[8],"timestamp":r[9],"remark":r[10],
                   "lot_size":get_lot_size(r[1]),
                   "deployed":round((r[4] or 0)*get_lot_size(r[1])*(r[5] or 0),2)}
                  for r in ord_rows]

        return JSONResponse(content={
            "summary":summary,"trades":trades,"orders":orders,
            "equity_curve":equity,"by_symbol":by_symbol,
            "by_side":by_side,"days":dict(day_data),
        })

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# ── Password setup utility ────────────────────────────────────────────────────
# Run once to set your login password:
#   python3 -c "
#   import json, hashlib
#   pw = input('Set TARS password: ')
#   h  = hashlib.sha256(pw.encode()).hexdigest()
#   cfg = json.load(open('config.json'))
#   cfg['password_hash'] = h
#   json.dump(cfg, open('config.json','w'), indent=2)
#   print('Password set.')
#   "

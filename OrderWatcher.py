"""
OrderWatcher.py  —  TARS LTP condition watcher  (pure Python)
==============================================================
"""

import asyncio, sqlite3, json, os, sys, signal, logging, threading
from datetime import datetime, timedelta, timezone

try:
    import websockets
    HAS_WEBSOCKETS = True
except ImportError:
    HAS_WEBSOCKETS = False

BASE_DIR      = os.path.dirname(os.path.abspath(__file__))
DB_PATH       = os.path.join(BASE_DIR, "TARSDatabase.db")
CFG_PATH      = os.path.join(BASE_DIR, "config.json")
SYNC_INTERVAL = 1
WS_URL        = "ws://localhost:9000/ws"

logging.basicConfig(level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S")
log = logging.getLogger("OrderWatcher")

_lock           = threading.Lock()
EE_WAKE_FLAG    = "/tmp/tars_ee_wake"   # touch to wake EE immediately

def _wake_ee():
    """Signal EE to poll immediately rather than waiting up to 2s."""
    try:
        open(EE_WAKE_FLAG, 'w').close()
    except OSError:
        pass
_orders         = []
_positions      = []
_done_orders    = set()
_done_positions = set()
_be_shifted     = set()   # pos IDs where BE shift has already been applied this session
_tick_count     = 0
_running        = True

# ── BE-shift logger (separate file for easy auditing) ────────────────────────
BE_LOG_PATH = os.path.join(BASE_DIR, "logs", "be_shift.log")
os.makedirs(os.path.dirname(BE_LOG_PATH), exist_ok=True)
_be_log = logging.getLogger("BE-Shift")
if not _be_log.handlers:
    _bh = logging.FileHandler(BE_LOG_PATH)
    _bh.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-8s  %(message)s",
                                       datefmt="%Y-%m-%d %H:%M:%S"))
    _be_log.addHandler(_bh)
    _be_log.setLevel(logging.INFO)
    _be_log.propagate = True   # also appears in main OrderWatcher log


def ist_now():
    return datetime.now(timezone(timedelta(hours=5,minutes=30))).strftime("%Y-%m-%d %H:%M:%S IST")

def today_str():
    return datetime.now(timezone(timedelta(hours=5,minutes=30))).strftime("%Y-%m-%d")

def load_cfg():
    with open(CFG_PATH) as f: return json.load(f)

def save_cfg(cfg):
    tmp = CFG_PATH+".tmp"
    with open(tmp,"w") as f: json.dump(cfg,f,indent=2)
    os.replace(tmp, CFG_PATH)

def cfg_lot_size(cfg: dict, symbol: str = "") -> int:
    """Return lot size for the given symbol (SENSEX → sensex_lot_size, else nifty_lot_size)."""
    if symbol.upper().startswith("SENSEX"):
        return int(cfg.get("sensex_lot_size", 20))
    return int(cfg.get("nifty_lot_size", 75))

def ws_sym(s):
    if s in ("NIFTY", "BANKNIFTY", "SENSEX"): return s
    if s.startswith("SENSEX"): return s          # ← add this
    if not s.startswith("NIFTY") and not s.startswith("BANK"):
        return "NIFTY" + s
    return s

# ── DB sync ───────────────────────────────────────────────────────────────────
_db_migrated = False   # run schema migration only once per process

def _migrate_db_once(cur):
    """Run column additions once per process start — not on every sync."""
    global _db_migrated
    if _db_migrated:
        return
    cur.execute("PRAGMA table_info(orders)")
    cols = {row[1] for row in cur.fetchall()}
    if "trigger_dir" not in cols:
        cur.execute("ALTER TABLE orders ADD COLUMN trigger_dir TEXT")
    if "spot_entry_trigger" not in cols:
        cur.execute("ALTER TABLE orders ADD COLUMN spot_entry_trigger REAL")
    _db_migrated = True

def sync_db(force=False):
    global _orders, _positions, _done_orders, _done_positions, _be_shifted
    today = today_str()
    orders, positions = [], []
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5)
        conn.execute("PRAGMA journal_mode=WAL")
        cur = conn.cursor()
        _migrate_db_once(cur)

        cur.execute("""SELECT id,symbol,side,price,trigger_dir,spot_entry_trigger,stoploss FROM orders
                       WHERE status='open' AND mode='LMT' AND timestamp LIKE ?
                       ORDER BY id""", (f"{today}%",))
        for r in cur.fetchall():
            td = r[4]
            if not td:
                td = "below" if r[2] == "BUY" else "above"
            entry = {"id":r[0],"symbol":ws_sym(r[1]),"side":r[2],
                     "price":float(r[3]),"trigger_dir":td,
                     "stoploss": float(r[6]) if r[6] is not None else None}
            if r[5] is not None:
                entry["spot_entry_trigger"] = float(r[5])
            orders.append(entry)
        cur.execute("""SELECT id,symbol,side,sl,tp,avg_price FROM positions
                       WHERE status='open' AND timestamp LIKE ?
                       ORDER BY id""", (f"{today}%",))
        for r in cur.fetchall():
            p = {"id":r[0],"symbol":ws_sym(r[1]),"side":r[2]}
            if r[3] is not None: p["sl"] = float(r[3])
            if r[4] is not None: p["tp"] = float(r[4])
            if r[5] is not None: p["avg_price"] = float(r[5])
            positions.append(p)
        conn.close()
    except Exception as ex:
        log.error("DB read: %s", ex); return

    with _lock:
        old_oids = {o["id"] for o in _orders}
        old_pids = {p["id"] for p in _positions}
        cur_oids = {o["id"] for o in orders}
        cur_pids = {p["id"] for p in positions}
        _done_orders    &= cur_oids
        _done_positions &= cur_pids
        _be_shifted     &= cur_pids   # drop IDs of positions that have closed
        changed = (cur_oids != old_oids) or (cur_pids != old_pids)
        _orders    = orders
        _positions = positions

    if changed or force:
        log.info("📋 Watching %d LMT order(s), %d position(s)", len(orders), len(positions))
        for o in orders:
            log.info("  [LMT #%d] %s %s  limit=₹%.2f", o["id"], o["side"], o["symbol"], o["price"])
        for p in positions:
            sl = f"SL=₹{p['sl']:.2f}" if "sl" in p else "SL=—"
            tp = f"TP=₹{p['tp']:.2f}" if "tp" in p else "TP=—"
            log.info("  [POS #%d] %s %s  %s  %s", p["id"], p["side"], p["symbol"], sl, tp)


def db_sync_loop():
    import time
    while _running:
        try: sync_db()
        except Exception as ex: log.error("sync: %s", ex)
        for _ in range(SYNC_INTERVAL*10):
            if not _running: return
            time.sleep(0.1)


# ── Capital / fill / squareoff ────────────────────────────────────────────────

def _recalc_sl(fill_ltp: float, side: str, symbol: str, vix: float) -> float:
    """
    Recalculate SL from the actual fill price using the same VIX-based
    formula as order.html — called when a spot-triggered order fills at
    a different price than was known at placement time.

    SENSEX uses 3× VIX distance (lot size ~1/3 of NIFTY, keeps risk equivalent).
    When fill_ltp < vix_distance for a BUY, SL floors at 0.05 (minimum tick)
    so OrderWatcher can still fire the squareoff if the option goes to zero.
    """
    is_sensex = symbol.upper().startswith("SENSEX")
    sl_dist   = vix * 3 if is_sensex else vix
    if side == "BUY":
        sl = fill_ltp - sl_dist
        return max(0.05, sl)   # floor at 0.05 — OW needs a non-zero trigger
    else:
        return fill_ltp + sl_dist


def _fetch_vix() -> float:
    """Read VIX from vixdata.json. Returns 0 on failure."""
    try:
        import json

        with open("vixdata.json", "r", encoding="utf-8") as f:
            data = json.load(f)

        return float(data.get("VIX") or 0)

    except Exception as e:
        print(f"VIX fetch error: {e}")
        return 0.0


def fill_order(order_id, fill_ltp, spot_entry_trigger=None, orig_sl=None):  # args kept for back-compat
    """
    LMT order triggered — either by option LTP or by spot price (spot_entry_trigger).

    Capital model:
      - EE deducted CAPITAL when the order was accepted (status set to 'open').
      - On fill: capital is already deployed — just mark order completed.

    SL recalculation:
      - For spot-triggered orders the SL was calculated at order-placement time
        against the option LTP at that moment. By the time spot actually hits,
        the option LTP may be significantly different (higher or lower).
      - When spot_entry_trigger is set, we recalculate SL from fill_ltp using
        the live VIX so the risk distance is always correct at entry time.
      - The recalculated SL is written to positions.sl after EE creates the row.
    """
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5)
        conn.execute("PRAGMA journal_mode=WAL")
        cur = conn.cursor()
        cur.execute(
            "SELECT symbol,side,qty,price FROM orders WHERE id=? AND status='open' AND mode='LMT'",
            (order_id,))
        row = cur.fetchone()
        if not row:
            log.warning("fill: order #%d not found or already processed", order_id)
            return
        symbol, side, qty, limit_price = row
        try:   _cfg = load_cfg(); lot = cfg_lot_size(_cfg, symbol)
        except: lot = 1

        abs_qty = qty * lot

        # SL recalculation for spot-triggered entries — done here, at the moment
        # of actual fill, so the risk distance is derived from the freshest VIX
        # available rather than whatever EE happens to have cached by the time
        # it polls and creates the position row.
        sl_to_use = orig_sl
        if spot_entry_trigger is not None:
            vix = _fetch_vix()
            if vix > 0:
                sl_to_use = _recalc_sl(fill_ltp, side, symbol, vix)
                log.info("  📐 Spot SL recalc: fill=₹%.2f vix=%.1f orig_sl=%s new_sl=₹%.2f",
                         fill_ltp, vix, orig_sl, sl_to_use)
            else:
                log.warning("  SL recalc: VIX unavailable, keeping orig_sl=%s", orig_sl)

        # Mark order completed at actual fill price (and recalculated SL, if any)
        # — capital already deducted by EE. EE creates the position row from
        # this stoploss value, so it doesn't need to recalc it again.
        if sl_to_use is not None:
            cur.execute("UPDATE orders SET status='completed', price=?, stoploss=? WHERE id=?",
                        (fill_ltp, sl_to_use, order_id))
        else:
            cur.execute("UPDATE orders SET status='completed', price=? WHERE id=?",
                        (fill_ltp, order_id))
        conn.commit()
        _wake_ee()   # signal EE to pick up this fill immediately (skips 2s idle sleep)

        log.info("✅ FILLED  #%d  %s %s  lots=%d units=%d  limit=₹%.2f  fill=₹%.2f  sl=%s",
                 order_id, side, symbol, qty, abs_qty, limit_price, fill_ltp, sl_to_use)

    except Exception as ex:
        log.error("fill_order #%d: %s", order_id, ex)
    finally:
        if conn:
            try: conn.close()
            except: pass


def squareoff(pos_id, exit_ltp, reason, nifty_spot=None):
    """
    Close a position via SL/TP hit.

    Capital model:
      - When the position opened, CAPITAL was reduced by entry_price × abs_qty
        (margin blocked — same for BUY and SELL).
      - On close, return entry_price × abs_qty + pnl to CAPITAL (restores the
        blocked margin, adjusted by the actual pnl). NOTE: this is NOT the
        same as exit_price × abs_qty for SELL positions, since pnl is inverted
        for shorts — using exit_price × abs_qty there credits capital with the
        losing amount instead of debiting it.
      - PNL = (exit - entry) × qty for BUY, (entry - exit) × qty for SELL.
      - todays_loss only accumulates on losing trades (never decremented).
    """
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5)
        conn.execute("PRAGMA journal_mode=WAL")
        cur = conn.cursor()
        # Ensure exit columns exist (including spot_exit)
        cur.execute("PRAGMA table_info(positions)")
        cols = {r[1] for r in cur.fetchall()}
        for col, typ in [("exit_price","REAL"),("exit_time","TEXT"),
                         ("exit_reason","TEXT"),("spot_exit","REAL")]:
            if col not in cols:
                cur.execute(f"ALTER TABLE positions ADD COLUMN {col} {typ}")
        cur.execute("BEGIN IMMEDIATE")
        cur.execute("SELECT avg_price,qty,side,symbol FROM positions WHERE id=? AND status='open'",
                    (pos_id,))
        row = cur.fetchone()
        if not row:
            conn.rollback(); conn.close()
            log.warning("squareoff: pos #%d not found or already closed", pos_id)
            return
        avg_price, qty, side, symbol = row
        # qty in positions is abs_qty (lots × lot_size)
        try:   _cfg = load_cfg(); lot_size = cfg_lot_size(_cfg, symbol)
        except: lot_size = 1
        lots     = max(1, round(qty / lot_size))
        pnl      = round((exit_ltp - avg_price) * qty if side == "BUY"
                         else (avg_price - exit_ltp) * qty, 2)
        returned = round(avg_price * qty + pnl, 2)
        exit_side = "SELL" if side == "BUY" else "BUY"
        now = ist_now()

        # Close position and log exit order in a single atomic commit
        cur.execute("""UPDATE positions SET status='closed', pnl=?, exit_price=?,
                       exit_time=?, exit_reason=?, spot_exit=? WHERE id=?""",
                    (pnl, exit_ltp, now, reason, nifty_spot, pos_id))
        cur.execute("""
            INSERT INTO orders (symbol, side, mode, qty, price, status, remark, timestamp)
            VALUES (?, ?, 'MKT', ?, ?, 'completed', ?, ?)
        """, (symbol, exit_side, lots, exit_ltp, reason, now))
        conn.commit()
        conn.close()
        sign = "+" if pnl >= 0 else ""
        log.info("✅ CLOSED  #%d via %s  PNL=%s₹%.2f  %s %s x%d  entry=₹%.2f  exit=₹%.2f",
                 pos_id, reason, sign, pnl, side, symbol, qty, avg_price, exit_ltp)
        # Update CAPITAL and todays_loss atomically
        cfg             = load_cfg()
        cfg["CAPITAL"]  = round(float(cfg.get("CAPITAL", 0)) + returned, 2)
        if pnl < 0:
            # Only add to todays_loss on a loss — never reduce it on a profit
            cfg["todays_loss"] = round(float(cfg.get("todays_loss", 0)) + abs(pnl), 2)
        save_cfg(cfg)
        log.info("💾 CAPITAL=₹%.2f  todays_loss=₹%.2f  (returned=₹%.2f  pnl=%s₹%.2f)",
                 cfg["CAPITAL"], cfg.get("todays_loss", 0), returned, sign, pnl)
    except Exception as ex:
        log.error("squareoff #%d: %s", pos_id, ex)


# ── Breakeven shift ───────────────────────────────────────────────────────────

def shift_to_breakeven(pos_id: int, symbol: str, side: str,
                       avg_price: float, sl: float, ltp: float):
    """
    Shift SL to avg_price (breakeven) after position has moved 3×SL distance in profit.
    Skipped if SL was already manually moved above avg_price (for BUY) or
    below avg_price (for SELL) — user already did better than BE.
    """
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5)
        conn.execute("PRAGMA journal_mode=WAL")
        cur = conn.cursor()
        # Single atomic transaction: read latest SL, decide, write — no gap between conns
        cur.execute("BEGIN IMMEDIATE")
        cur.execute("SELECT sl, avg_price FROM positions WHERE id=? AND status='open'", (pos_id,))
        row = cur.fetchone()
        if not row:
            conn.rollback(); conn.close()
            _be_log.warning("BE-shift: pos #%d not found or already closed — skipping", pos_id)
            return
        live_sl, live_avg = row
        if live_sl is None or live_avg is None:
            conn.rollback(); conn.close()
            _be_log.warning("BE-shift: pos #%d missing sl/avg_price — skipping", pos_id)
            return
        live_sl  = float(live_sl)
        live_avg = float(live_avg)

        # If SL has already been manually shifted beyond breakeven, do not touch it
        if side == "BUY" and live_sl >= live_avg:
            conn.rollback(); conn.close()
            _be_log.info("BE-shift: pos #%d SL=%.2f already >= avg=%.2f (manual shift), skipping",
                         pos_id, live_sl, live_avg)
            with _lock: _be_shifted.add(pos_id)
            return
        if side == "SELL" and live_sl <= live_avg:
            conn.rollback(); conn.close()
            _be_log.info("BE-shift: pos #%d SL=%.2f already <= avg=%.2f (manual shift), skipping",
                         pos_id, live_sl, live_avg)
            with _lock: _be_shifted.add(pos_id)
            return

        # Write BE shift — still inside BEGIN IMMEDIATE, single commit
        cur.execute("UPDATE positions SET sl=? WHERE id=? AND status='open'", (live_avg, pos_id))
        conn.commit()
        conn.close()

        sl_dist  = abs(live_avg - live_sl)
        profit_pts = (ltp - live_avg) if side == "BUY" else (live_avg - ltp)
        _be_log.info(
            "🔒 BE-SHIFT  #%d  %s %s  avg=₹%.2f  old_sl=₹%.2f → new_sl=₹%.2f  "
            "ltp=₹%.2f  sl_dist=%.2f  profit_pts=%.2f  trigger=3×SL=%.2f",
            pos_id, side, symbol, live_avg, live_sl, live_avg,
            ltp, sl_dist, profit_pts, 3 * sl_dist
        )
        log.info("🔒 BE-shift applied: pos #%d %s %s SL %.2f → %.2f (BE)",
                 pos_id, side, symbol, live_sl, live_avg)

    except Exception as ex:
        _be_log.error("BE-shift #%d: %s", pos_id, ex)
        log.error("BE-shift #%d: %s", pos_id, ex)


# ── Condition checker ─────────────────────────────────────────────────────────
def check_conditions(tick):
    global _tick_count
    _tick_count += 1
    with _lock:
        orders    = list(_orders)
        positions = list(_positions)
    if not orders and not positions: return

    nifty = tick.get("NIFTY", 0.0) or 0.0
    fired_o, fired_p = [], []

    for o in orders:
        td  = o.get("trigger_dir", "below")
        spot_trigger = o.get("spot_entry_trigger")

        if spot_trigger is not None:
            # Spot-based entry: compare Nifty/Sensex spot vs the trigger level
            # Use sensex spot for SENSEX symbols, nifty for everything else
            sym_upper = o["symbol"].upper()
            ref_price = tick.get("SENSEX") if sym_upper.startswith("SENSEX") else tick.get("NIFTY")
            if ref_price is None:
                continue
            hit = (td == "above" and ref_price >= spot_trigger) or                   (td == "below" and ref_price <= spot_trigger)
            fill_ltp = tick.get(o["symbol"])   # fill at option LTP, not spot
            if fill_ltp is None:
                continue
        else:
            # Standard LMT: compare option LTP vs limit price
            fill_ltp = tick.get(o["symbol"])
            if fill_ltp is None: continue
            hit = (td == "above" and fill_ltp >= o["price"]) or                   (td == "below" and fill_ltp <= o["price"])

        if hit: fired_o.append((o["id"], fill_ltp,
                                  o.get("spot_entry_trigger"),
                                  o.get("stoploss")))

    for p in positions:
        ltp = tick.get(p["symbol"])
        if ltp is None: continue
        sl, tp = p.get("sl", 0.0), p.get("tp", 0.0)
        # sl=0 is valid for BUY: option so cheap SL was clamped to floor.
        # When sl=0 and side=BUY, fire when ltp drops to near-zero (<=0.05, one tick).
        effective_sl = sl if sl > 0 else (0.05 if p.get("sl") is not None and p["side"]=="BUY" else 0)
        sl_hit = effective_sl > 0 and ((p["side"]=="BUY" and ltp<=effective_sl) or (p["side"]=="SELL" and ltp>=effective_sl))

        sym      = p["symbol"]
        opt_type = "CE" if sym.endswith("CE") else ("PE" if sym.endswith("PE") else None)
        side     = p["side"]

        tp_hit = False
        if tp > 0:
            if side == "BUY":
                if opt_type == "CE":
                    tp_hit = nifty > 0 and nifty >= tp
                elif opt_type == "PE":
                    tp_hit = nifty > 0 and nifty <= tp
                else:
                    tp_hit = nifty > 0 and nifty >= tp
            else:
                tp_hit = ltp <= tp

        # ── Breakeven shift check ─────────────────────────────────────────────
        avg_price = p.get("avg_price")
        if avg_price is not None and sl and not sl_hit and not tp_hit:
            pid = p["id"]
            with _lock:
                already_shifted = pid in _be_shifted
            if not already_shifted:
                sl_dist = abs(avg_price - sl)
                if sl_dist > 0:
                    profit = (ltp - avg_price) if side == "BUY" else (avg_price - ltp)
                    if profit >= 3 * sl_dist:
                        with _lock:
                            _be_shifted.add(pid)
                        threading.Thread(
                            target=shift_to_breakeven,
                            args=(pid, sym, side, avg_price, sl, ltp),
                            daemon=True
                        ).start()

        if sl_hit: fired_p.append((p["id"], ltp, "SL"))
        elif tp_hit: fired_p.append((p["id"], ltp, "TP"))

    for oid, ltp, spot_trig, orig_sl in fired_o:
        with _lock:
            if oid in _done_orders: continue
            _done_orders.add(oid)
        threading.Thread(target=fill_order, args=(oid,ltp,spot_trig,orig_sl), daemon=True).start()

    for pid, ltp, reason in fired_p:
        with _lock:
            if pid in _done_positions: continue
            _done_positions.add(pid)
        threading.Thread(target=squareoff, args=(pid,ltp,reason,nifty if nifty>0 else None), daemon=True).start()


# ── WebSocket loop ────────────────────────────────────────────────────────────
async def ws_loop():
    retry = 1
    while _running:
        try:
            log.info("[WS] connecting to %s …", WS_URL)
            async with websockets.connect(WS_URL,
                    ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
                log.info("[WS] connected ✓")
                retry = 1
                async for msg in ws:
                    if not _running: break
                    try:
                        check_conditions(json.loads(msg))
                    except json.JSONDecodeError:
                        log.warning("[WS] bad JSON")
                    except Exception as ex:
                        log.error("[WS] %s", ex)
        except Exception as ex:
            log.warning("[WS] %s — retry in %ds", ex, retry)
        if not _running: break
        await asyncio.sleep(retry)
        retry = min(retry*2, 30)


def main():
    global _running
    log.info("="*60)
    log.info("  TARS OrderWatcher")
    log.info("  DB : %s", DB_PATH)
    log.info("  WS : %s", WS_URL)
    log.info("="*60)
    if not HAS_WEBSOCKETS:
        log.error("Run: pip install websockets"); sys.exit(1)
    sync_db(force=True)
    threading.Thread(target=db_sync_loop, daemon=True).start()
    def _stop(s,f):
        global _running; log.info("Shutdown."); _running=False
    signal.signal(signal.SIGINT,  _stop)
    signal.signal(signal.SIGTERM, _stop)
    try: asyncio.run(ws_loop())
    except Exception as ex: log.error("fatal: %s", ex)
    log.info("OrderWatcher stopped.")

if __name__ == "__main__":
    main()

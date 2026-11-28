"""
ExecutionEngine
---------------
Monitors TARSDatabase.db for new orders and processes them continuously.

Capital Model  (professional broker rules)
------------------------------------------
  CAPITAL  = available cash you can trade with RIGHT NOW.

  MKT order accepted   → CAPITAL -= abs_qty × price        (instant execution)
  LMT order accepted   → CAPITAL -= abs_qty × limit_price  (deducted when order goes open)
  LMT order cancelled  → CAPITAL += abs_qty × limit_price  (restored by main.py cancel)
  LMT order denied     → CAPITAL unchanged                  (never deducted)
  LMT filled  (by OW)  → CAPITAL unchanged                  (already deducted at open)
  Position closed      → CAPITAL += exit_price × abs_qty   (cash returned)

  todays_loss tracks realised losses SEPARATELY from CAPITAL.
  Daily reset (midnight): CAPITAL = default_capital, todays_loss = 0.

Acceptance criteria
-------------------
  Both MKT and LMT: abs_qty × price <= CAPITAL  AND  todays_loss < daily_loss_limit
  MKT: deduct immediately on acceptance.
  LMT: accept without deducting — OW deducts at actual fill price.
"""

import sqlite3
import json
import os
import time
import signal
import logging
from datetime import datetime

POLL_INTERVAL_SECONDS = 2      # normal idle poll — kept low-CPU on micro instance
EE_WAKE_FLAG          = "/tmp/tars_ee_wake"  # OW touches this to wake EE immediately
_vix_cache            = {"val": 0.0, "ts": 0.0}  # refreshed every 30s, not per-fill

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH  = os.path.join(BASE_DIR, "TARSDatabase.db")
CFG_PATH = os.path.join(BASE_DIR, "config.json")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("ExecutionEngine")

def _get_cached_vix() -> float:
    """Return VIX from vixdata.json; refreshes the file at most every 30s."""
    import json as _js
    import os as _os

    now = time.monotonic()

    # Use cached value if it is less than 30 seconds old
    if now - _vix_cache["ts"] < 30 and _vix_cache["val"] > 0:
        return _vix_cache["val"]

    try:
        vix_file = _os.path.join(
            _os.path.dirname(_os.path.abspath(__file__)),
            "vixdata.json"
        )

        with open(vix_file, "r", encoding="utf-8") as _f:
            data = _js.load(_f)

        v = float(data.get("VIX") or 0)

        if v > 0:
            _vix_cache["val"] = v
            _vix_cache["ts"] = now

        return _vix_cache["val"]

    except Exception:
        return _vix_cache["val"]  # return stale value on error

def _smart_sleep(seconds):
    """Sleep for `seconds` but wake early if OW sets the wake flag file.
    Checks every 250ms — good balance between responsiveness and CPU on EC2 micro.
    Wake latency is max 250ms vs the original 2s — 8x faster fills, minimal cost."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if os.path.exists(EE_WAKE_FLAG):
            try: os.remove(EE_WAKE_FLAG)
            except OSError: pass
            return   # wake early
        time.sleep(0.25)


# ─── Config helpers ────────────────────────────────────────────────────────────

def load_config() -> dict:
    with open(CFG_PATH, "r") as f:
        return json.load(f)


def cfg_lot_size(cfg: dict, symbol: str = "") -> int:
    """Return lot size for the given symbol (SENSEX → sensex_lot_size, else nifty_lot_size)."""
    if symbol.upper().startswith("SENSEX"):
        return int(cfg.get("sensex_lot_size", 20))
    return int(cfg.get("nifty_lot_size", 75))


def save_config(cfg: dict) -> None:
    """Atomic write to prevent partial reads by other processes."""
    tmp = CFG_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(cfg, f, indent=2)
    os.replace(tmp, CFG_PATH)


def _trigger_cooloff(cfg: dict) -> dict:
    """
    Start a 15-minute cooloff if one is not already running.
    Mirrors the logic in main.py /cooloff/start.
    Writes to config.json and returns the updated cfg dict.
    """
    from datetime import timezone, timedelta
    IST = timezone(timedelta(hours=5, minutes=30))
    now = datetime.now(IST)
    existing = cfg.get("cooloff_end")
    if existing:
        try:
            existing_dt = datetime.fromisoformat(existing)
            if existing_dt.tzinfo is None:
                existing_dt = existing_dt.replace(tzinfo=IST)
            if existing_dt > now:
                log.info("  Cooloff already active until %s -- not resetting", existing)
                return cfg
        except Exception:
            pass
    cooloff_end = (now + timedelta(minutes=15)).isoformat()
    cfg["cooloff_end"] = cooloff_end
    save_config(cfg)
    log.info("  Cooloff started after LMT fill -> %s", cooloff_end)
    return cfg


# ─── DB helpers ────────────────────────────────────────────────────────────────

def ensure_tables(cur: sqlite3.Cursor) -> None:
    cur.execute("""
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
            remark      TEXT
        )
    """)
    cur.execute("""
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
    cur.execute("PRAGMA table_info(orders)")
    if "remark" not in [r[1] for r in cur.fetchall()]:
        cur.execute("ALTER TABLE orders ADD COLUMN remark TEXT")
        log.info("Migration: added 'remark' column to orders.")


def today_date_prefix() -> str:
    return datetime.now().strftime("%Y-%m-%d")


def fetch_new_orders(cur, date_prefix, seen_ids, lmt_open_ids):
    """
    Returns two kinds of orders:
    1. Fresh pending/completed orders not yet seen.
    2. LMT orders previously accepted ('open') that OW has now filled ('completed').
    """
    cols = ["id", "symbol", "side", "mode", "qty", "price",
            "stoploss", "takeprofit", "status", "timestamp", "spot_entry", "spot_entry_trigger"]

    cur.execute("""
        SELECT id, symbol, side, mode, qty, price, stoploss, takeprofit, status, timestamp, COALESCE(spot_entry, NULL), spot_entry_trigger
        FROM   orders
        WHERE  timestamp LIKE ?
          AND  status IN ('completed', 'pending')
          AND  (remark IS NULL OR remark NOT IN ('squareoff', 'SL', 'TP'))
        ORDER  BY id ASC
    """, (f"{date_prefix}%",))
    fresh = [dict(zip(cols, row)) for row in cur.fetchall() if row[0] not in seen_ids]

    lmt_filled = []
    if lmt_open_ids:
        ph = ",".join("?" * len(lmt_open_ids))
        cur.execute(f"""
            SELECT id, symbol, side, mode, qty, price, stoploss, takeprofit, status, timestamp, COALESCE(spot_entry, NULL), spot_entry_trigger
            FROM   orders WHERE id IN ({ph}) AND status = 'completed' ORDER BY id ASC
        """, list(lmt_open_ids))
        lmt_filled = [dict(zip(cols, row)) for row in cur.fetchall()]
        for o in lmt_filled:
            lmt_open_ids.discard(o["id"])

    return fresh + lmt_filled


# ─── Order validation (pure check — never mutates capital) ─────────────────────

def validate_order(order, capital, cfg):
    """
    Returns (accepted: bool, remark: str, abs_qty: int, cost: float).
    Does NOT modify capital. Caller decides whether to deduct.
    """
    lot_size    = cfg_lot_size(cfg, order["symbol"])
    loss_limit  = float(cfg["daily_loss_limit"])
    todays_loss = float(cfg.get("todays_loss", 0.0))
    lots        = int(order["qty"])
    abs_qty     = lots * lot_size
    price       = float(order["price"])
    cost        = abs_qty * price

    log.info("─" * 60)
    log.info("Order #%d | %s %s | %d lots × %d = %d units @ ₹%.2f | status=%s | cost=₹%.2f",
             order["id"], order["side"], order["symbol"],
             lots, lot_size, abs_qty, price, order["status"], cost)
    log.info("  CAPITAL=₹%.2f | todays_loss=₹%.2f | daily_loss_limit=₹%.2f",
             capital, todays_loss, loss_limit)

    if todays_loss >= loss_limit:
        remark = (f"Denied: daily loss limit reached "
                  f"(todays_loss=₹{todays_loss:.2f} >= limit=₹{loss_limit:.2f})")
        log.warning("  ✗ DENIED  %s", remark)
        return False, remark, abs_qty, cost

    if cost > capital:
        remark = (f"Denied: insufficient capital "
                  f"(required=₹{cost:.2f}, available=₹{capital:.2f})")
        log.warning("  ✗ DENIED  %s", remark)
        return False, remark, abs_qty, cost

    return True, "Accepted", abs_qty, cost


# ─── Main loop ─────────────────────────────────────────────────────────────────

def run() -> None:
    running = {"active": True}

    def _stop(sig, frame):
        log.info("Shutdown signal. Stopping...")
        running["active"] = False

    signal.signal(signal.SIGINT,  _stop)
    signal.signal(signal.SIGTERM, _stop)

    log.info("=" * 60)
    log.info("  TARS ExecutionEngine started")
    log.info("  DB : %s", DB_PATH)
    log.info("  CFG: %s", CFG_PATH)
    log.info("  Poll: %ds | Ctrl+C to stop", POLL_INTERVAL_SECONDS)
    log.info("=" * 60)

    cfg   = load_config()
    today = today_date_prefix()

    # ── Startup daily reset ───────────────────────────────────────────────────
    if cfg.get("last_reset_date", "") != today:
        reset_cap = float(cfg.get("default_capital", 50000))
        cfg["CAPITAL"]         = reset_cap
        cfg["todays_loss"]     = 0.0
        cfg["last_reset_date"] = today
        save_config(cfg)
        log.info("Daily reset → CAPITAL=₹%.2f  todays_loss=0", reset_cap)

    capital = float(cfg["CAPITAL"])
    log.info("Startup → CAPITAL=₹%.2f  nifty_lot=%s  sensex_lot=%s  loss_limit=₹%.2f  todays_loss=₹%.2f",
             capital, cfg.get("nifty_lot_size", 75), cfg.get("sensex_lot_size", 20),
             cfg["daily_loss_limit"], cfg.get("todays_loss", 0.0))

    seen_ids     = set()
    lmt_open_ids = set()

    conn = sqlite3.connect(DB_PATH)
    ensure_tables(conn.cursor())
    conn.commit()

    # Pre-populate seen_ids on restart to avoid duplicate positions
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT id FROM orders WHERE timestamp LIKE ? "
            "AND status IN ('completed','open','denied','cancelled')",
            (f"{today}%",)
        )
        already_seen = {row[0] for row in cur.fetchall()}
        # LMT orders open but not yet filled
        cur.execute(
            "SELECT o.id FROM orders o"
            " WHERE o.timestamp LIKE ? AND o.status='open' AND o.mode='LMT'"
            " AND NOT EXISTS ("
            "   SELECT 1 FROM positions p"
            "   WHERE p.symbol=o.symbol AND p.avg_price=o.price AND p.timestamp=o.timestamp"
            ")",
            (f"{today}%",)
        )
        lmt_waiting  = {row[0] for row in cur.fetchall()}
        seen_ids     = already_seen - lmt_waiting
        lmt_open_ids = lmt_waiting
        log.info("Restart guard: %d seen, %d LMT awaiting fill", len(seen_ids), len(lmt_open_ids))
    except Exception as e:
        log.warning("Could not pre-populate seen_ids: %s", e)

    conn.close()

    while running["active"]:

        # ── Daily rollover ────────────────────────────────────────────────────
        new_today = today_date_prefix()
        if new_today != today:
            today        = new_today
            seen_ids     = set()
            lmt_open_ids = set()
            cfg          = load_config()
            reset_cap    = float(cfg.get("default_capital", 50000))
            cfg["CAPITAL"]         = reset_cap
            cfg["todays_loss"]     = 0.0
            cfg["last_reset_date"] = today
            capital = reset_cap
            save_config(cfg)
            log.info("Daily reset → CAPITAL=₹%.2f  todays_loss=0  date=%s", capital, today)

        # ── Reload config (OW may have changed capital) ───────────────────────
        try:
            cfg = load_config()
        except Exception as e:
            log.error("Config reload failed: %s", e)
            _smart_sleep(POLL_INTERVAL_SECONDS)
            continue

        cfg_capital = float(cfg["CAPITAL"])
        if abs(cfg_capital - capital) > 0.01:
            log.info("Capital synced from config: ₹%.2f → ₹%.2f", capital, cfg_capital)
            capital = cfg_capital

        # ── DB poll ───────────────────────────────────────────────────────────
        try:
            conn   = sqlite3.connect(DB_PATH)
            cur    = conn.cursor()
            orders = fetch_new_orders(cur, today, seen_ids, lmt_open_ids)
        except Exception as e:
            log.error("DB read error: %s", e)
            try: conn.close()
            except Exception: pass
            _smart_sleep(POLL_INTERVAL_SECONDS)
            continue

        if not orders:
            conn.close()
            _smart_sleep(POLL_INTERVAL_SECONDS)
            continue

        log.info("Found %d order(s).", len(orders))
        batch_accepted = batch_denied = 0
        capital_changed = False
        # Net change THIS batch caused — applied as a delta to a freshly re-read
        # config at save time, never as an absolute overwrite. OrderWatcher can
        # (and does) write CAPITAL concurrently from its own thread whenever a
        # position closes (SL/TP squareoff); overwriting with our stale
        # snapshot-based total would silently erase that update.
        capital_delta_this_batch = 0.0

        for order in orders:
            oid  = order["id"]
            mode = order["mode"]
            seen_ids.add(oid)

            try:
                # ── LMT filled by OW ─────────────────────────────────────────
                # OW already: set status='completed', updated price to fill_ltp,
                # deducted capital. EE only creates the position row.
                if order["status"] == "completed" and mode == "LMT":
                    lot_size = cfg_lot_size(cfg, order["symbol"])
                    abs_qty  = int(order["qty"]) * lot_size

                    # SL recalculation for spot-triggered entries is now done by
                    # OrderWatcher at fill time (freshest VIX, no extra drift from
                    # EE's poll cycle) and written straight into orders.stoploss.
                    # EE just reads it here — no need to recalc a second time.
                    sl_to_use = order["stoploss"]
                    if order.get("spot_entry_trigger") is not None:
                        log.info("  📐 Spot SL (recalculated by OW at fill): sl=₹%.2f", sl_to_use)

                    cur.execute("""
                        INSERT INTO positions
                            (symbol, side, qty, avg_price, sl, tp, pnl, status, timestamp, spot_entry)
                        VALUES (?, ?, ?, ?, ?, ?, 0.0, 'open', ?, ?)
                    """, (order["symbol"], order["side"], abs_qty,
                          order["price"], sl_to_use, order["takeprofit"],
                          order["timestamp"], order.get("spot_entry")))
                    log.info("  ✓ LMT FILLED → position  #%d %s %s  fill=₹%.2f  sl=₹%.2f  units=%d  "
                             "(capital deducted by OW)",
                             oid, order["side"], order["symbol"], order["price"], sl_to_use, abs_qty)
                    # Reload capital OW wrote, then trigger cooloff
                    try:
                        cfg     = load_config()
                        capital = float(cfg["CAPITAL"])
                        log.info("  Capital reloaded after LMT fill: ₹%.2f", capital)
                        cfg = _trigger_cooloff(cfg)   # same 15-min cooloff as MKT orders
                    except Exception as e:
                        log.error("  Capital reload / cooloff failed: %s", e)
                    batch_accepted += 1

                # ── MKT order — deduct capital immediately ────────────────────
                elif order["status"] == "completed" and mode == "MKT":
                    accepted, remark, abs_qty, cost = validate_order(order, capital, cfg)
                    if accepted:
                        capital -= cost
                        capital  = max(capital, 0.0)
                        capital_delta_this_batch -= cost
                        capital_changed = True
                        cur.execute("""
                            INSERT INTO positions
                                (symbol, side, qty, avg_price, sl, tp, pnl, status, timestamp, spot_entry)
                            VALUES (?, ?, ?, ?, ?, ?, 0.0, 'open', ?, ?)
                        """, (order["symbol"], order["side"], abs_qty,
                              order["price"], order["stoploss"], order["takeprofit"],
                              order["timestamp"], order.get("spot_entry")))
                        log.info("  ✓ MKT ACCEPTED → position  lots=%d units=%d  "
                                 "cost=₹%.2f  CAPITAL=₹%.2f",
                                 order["qty"], abs_qty, cost, capital)
                        batch_accepted += 1
                    else:
                        cur.execute(
                            "UPDATE orders SET status='denied', remark=? WHERE id=?",
                            (remark, oid)
                        )
                        # Capital NOT touched on denial
                        batch_denied += 1

                # ── LMT pending — deduct capital now, restore on cancel/deny/fill ─
                elif order["status"] == "pending" and mode == "LMT":
                    accepted, remark, abs_qty, cost = validate_order(order, capital, cfg)
                    if accepted:
                        capital -= cost
                        capital  = max(capital, 0.0)
                        capital_delta_this_batch -= cost
                        capital_changed = True
                        cur.execute(
                            "UPDATE orders SET status='open', remark='Pending fill' WHERE id=?",
                            (oid,)
                        )
                        lmt_open_ids.add(oid)
                        log.info("  ✓ LMT ACCEPTED → awaiting fill  lots=%d units=%d  "
                                 "cost=₹%.2f  CAPITAL=₹%.2f",
                                 order["qty"], abs_qty, cost, capital)
                        batch_accepted += 1
                    else:
                        cur.execute(
                            "UPDATE orders SET status='denied', remark=? WHERE id=?",
                            (remark, oid)
                        )
                        # Capital NOT touched on denial — nothing was deducted
                        batch_denied += 1

                else:
                    log.warning("  ? Unhandled order #%d status=%s mode=%s — skipping",
                                oid, order["status"], mode)

            except Exception as e:
                log.error("DB write error order #%d: %s", oid, e)

        try:
            conn.commit()
            conn.close()
        except Exception as e:
            log.error("DB commit error: %s", e)

        # Only save config if orders changed capital this batch.
        # Re-read config fresh right before writing and apply this batch's
        # delta to THAT value — never overwrite with our snapshot-based
        # `capital` total, which can be stale relative to a concurrent
        # OrderWatcher squareoff() write (SL/TP exit) that landed mid-batch.
        if capital_changed:
            try:
                fresh_cfg = load_config()
                fresh_cfg["CAPITAL"] = round(
                    float(fresh_cfg.get("CAPITAL", 0)) + capital_delta_this_batch, 2)
                fresh_cfg["CAPITAL"] = max(fresh_cfg["CAPITAL"], 0.0)
                save_config(fresh_cfg)
                capital = fresh_cfg["CAPITAL"]   # resync local var for next iteration
                cfg     = fresh_cfg
                log.info("CAPITAL saved: ₹%.2f (Δ=₹%.2f)", capital, capital_delta_this_batch)
            except Exception as e:
                log.error("Failed to save config: %s", e)

        log.info("Batch → Accepted=%d  Denied=%d  CAPITAL=₹%.2f",
                 batch_accepted, batch_denied, capital)

        _smart_sleep(POLL_INTERVAL_SECONDS)

    log.info("Engine stopped. Final CAPITAL=₹%.2f", capital)


if __name__ == "__main__":
    run()

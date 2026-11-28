"""
adapter.py  —  TARS Trade Mirror Adapter
=========================================
Fires only when a position is opened or closed.
Place your broker API calls inside the two methods below.

Also maintains an SSE event queue so adapter.html can display
every event live — open http://<your-server>:8000/adapter in browser.
"""

import json
import logging
import queue
from datetime import datetime, timezone, timedelta

log = logging.getLogger("TARSAdapter")

# ── SSE broadcast queue — main.py drains this ─────────────────────────────────
# maxsize=200 so old events are dropped if no browser is connected
_sse_queue: queue.Queue = queue.Queue(maxsize=200)


def _ist_now() -> str:
    IST = timezone(timedelta(hours=5, minutes=30))
    return datetime.now(IST).strftime("%H:%M:%S")


def _push_sse(event: dict) -> None:
    """Push event to SSE queue. Non-blocking — drops if queue is full."""
    try:
        _sse_queue.put_nowait(event)
    except queue.Full:
        pass


class TARSAdapter:

    def on_position_open(self, event: dict) -> None:
        """
        Fired the instant a position row is created in TARS.
        Place a MKT BUY/SELL on your mirror broker here.

        event keys:
            source        str    "MKT" | "LMT"
            order_id      int
            symbol        str    e.g. "NIFTY24500CE"
            side          str    "BUY" | "SELL"
            lots          int
            abs_qty       int    lots × lot_size
            price         float  TARS fill price (₹) — reference only
            stoploss      float | None  (recalculated for spot-triggered entries)
            takeprofit    float | None
            timestamp     str
            spot_triggered bool  True if this was a spot-price triggered entry
        """
        log.info("ADAPTER open  | %s %s %d lots @ ₹%.2f  sl=%s",
                 event["side"], event["symbol"], event["lots"], event["price"],
                 f"₹{event['stoploss']:.2f}" if event.get("stoploss") else "—")
        _push_sse({**event, "hook": "on_position_open", "time": _ist_now()})

        # ── your broker entry order here ──────────────────────────────────────
        # broker.place_order(
        #     symbol   = event["symbol"],
        #     side     = event["side"],
        #     qty      = event["lots"],
        #     order_type = "MARKET"
        # )

    def on_position_close(self, event: dict) -> None:
        """
        Fired the instant TARS closes a position (SL, TP, or squareoff).
        Place a MKT exit order on your mirror broker here.

        event keys:
            pos_id      int
            symbol      str
            side        str    original entry side
            exit_side   str    "SELL" | "BUY"  ← use this for the exit order
            lots        int
            abs_qty     int
            avg_price   float  TARS entry price (₹)
            exit_price  float  TARS exit price (₹) — reference only
            pnl         float  TARS realised PNL (₹), negative = loss
            reason      str    "SL" | "TP" | "squareoff"
            nifty_spot  float | None
            timestamp   str
        """
        sign = "+" if event["pnl"] >= 0 else ""
        log.info("ADAPTER close | %s %s %d lots  reason=%s  pnl=%s₹%.2f",
                 event["side"], event["symbol"], event["lots"],
                 event["reason"], sign, event["pnl"])
        _push_sse({**event, "hook": "on_position_close", "time": _ist_now()})

        # ── your broker exit order here ───────────────────────────────────────
        # broker.place_order(
        #     symbol     = event["symbol"],
        #     side       = event["exit_side"],
        #     qty        = event["lots"],
        #     order_type = "MARKET"
        # )


# ── Singleton — imported by ExecutionEngine and OrderWatcher ───────────────────
_adapter = TARSAdapter()


def _fire(method_name: str, event: dict) -> None:
    """Call adapter hook safely — TARS never crashes on adapter errors."""
    try:
        getattr(_adapter, method_name)(event)
    except Exception as ex:
        log.error("Adapter.%s error: %s | event=%s", method_name, ex, event)

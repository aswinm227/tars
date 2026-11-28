"""
TARS chart drawings API  (FastAPI router + SQLite)

Add to your main app:

    from drawings_api import router as drawings_router
    app.include_router(drawings_router)

Endpoints used by chart.html
    GET    /drawings?symbol=SYM          -> {"drawings": [...]}
    POST   /drawings                     body {"symbol": "SYM", "drawing": {...}}   (insert or update)
    DELETE /drawings/{id}?symbol=SYM     -> {"status": "success"}

If your app protects routes with a login/session dependency, pass it in:
    router = APIRouter(dependencies=[Depends(your_auth_dependency)])
"""
import re
import sqlite3
import threading
import time
from pathlib import Path
from typing import List, Literal

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

DB_PATH = Path(__file__).with_name("drawings.db")      # change the location if you like
MAX_PER_SYMBOL = 500
_lock = threading.Lock()
_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_COLOR_RE = re.compile(r"^#[0-9a-fA-F]{6}$")

router = APIRouter()


class Pt(BaseModel):
    t: float          # chart time (seconds)
    p: float          # price


class Drawing(BaseModel):
    id: str
    type: Literal["hline", "rect", "trend"]
    p1: Pt
    p2: Pt
    color: str = "#3d8ef8"
    w: float = 1.5
    updated: float = 0


class SaveBody(BaseModel):
    symbol: str
    drawing: Drawing


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS drawings ("
        " id TEXT PRIMARY KEY, symbol TEXT NOT NULL, data TEXT NOT NULL, updated REAL NOT NULL)"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_drawings_symbol ON drawings(symbol)")
    return conn


def _dump(model) -> str:
    return model.model_dump_json() if hasattr(model, "model_dump_json") else model.json()


def _check_symbol(symbol: str) -> str:
    symbol = (symbol or "").strip().upper()
    if not symbol or len(symbol) > 64:
        raise HTTPException(status_code=400, detail="Invalid symbol")
    return symbol


@router.get("/drawings")
def list_drawings(symbol: str = Query(...)):
    symbol = _check_symbol(symbol)
    with _lock, _conn() as c:
        rows = c.execute(
            "SELECT data FROM drawings WHERE symbol=? ORDER BY updated ASC", (symbol,)
        ).fetchall()
    import json
    return {"drawings": [json.loads(r[0]) for r in rows]}


@router.post("/drawings")
def save_drawing(body: SaveBody):
    symbol = _check_symbol(body.symbol)
    d = body.drawing
    if not _ID_RE.match(d.id):
        raise HTTPException(status_code=400, detail="Invalid drawing id")
    if not _COLOR_RE.match(d.color):
        d.color = "#3d8ef8"
    d.updated = d.updated or time.time() * 1000
    with _lock, _conn() as c:
        n = c.execute("SELECT COUNT(*) FROM drawings WHERE symbol=? AND id<>?", (symbol, d.id)).fetchone()[0]
        if n >= MAX_PER_SYMBOL:
            raise HTTPException(status_code=400, detail="Too many drawings on this symbol")
        c.execute(
            "INSERT INTO drawings (id, symbol, data, updated) VALUES (?,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET symbol=excluded.symbol, data=excluded.data, updated=excluded.updated",
            (d.id, symbol, _dump(d), d.updated),
        )
    return {"status": "success"}


@router.delete("/drawings/{drawing_id}")
def delete_drawing(drawing_id: str, symbol: str = Query(...)):
    symbol = _check_symbol(symbol)
    with _lock, _conn() as c:
        c.execute("DELETE FROM drawings WHERE id=? AND symbol=?", (drawing_id, symbol))
    return {"status": "success"}

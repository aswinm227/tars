# TARS — Trading Autonomous Response System

> A self-contained algorithmic trading terminal for NIFTY options on AngelOne (NSE/NFO).  
> Dark-themed web UI · Real-time LTP · SL/TP/LMT auto-execution · P&L reporting

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        TARS System                          │
│                                                             │
│  ┌──────────────────┐     WebSocket      ┌──────────────┐  │
│  │ angelonewebsocket│ ──── LTP feed ────▶│ ltp_watcher  │  │
│  │   AngelOne API   │     ws://:9000      │   (C binary) │  │
│  └──────────────────┘                    └──────┬───────┘  │
│                                                 │ FILL/SL/TP│
│  ┌──────────────────┐    SQLite WAL      ┌──────▼───────┐  │
│  │  main.py         │◀──── orders ──────▶│ OrderWatcher │  │
│  │  FastAPI :8000   │     positions       │    (Python)  │  │
│  └──────┬───────────┘                    └──────────────┘  │
│         │ HTTP/WS                                           │
│  ┌──────▼───────────┐                    ┌──────────────┐  │
│  │  Browser UI      │    config.json     │ Execution    │  │
│  │  index / order   │◀─── capital ──────▶│ Engine       │  │
│  │  history/reports │     lot_size        │  (Python)    │  │
│  └──────────────────┘                    └──────────────┘  │
│                                                             │
└─────────────────────────────────────────────────────────────┘

  Market hours (IST): 09:00 – 15:35   Weekdays only
  Always-on:          main.py (FastAPI UI + API)
  Market-only:        angelonewebsocket · ExecutionEngine · OrderWatcher
```

---

## Services

| Service | File | Role | When |
|---|---|---|---|
| **FastAPI** | `main.py` | Web UI + REST API + squareoff | Always |
| **LTP Feed** | `angelonewebsocket.py` | Streams live LTP from AngelOne to `ws://localhost:9000` | Market hours |
| **Execution Engine** | `ExecutionEngine.py` | Validates and accepts/denies new orders, manages capital | Market hours |
| **Order Watcher** | `OrderWatcher.py` + `ltp_watcher` | Monitors SL/TP/LMT triggers via C binary, fires squareoff | Market hours |

---

## Quickstart

### 1. First-time setup

```bash
git clone <your-repo>
cd TARS
chmod +x run.sh
./run.sh --setup
```

This creates a virtualenv, installs all dependencies, and compiles the C binary.
###Login Password setup
Run once to set your login password:
```python
python3 -c "
import json, hashlib
pw = input('Set TARS password: ')
h  = hashlib.sha256(pw.encode()).hexdigest()
cfg = json.load(open('config.json'))
cfg['password_hash'] = h
json.dump(cfg, open('config.json','w'), indent=2)
print('Password set.')
"
```
### 2. Configure credentials

Create `credentials.py` — set your AngelOne details:

```python
API_KEY     = 'YOUR_API_KEY'
CLIENT_CODE = 'YOUR_CLIENT_CODE'
PASSWORD    = 'YOUR_PASSWORD'
# TOTP secret from your authenticator app registration:
otp = pyotp.TOTP('YOUR_TOTP_SECRET').now()
```

### 3. Set capital and risk parameters

Edit `config.json`:

```json
{
  "default_capital":  50000,
  "CAPITAL":          50000,
  "lot_size":         75,
  "sl_gap":           10,
  "daily_loss_limit": 1000,
  "todays_loss":      0,
  "last_reset_date":  "2026-01-01"
}
```

| Key | Description |
|---|---|
| `default_capital` | Capital restored at midnight reset |
| `CAPITAL` | Live available capital (auto-managed) |
| `lot_size` | NIFTY lot size (update each expiry) |
| `sl_gap` | Default SL buffer in points |
| `daily_loss_limit` | Max loss before all new orders are denied |
| `todays_loss` | Running loss today (auto-managed) |

### 4. Run

```bash
./run.sh           # starts everything, auto-manages market hours
```

Open browser → **http://localhost:8000**

---

## All Commands

```bash
./run.sh            # start TARS (smart: market services only during hours)
./run.sh --force    # start all services regardless of time
./run.sh --stop     # gracefully stop everything
./run.sh --status   # show running status of all services
./run.sh --build    # recompile ltp_watcher.c binary
./run.sh --setup    # first-time: create venv + install deps + compile
```

---

## Pages

| URL | Description |
|---|---|
| `http://localhost:8000/` | Dashboard — live positions, capital, VIX |
| `http://localhost:8000/order` | Place MKT/LMT orders |
| `http://localhost:8000/history` | Order history with status |
| `http://localhost:8000/reports` | P&L reports with heatmap calendar |

---

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/positions` | Open positions with lot_size |
| `POST` | `/place_order` | Place a new order |
| `POST` | `/squareoff` | Manually close a position |
| `GET` | `/order_history` | Order history (filter by date/status) |
| `GET` | `/config` | Live config/capital state |
| `GET` | `/vix` | Current India VIX |
| `GET` | `/api/reports/range` | P&L for a date range |
| `GET` | `/api/reports/monthly` | Monthly P&L summary |

---

## Order Flow

```
User places order (UI)
       │
       ▼
  main.py inserts into orders table
  status = 'completed' (MKT) or 'pending' (LMT)
       │
       ├── MKT ──▶ ExecutionEngine picks up on next poll (2s)
       │           validates capital + loss limit
       │           inserts into positions table
       │
       └── LMT ──▶ OrderWatcher/ltp_watcher watches LTP
                   when LTP crosses limit price → FILL signal
                   OrderWatcher marks order 'completed'
                   capital pre-deducted immediately
                   ExecutionEngine opens position on next poll
                         │
                         ▼
                   ltp_watcher continuously monitors
                   open position SL and TP levels
                   SL/TP signal → OrderWatcher.squareoff()
                   capital returned to config.json
```

---

## File Structure

```
TARS/
├── run.sh                  ← Single-tap launcher
├── main.py                 ← FastAPI server
├── ExecutionEngine.py      ← Order validator + capital manager
├── OrderWatcher.py         ← LTP condition dispatcher
├── angelonewebsocket.py    ← AngelOne market data feed
├── credentials.py          ← AngelOne credentials
├── ltp_watcher.c           ← C binary: ultra-low CPU LTP watcher
├── ltp_watcher             ← Compiled binary (after --setup)
├── config.json             ← Capital + risk settings
├── TARSDatabase.db         ← SQLite (WAL mode): orders + positions
├── tokendata.json          ← Symbol→token map (auto-updated)
├── watches.json            ← Live SL/TP/LMT watch list (auto-managed)
├── vixdata.json            ← Latest VIX (auto-updated)
├── requirements.txt        ← Python dependencies
├── index.html              ← Dashboard UI
├── order.html              ← Order placement UI
├── order_history.html      ← Order history UI
├── report.html             ← P&L reports UI
└── logs/                   ← Per-service log files (auto-created)
    ├── main.log
    ├── angelonewebsocket.log
    ├── ExecutionEngine.log
    ├── OrderWatcher.log
    └── scheduler.log
```

---

## Capital Management

Capital is tracked in `config.json` in real time:

- **Order placed (MKT):** `CAPITAL -= qty × lot_size × price` (by ExecutionEngine)
- **Order placed (LMT):** `CAPITAL -= qty × lot_size × fill_price` (by OrderWatcher at fill, not at placement)
- **Position closed:** `CAPITAL += exit_price × qty` (full exit value returned)
- **Midnight reset:** `CAPITAL` restored to `default_capital`, `todays_loss` reset to 0

Daily loss limit stops all new orders once `todays_loss >= daily_loss_limit`.

---

## Requirements

- Python 3.9+
- GCC (for ltp_watcher.c)
- Linux / macOS (WSL on Windows)
- AngelOne account with SmartAPI access + TOTP authenticator

---

## Notes

- `lot_size` **must be updated** at every NIFTY expiry (currently 75 lots from Feb 2025)
- The C binary connects to `ws://localhost:9000` — angelonewebsocket.py must be running first
- All timestamps are stored and displayed in IST
- SQLite uses WAL mode — safe for concurrent access by all 4 services
- Credentials in `angelonewebsocket.py` — never commit this file to a public repo

---

## License

Private use only. Not financial advice.

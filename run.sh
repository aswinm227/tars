#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════════════════
#  TARS — Single-tap launcher
#  Usage: ./run.sh [--force] [--stop] [--status] [--setup]
#
#  Services
#  ─────────────────────────────────────────────────────────────────────────
#  ALWAYS ON     main.py              FastAPI server  (port 8000)
#
#  MARKET ONLY   angelonewebsocket.py AngelOne LTP feed  (ws :9000)
#  09:15–15:35   ExecutionEngine.py   Order processor
#                OrderWatcher.py      SL / TP / LMT watcher (pure Python)
#
#  --force   Start all services regardless of market time
#  --stop    Gracefully stop all TARS processes
#  --status  Show running status
#  --setup   Create venv and install all dependencies
# ═══════════════════════════════════════════════════════════════════════════

set -euo pipefail

# ── Paths ──────────────────────────────────────────────────────────────────
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGDIR="$DIR/logs"
PIDDIR="$DIR/.pids"

# Detect virtualenv — prefer .venv, fall back to venv
if   [[ -f "$DIR/.venv/bin/python3.11" ]]; then  PYTHON="$DIR/.venv/bin/python3.11"
elif [[ -f "$DIR/.venv/bin/python3" ]];    then  PYTHON="$DIR/.venv/bin/python3"
elif [[ -f "$DIR/venv/bin/python3.11" ]];  then  PYTHON="$DIR/venv/bin/python3.11"
elif [[ -f "$DIR/venv/bin/python3" ]];     then  PYTHON="$DIR/venv/bin/python3"
else
    # No venv yet — find best system python
    if   command -v python3.11 &>/dev/null; then PYTHON="$(command -v python3.11)"
    elif command -v python3    &>/dev/null; then PYTHON="$(command -v python3)"
    else PYTHON="$(command -v python)"; fi
fi

# Always invoke pip via python -m pip (avoids path/quoting issues with $PIP)

mkdir -p "$LOGDIR" "$PIDDIR"

# ── Colours ────────────────────────────────────────────────────────────────
RED='\033[0;31m'; GRN='\033[0;32m'; CYN='\033[0;36m'
YLW='\033[0;33m'; DIM='\033[2m'; RST='\033[0m'; BLD='\033[1m'

log()  { echo -e "${CYN}[TARS]${RST} $*"; }
ok()   { echo -e "${GRN}  ✓${RST} $*"; }
warn() { echo -e "${YLW}  ⚠${RST} $*"; }
err()  { echo -e "${RED}  ✗${RST} $*"; }
sep()  { echo -e "${DIM}──────────────────────────────────────────────${RST}"; }

# ── IST helpers ────────────────────────────────────────────────────────────
ist_hhmm()      { TZ='Asia/Kolkata' date +%H%M; }
is_market_hours() { local t; t=$(ist_hhmm); [[ "10#$t" -ge 10#914 && "10#$t" -le 10#1530 ]]; }
is_market_day()   { local d; d=$(TZ='Asia/Kolkata' date +%u); [[ "$d" -le 5 ]]; }

# ── PID management ─────────────────────────────────────────────────────────
save_pid()   { echo "$2" > "$PIDDIR/$1.pid"; }
get_pid()    { local f="$PIDDIR/$1.pid"; [[ -f "$f" ]] && cat "$f" || echo ""; }
is_running() { local p; p=$(get_pid "$1"); [[ -n "$p" ]] && kill -0 "$p" 2>/dev/null; }

stop_proc() {
    local name="$1"
    local pid; pid=$(get_pid "$name")
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        kill -TERM "$pid" 2>/dev/null || true
        for _ in 1 2 3 4 5; do
            sleep 1
            kill -0 "$pid" 2>/dev/null || {
                ok "Stopped $name (pid=$pid)"
                rm -f "$PIDDIR/$name.pid"
                return
            }
        done
        kill -9 "$pid" 2>/dev/null || true
        warn "Force-killed $name (pid=$pid)"
        rm -f "$PIDDIR/$name.pid"
    else
        echo -e "  ${DIM}$name not running${RST}"
        rm -f "$PIDDIR/$name.pid"
    fi
}

start_proc() {
    local name="$1" cmd="$2"
    local logfile="$LOGDIR/${name}.log"
    if is_running "$name"; then
        warn "$name already running (pid=$(get_pid "$name"))"
        return
    fi
    # Rotate log if > 10 MB
    if [[ -f "$logfile" && $(stat -c%s "$logfile" 2>/dev/null || echo 0) -gt 10485760 ]]; then
        mv "$logfile" "${logfile}.old"
    fi
    nohup bash -c "cd '$DIR' && exec $cmd" >> "$logfile" 2>&1 &
    local pid=$!
    save_pid "$name" "$pid"
    # Wait up to 5s for process to stay alive (uvicorn takes ~2-3s to bind)
    local alive=false
    for _ in 1 2 3 4 5; do
        sleep 1
        if kill -0 "$pid" 2>/dev/null; then alive=true; break; fi
    done
    if $alive; then
        ok "$name started (pid=$pid) → logs/$name.log"
    else
        err "$name failed to start — check logs/$name.log"
        tail -5 "$logfile" 2>/dev/null | sed 's/^/    /'
    fi
}

# ── Dependency setup ───────────────────────────────────────────────────────
setup_venv() {
    local venv_dir="$DIR/.venv"

    if [[ ! -f "$venv_dir/bin/python3" ]]; then
        log "Creating virtualenv at .venv/ …"
        # Prefer python3.11 (required by angelonewebsocket)
        if command -v python3.11 &>/dev/null; then
            python3.11 -m venv "$venv_dir"
        else
            python3 -m venv "$venv_dir"
        fi
        ok "Virtualenv created"
    fi

    # Point PYTHON at the new venv
    PYTHON="$venv_dir/bin/python3"
    [[ -f "$venv_dir/bin/python3.11" ]] && PYTHON="$venv_dir/bin/python3.11"

    log "Installing / upgrading dependencies …"
    "$PYTHON" -m pip install --quiet --upgrade pip

    # Core TARS dependencies — explicit list so nothing is ever missed
    "$PYTHON" -m pip install --quiet \
        "fastapi" \
        "uvicorn[standard]" \
        "jinja2" \
        "pydantic" \
        "websockets" \
        "websocket-client" \
        "pandas" \
        "pyotp" \
        "logzero" \
        "requests" \
        "smartapi-python"

    # Also install from req / requirements.txt if present
    for req_file in "$DIR/req" "$DIR/requirements.txt"; do
        if [[ -f "$req_file" ]]; then
            "$PYTHON" -m pip install --quiet -r "$req_file" 2>/dev/null || true
        fi
    done

    ok "All dependencies installed"

    # Refresh PYTHON after venv setup (in case it changed)
    PYTHON="$venv_dir/bin/python3"
    [[ -f "$venv_dir/bin/python3.11" ]] && PYTHON="$venv_dir/bin/python3.11"
}

check_deps() {
    # Quick sanity check — if key packages missing, offer to run setup
    if ! "$PYTHON" -c "import fastapi, uvicorn, jinja2, websockets" 2>/dev/null; then
        warn "Some dependencies missing. Running setup …"
        setup_venv
    fi
}

# ── First-run password setup ────────────────────────────────────────────────
ensure_password() {
    local config_file="$DIR/config.json"

    if [[ ! -f "$config_file" ]]; then
        err "config.json missing — cannot set TARS password!"
        return 1
    fi

    # Do not prompt again if a password hash is already configured.
    if "$PYTHON" - "$config_file" <<'PY' 2>/dev/null
import json, sys
try:
    cfg = json.load(open(sys.argv[1]))
    raise SystemExit(0 if cfg.get("password_hash") else 1)
except (OSError, ValueError):
    raise SystemExit(1)
PY
    then
        return 0
    fi

    log "First-time setup: create your TARS login password."
    "$PYTHON" - "$config_file" <<'PY'
import getpass
import hashlib
import json
import os
import sys
import tempfile

config_path = sys.argv[1]

try:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = json.load(f)
except (OSError, json.JSONDecodeError) as exc:
    print(f"Could not read config.json: {exc}", file=sys.stderr)
    raise SystemExit(1)

while True:
    password = getpass.getpass("Set TARS password (minimum 8 characters): ")
    if len(password) < 8:
        print("Password must be at least 8 characters. Try again.")
        continue

    confirm = getpass.getpass("Confirm TARS password: ")
    if password != confirm:
        print("Passwords do not match. Try again.")
        continue
    break

cfg["password_hash"] = hashlib.sha256(password.encode("utf-8")).hexdigest()

# Write atomically so an interrupted setup cannot corrupt config.json.
directory = os.path.dirname(os.path.abspath(config_path))
fd, temp_path = tempfile.mkstemp(prefix=".config.", dir=directory, text=True)
try:
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2)
        f.write("\\n")
    os.chmod(temp_path, 0o600)
    os.replace(temp_path, config_path)
except Exception:
    try:
        os.unlink(temp_path)
    except OSError:
        pass
    raise

print("TARS password set successfully.")
PY
    ok "TARS login password configured"
}

# ── --status ───────────────────────────────────────────────────────────────
show_status() {
    sep
    echo -e "${BLD}  TARS Process Status${RST}"
    sep
    local t; t=$(TZ='Asia/Kolkata' date '+%H:%M:%S IST  %d %b %Y')
    echo -e "  Time  : ${CYN}$t${RST}"
    echo -e "  Python: ${DIM}$PYTHON${RST}"
    if is_market_day && is_market_hours; then
        echo -e "  Market: ${GRN}OPEN${RST}"
    elif is_market_day; then
        echo -e "  Market: ${YLW}CLOSED${RST} (09:15–15:35 IST)"
    else
        echo -e "  Market: ${RED}WEEKEND${RST}"
    fi
    sep
    for svc in main angelonewebsocket ExecutionEngine OrderWatcher; do
        if is_running "$svc"; then
            echo -e "  ${GRN}●${RST} ${BLD}$svc${RST}  ${DIM}pid=$(get_pid "$svc")${RST}"
        else
            echo -e "  ${RED}○${RST} $svc  ${DIM}stopped${RST}"
        fi
    done
    sep
    echo -e "  UI : ${CYN}http://localhost:8000${RST}"
    sep
}

# ── --stop ─────────────────────────────────────────────────────────────────
stop_all() {
    log "Stopping all TARS services …"
    for svc in OrderWatcher ExecutionEngine angelonewebsocket scheduler main; do
        stop_proc "$svc"
    done
    log "All stopped."
}

# ── Market services ────────────────────────────────────────────────────────
start_market_services() {
    log "Starting market services …"
    # angelonewebsocket MUST run inside the venv (websocket-client installed there)
    # Always use $PYTHON — it already points to .venv/python3.11 after setup
    start_proc "angelonewebsocket" "$PYTHON angelonewebsocket.py"

    # Wait for SmartAPI login + tokendata.json to populate before starting watchers
    # angelone needs ~10s: TCP handshake + TOTP login + token download + WS connect
    log "  Waiting 15s for AngelOne WS to connect …"
    sleep 15
    start_proc "ExecutionEngine"   "$PYTHON ExecutionEngine.py"
    start_proc "OrderWatcher"      "$PYTHON OrderWatcher.py"
}

stop_market_services() {
    log "Market closed — stopping market services …"
    for svc in OrderWatcher ExecutionEngine angelonewebsocket; do
        stop_proc "$svc"
    done
}

# ── Scheduler loop (background) ────────────────────────────────────────────
scheduler_loop() {
    local market_was_open=false
    while true; do
        if is_market_day && is_market_hours; then
            if [[ "$market_was_open" == false ]]; then
                echo "[scheduler $(TZ='Asia/Kolkata' date '+%H:%M')] Market open (09:15 pre-start) — starting services" \
                    >> "$LOGDIR/scheduler.log"
                start_market_services >> "$LOGDIR/scheduler.log" 2>&1
                market_was_open=true
            fi
        else
            if [[ "$market_was_open" == true ]]; then
                if [[ "${TARS_FORCE:-0}" == "1" ]]; then
                    echo "[scheduler $(TZ='Asia/Kolkata' date '+%H:%M')] Market closed (TARS_FORCE=1 — keeping services alive)" \
                        >> "$LOGDIR/scheduler.log"
                else
                    echo "[scheduler $(TZ='Asia/Kolkata' date '+%H:%M')] Market closed — stopping services" \
                        >> "$LOGDIR/scheduler.log"
                    stop_market_services >> "$LOGDIR/scheduler.log" 2>&1
                    market_was_open=false
                fi
            fi
        fi
        sleep 30
    done
}

# ══════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════
FORCE=false
ACTION="start"

for arg in "$@"; do
    case "$arg" in
        --force)  FORCE=true; export TARS_FORCE=1 ;;
        --stop)   ACTION="stop" ;;
        --status) ACTION="status" ;;
        --setup)  ACTION="setup" ;;
    esac
done

# Banner
echo ""
echo -e "${CYN}${BLD}"
cat << 'EOF'
  ████████╗ █████╗ ██████╗ ███████╗
     ██╔══╝██╔══██╗██╔══██╗██╔════╝
     ██║   ███████║██████╔╝███████╗
     ██║   ██╔══██║██╔══██╗╚════██║
     ██║   ██║  ██║██║  ██║███████║
     ╚═╝   ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝
EOF
echo -e "${RST}${DIM}  Trading Autonomous Response System${RST}"
echo ""

case "$ACTION" in

    stop)
        stop_all
        ;;

    status)
        show_status
        ;;

    setup)
        setup_venv
        if [[ -f "$DIR/config.json" ]]; then
            ensure_password
        else
            warn "config.json not found — password setup will run on first start."
        fi
        ok "Setup complete. Run ./run.sh to start TARS."
        ;;

    start)
        sep
        log "Initialising …"

        # 1. Ensure venv + deps
        if [[ ! -f "$(dirname "$PYTHON")/uvicorn" ]] && \
           ! "$PYTHON" -c "import uvicorn" 2>/dev/null; then
            warn "Virtualenv or dependencies missing — running setup …"
            setup_venv
        else
            check_deps
        fi

        # 2. Sanity checks
        if [[ ! -f "$DIR/config.json" ]]; then
            err "config.json missing — cannot start!"
            exit 1
        fi

        # Configure a login password once; later launches skip this prompt.
        ensure_password

        if [[ ! -f "$DIR/TARSDatabase.db" ]]; then
            warn "TARSDatabase.db not found — will be created on first run"
        fi

        # 3. Always start FastAPI — wait for port 8000 to actually bind
        start_proc "main" "$PYTHON -m uvicorn main:app --host 0.0.0.0 --port 8000"
        # Poll until port is up (max 10s)
        for _ in 1 2 3 4 5 6 7 8 9 10; do
            sleep 1
            if bash -c "echo >/dev/tcp/localhost/8000" 2>/dev/null; then
                ok "main.py is accepting connections on :8000"
                break
            fi
        done

        # 4. Market services
        if [[ "$FORCE" == true ]]; then
            log "--force: starting all market services now"
            start_market_services
        elif is_market_day && is_market_hours; then
            log "Market hours active — starting market services"
            start_market_services
        else
            _t=$(TZ='Asia/Kolkata' date '+%H:%M IST')
            warn "Outside market hours ($_t)"
            warn "Market services will auto-start at 09:15 IST on weekdays (exchange open)"
            warn "Use --force to start immediately (e.g. for testing)"
        fi

        # 5. Background scheduler
        scheduler_loop &
        save_pid "scheduler" "$!"
        ok "Scheduler started (auto start/stop at market open/close)"

        sep
        show_status

        echo ""
        log "TARS running. Press Ctrl+C to stop everything."
        echo -e "  ${DIM}Logs → ./logs/   UI → http://localhost:8000${RST}"
        echo ""

        trap 'echo ""; log "Shutting down …"; stop_all; exit 0' INT TERM

        # Watchdog — restart crashed services every 60s
        while true; do
            sleep 60
            if ! is_running "main"; then
                warn "main.py crashed — restarting …"
                start_proc "main" "$PYTHON -m uvicorn main:app --host 0.0.0.0 --port 8000"
            fi
            if is_market_day && is_market_hours || [[ "${TARS_FORCE:-0}" == "1" ]]; then
                for svc in angelonewebsocket ExecutionEngine OrderWatcher; do
                    if ! is_running "$svc"; then
                        warn "$svc crashed — restarting market services …"
                        start_market_services
                        break
                    fi
                done
            fi
        done
        ;;
esac

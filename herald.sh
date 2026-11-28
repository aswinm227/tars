.#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# herald.sh — HERALD — Signal monitor for TARS
# Pings 8.8.8.8 every 10s. On outage: logs it. On recovery: restarts tars.service
# Run as: systemd service (herald.service) or manually in background
# ─────────────────────────────────────────────────────────────────────────────

PING_HOST="8.8.8.8"
PING_INTERVAL=15        # seconds between checks
PING_TIMEOUT=3          # seconds to wait for ping reply
FAIL_THRESHOLD=3        # consecutive failures needed to declare outage
LOG_FILE="/srv/TARS5.0_for_server/logs/herald.log"
TARS_SERVICE="tars.service"

was_down=false
fail_count=0

log() {
    echo "[$(TZ='Asia/Kolkata' date '+%Y-%m-%d %H:%M:%S') IST] $*" | tee -a "$LOG_FILE"
}

log "[HERALD] Online — watching $PING_HOST every ${PING_INTERVAL}s (threshold: ${FAIL_THRESHOLD} consecutive failures)"

while true; do
    if ping -c 1 -W "$PING_TIMEOUT" "$PING_HOST" &>/dev/null; then
        if $was_down; then
            log "[HERALD] Signal restored — waking $TARS_SERVICE"
            systemctl restart "$TARS_SERVICE"
            log "[HERALD] TARS is back online"
            was_down=false
        fi
        fail_count=0
    else
        fail_count=$((fail_count + 1))
        if ! $was_down; then
            log "[HERALD] Ping failed ($fail_count/$FAIL_THRESHOLD) — not acting yet"
        fi
        if [[ $fail_count -ge $FAIL_THRESHOLD ]] && ! $was_down; then
            log "[HERALD] Signal confirmed lost after $FAIL_THRESHOLD failures — standing by for recovery"
            was_down=true
        fi
    fi
    sleep "$PING_INTERVAL"
done

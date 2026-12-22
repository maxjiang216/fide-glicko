#!/usr/bin/env bash
# One small scraping batch, run every 2 hours by the systemd user timer
# fide-batch.timer (infra/systemd/). FIDE lets roughly 25-30 report pages an
# hour through per IP, so small batches replace one long run. Progress is in
# S3; a missed or interrupted batch loses nothing.
#
# Log: runs/fide-batch.log; one "BATCH" line per batch. Notifies when a batch
# crashes, or when 12 batches in a row (about a day) saved nothing.
#   FIDE_BATCH_REQUESTS (default 50), FIDE_BATCH_RATE (req/s, default 0.1)
set -uo pipefail
cd "$(dirname "$0")/.."
mkdir -p runs
LOG=runs/fide-batch.log
exec 9>runs/.fide-batch.lock
if ! flock -n 9; then
  echo "$(date '+%F %T') previous batch still running; skipped" >>"$LOG"
  exit 0
fi
"${UV:-$HOME/.local/bin/uv}" run scripts/run_month_local.py --all-prod \
  --max-requests "${FIDE_BATCH_REQUESTS:-50}" --rate "${FIDE_BATCH_RATE:-0.1}" \
  >>"$LOG" 2>&1
rc=$?
export DBUS_SESSION_BUS_ADDRESS="${DBUS_SESSION_BUS_ADDRESS:-unix:path=/run/user/$(id -u)/bus}"
if ((rc != 0)); then
  notify-send -u critical "FIDE batch failed (rc $rc)" "See $PWD/$LOG" || true
else
  recent=$(grep ' BATCH ' "$LOG" | tail -n 12)
  if (($(wc -l <<<"$recent") == 12)) &&
    ! grep -qv "saved={'details': 0, 'reports': 0}" <<<"$recent"; then
    notify-send -u critical "FIDE scraping stuck" \
      "12 batches in a row saved nothing. See $PWD/$LOG" || true
  fi
fi
exit "$rc"

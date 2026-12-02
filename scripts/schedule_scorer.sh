#!/bin/bash
# Scheduled Spark scoring (S3): runs spark-jobs/submit.sh every SCORER_INTERVAL_MINUTES.
#   entrypoint of the `scheduler` service (docker-compose.yml); stop with `docker compose stop scheduler`.
# One run at a time is enforced by submit.sh's lock (exit 75 = skipped). A failed run never ends the loop.
#
# Settings (x-spark environment, .env): SCORER_INTERVAL_MINUTES (15), SCHEDULER_INITIAL_DELAY_SECONDS (120),
# SCORER_HOURS (24), SCORE_THRESHOLD (2.0), SCORE_MIN_TRADES (3), MODEL_KEEP_RUNS (48).
set -u

interval_s=$(( ${SCORER_INTERVAL_MINUTES:-15} * 60 ))
keep=${MODEL_KEEP_RUNS:-48}
child=0

# Bash runs a trap only after a foreground child exits, so both the run and the sleeps go to the
# background and we `wait` on them: `docker compose stop` then takes well under 5 s, even mid-run.
trap 'echo "scheduler: stopping"; [ "$child" -ne 0 ] && kill "$child" 2>/dev/null; exit 0' TERM INT

pause() {
  sleep "$1" & child=$!
  wait "$child"
  child=0
}

# Keep the newest $keep run directories under a file:// MODEL_DIR / FEATURES_DIR (never the run just made).
prune() {
  local url="$1" dir
  case "$url" in file://*) dir="${url#file://}" ;; *) return 0 ;; esac
  [ -d "$dir" ] || return 0
  ls -1dt "$dir"/*/ 2>/dev/null | tail -n +"$((keep + 1))" | while read -r old; do
    rm -rf -- "$old" && echo "scheduler: pruned $old"
  done
}

echo "scheduler: every ${SCORER_INTERVAL_MINUTES:-15} min, --hours ${SCORER_HOURS:-24}," \
     "--threshold ${SCORE_THRESHOLD:-2.0}, --min-trades ${SCORE_MIN_TRADES:-3}; first run in ${SCHEDULER_INITIAL_DELAY_SECONDS:-120}s"
pause "${SCHEDULER_INITIAL_DELAY_SECONDS:-120}"

while true; do
  started=$(date +%s)
  spark-jobs/submit.sh --hours "${SCORER_HOURS:-24}" --threshold "${SCORE_THRESHOLD:-2.0}" \
      --min-trades "${SCORE_MIN_TRADES:-3}" & child=$!
  wait "$child"; code=$?; child=0
  case "$code" in
    0) status=succeeded ;;
    2) status=nothing-to-score ;;
    75) status=skipped ;;
    *) status=failed ;;
  esac
  [ "$code" -eq 0 ] && { prune "${MODEL_DIR:-file:///app/data/models}"; prune "${FEATURES_DIR:-file:///app/data/features}"; }
  duration=$(( $(date +%s) - started ))
  next=$(( interval_s - duration )); [ "$next" -lt 0 ] && next=0
  echo "scheduler: run finished status=$status exit=$code duration=${duration}s next_in=${next}s"
  pause "$next"
done

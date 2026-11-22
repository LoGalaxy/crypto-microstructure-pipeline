#!/usr/bin/env bash
# Restart test: a job killed (SIGKILL) in the middle of a replay and restarted from its
# checkpoint must produce exactly the same bars as a clean uninterrupted run.
#
#  1. clean state (topic, checkpoints, tables), replay the data once into the topic;
#  2. run A: start the job, wait until the topic is fully processed, record the bars;
#  3. run B: reset checkpoints and tables only (same topic), start the job, kill -9 it
#     after KILL_AFTER committed micro-batches of bars_1m, restart it, wait until done;
#  4. assert: same number of bars, same exact columns (fingerprint), 0 duplicates.
#
# Usage: ./streaming/restart_test.sh [symbols] [day] [kill_after_batches] [extra job args]
#   e.g. ./streaming/restart_test.sh "BTCUSDT ETHUSDT" 2026-11-01 4
# Logs: logs/restart_test/. Run from the repository root with the stack up and the venv active.
set -euo pipefail

SYMBOLS="${1:-BTCUSDT ETHUSDT}"
DAY="${2:-2026-11-01}"
KILL_AFTER="${3:-4}"
EXTRA_ARGS="${4:-}"
IDLE_S=30                       # "done" = no micro-batch with input for this long
LOG_DIR=logs/restart_test
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
mkdir -p "$LOG_DIR"

start_job() {   # $1 = log name; starts the job in the background, sets JOB_PID
  # shellcheck disable=SC2086
  ./streaming/run_local.sh streaming/bars_job.py --sink db \
    --progress-log "$LOG_DIR/$1_progress.jsonl" $EXTRA_ARGS > "$LOG_DIR/$1_job.log" 2>&1 &
  JOB_PID=$!
}

stop_job() {    # graceful stop (SIGINT) of every bars_job process
  pkill -INT -f 'streaming/bars_job.py' || true
  for _ in $(seq 1 30); do pgrep -f 'streaming/bars_job.py' > /dev/null || return 0; sleep 1; done
  pkill -KILL -f 'streaming/bars_job.py' || true
}

wait_done() {   # $1 = progress log; waits for input, then for IDLE_S without input
  python - "$1" "$IDLE_S" << 'EOF'
import json, sys, time
path, idle_s = sys.argv[1], float(sys.argv[2])
deadline = time.time() + 1800
while time.time() < deadline:
    last_input_us = 0
    try:
        for line in open(path):
            r = json.loads(line)
            if r["event"] == "progress" and r["numInputRows"] > 0:
                last_input_us = max(last_input_us, r["logged_at_us"])
    except FileNotFoundError:
        pass
    if last_input_us and time.time() - last_input_us / 1e6 > idle_s:
        sys.exit(0)
    time.sleep(2)
sys.exit("timeout waiting for the job to finish")
EOF
}

fingerprint() { # one line per table: bars, trades, md5 of the exact columns
  docker exec timescaledb psql -U pipeline -d market -At -v ON_ERROR_STOP=1 -c "
    SELECT 'bars_1s', count(*), sum(n_agg_trades),
           md5(string_agg(concat_ws('|', symbol, window_start, open, high, low, close,
                                    n_agg_trades, n_trades), ',' ORDER BY symbol, window_start))
    FROM bars_1s
    UNION ALL
    SELECT 'bars_1m', count(*), sum(n_agg_trades),
           md5(string_agg(concat_ws('|', symbol, window_start, open, high, low, close,
                                    n_agg_trades, n_trades), ',' ORDER BY symbol, window_start))
    FROM bars_1m
    ORDER BY 1;"
}

duplicates() {
  docker exec timescaledb psql -U pipeline -d market -At -v ON_ERROR_STOP=1 -c "
    SELECT (SELECT count(*) FROM (SELECT 1 FROM bars_1s GROUP BY symbol, window_start
                                  HAVING count(*) > 1) a)
         + (SELECT count(*) FROM (SELECT 1 FROM bars_1m GROUP BY symbol, window_start
                                  HAVING count(*) > 1) b);"
}

echo "== 1. clean state and replay (${SYMBOLS}, ${DAY})"
./infra/reset_topic.sh trades 4 > /dev/null
./streaming/reset_bars.sh > /dev/null
# shellcheck disable=SC2086
python producer/replay.py --symbols $SYMBOLS --start "$DAY" --end "$DAY" | tail -1

echo "== 2. run A (uninterrupted)"
rm -f "$LOG_DIR"/run_a_progress.jsonl
start_job run_a
wait_done "$LOG_DIR/run_a_progress.jsonl"
stop_job
REF=$(fingerprint)
echo "$REF"

echo "== 3. run B (killed after ${KILL_AFTER} committed batches, then restarted)"
./streaming/reset_bars.sh > /dev/null
rm -f "$LOG_DIR"/run_b1_progress.jsonl "$LOG_DIR"/run_b2_progress.jsonl
start_job run_b1
until [ -f "checkpoints/bars_1m/commits/${KILL_AFTER}" ]; do
  kill -0 "$JOB_PID" 2> /dev/null || { echo "job exited before the kill point"; exit 1; }
  sleep 0.2
done
pkill -KILL -f 'streaming/bars_job.py'
sleep 2
COMMITTED_1M=$(ls checkpoints/bars_1m/commits | grep -cE '^[0-9]+$')
COMMITTED_1S=$(ls checkpoints/bars_1s/commits | grep -cE '^[0-9]+$')
echo "killed: committed batches bars_1m=${COMMITTED_1M} bars_1s=${COMMITTED_1S}; bars so far:"
fingerprint | cut -d'|' -f1-3
start_job run_b2
wait_done "$LOG_DIR/run_b2_progress.jsonl"
stop_job
GOT=$(fingerprint)
echo "$GOT"
DUPS=$(duplicates)

echo "== 4. result"
echo "duplicates: ${DUPS}"
if [ "$REF" = "$GOT" ] && [ "$DUPS" = "0" ]; then
  echo "RESTART TEST PASSED: restarted run identical to the uninterrupted run"
else
  echo "RESTART TEST FAILED"
  exit 1
fi

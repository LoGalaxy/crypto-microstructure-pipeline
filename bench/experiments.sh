#!/usr/bin/env bash
# Exact commands of the experiments. Each one appends to results/<experiment>.csv (one row
# per repetition) and keeps raw files in results/raw/<experiment>/.
#
# Usage: ./bench/experiments.sh e1|e2|e2b|e3|e4 [more...]     (REPS=3 by default)
# Run from the repository root with the venv active; e1, e2, e2b and e3 need the stack up.
# A configuration that still fails after its retry is reported and the script goes on.
# On macOS the whole script runs under caffeinate: a machine going to sleep in the middle of
# a run stalls the producer and the job (such runs are marked "suspended" by the harness).
set -euo pipefail

if command -v caffeinate > /dev/null && [ -z "${CAFFEINATED:-}" ]; then
  CAFFEINATED=1 exec caffeinate -is "$0" "$@"
fi

REPS="${REPS:-3}"
PY="${PY:-python}"
LIFTED=(--trigger "1 second" --max-offsets 500000)     # E1/E2: configuration cap lifted
EIGHT=(BTCUSDT ETHUSDT SOLUSDT BNBUSDT XRPUSDT DOGEUSDT ADAUSDT LINKUSDT)

bench_run() {   # one configuration; a failure is reported, not fatal
  "$PY" bench/run.py "$@" || echo "!! configuration failed: $*"
}

# E1 (T25): saturation. BTCUSDT + ETHUSDT, a quiet day (2026-11-01, 650,656 trades) and the
# busiest day of the dataset (2026-08-21, 4,621,372 trades); full day, 4 partitions,
# local[*]; replay speed increased until the job cannot keep up; one run per day with the
# original cap (50,000 offsets per 5 s trigger). E1_DAYS, E1_SPEEDS and E1_ORIGINAL=0 restrict
# the grid (to resume an interrupted series).
e1() {
  for day in ${E1_DAYS:-2026-11-01 2026-08-21}; do
    for speed in ${E1_SPEEDS:-100 500 1000 2000 5000 max}; do
      bench_run --experiment e1_saturation --symbols BTCUSDT ETHUSDT --start "$day" \
        --speed "$speed" --partitions 4 "${LIFTED[@]}" --repetitions "$REPS" --notes "lifted cap"
    done
    if [ "${E1_ORIGINAL:-1}" = "1" ]; then
      bench_run --experiment e1_saturation --symbols BTCUSDT ETHUSDT --start "$day" \
        --speed max --partitions 4 --trigger "5 seconds" --max-offsets 50000 \
        --repetitions "$REPS" --notes "original cap"
    fi
  done
}

# E2 (T26): scaling with Spark cores. 8 symbols of 2026-11-01, max speed, 8 partitions,
# 8 shuffle partitions for every core count (the stateful stage can use up to 8 tasks).
e2() {
  for cores in 1 2 4 8; do
    bench_run --experiment e2_cores --symbols "${EIGHT[@]}" --start 2026-11-01 \
      --speed max --partitions 8 --cores "$cores" --shuffle-partitions 8 "${LIFTED[@]}" \
      --repetitions "$REPS"
  done
}

# E2b (T26b): scaling with topic partitions, all 8 cores.
e2b() {
  for partitions in 1 2 4 8; do
    bench_run --experiment e2b_partitions --symbols "${EIGHT[@]}" --start 2026-11-01 \
      --speed max --partitions "$partitions" --cores 8 --shuffle-partitions 8 "${LIFTED[@]}" \
      --repetitions "$REPS"
  done
}

# E3 (T27): freshness vs completeness. Busy day, first 10 minutes of market at x10, 10 % of
# the trades sent up to 20 s (event time) late, seeded; grid watermark x trigger. The lost
# share is measured on the trades older than the last minute (bench/run.py).
e3() {
  for trigger in "1 second" "5 seconds"; do
    for watermark in "0 seconds" "2 seconds" "10 seconds" "30 seconds"; do
      bench_run --experiment e3_watermark --symbols BTCUSDT ETHUSDT --start 2026-08-21 \
        --minutes 10 --speed 10 --partitions 4 --trigger "$trigger" --watermark "$watermark" \
        --max-offsets 500000 --disorder-fraction 0.1 --disorder-max-ms 20000 \
        --repetitions "$REPS"
    done
  done
}

# E4 (T28): Spark batch vs DuckDB on 1 day, 1 week, 1 month and 3 months of BTCUSDT +
# ETHUSDT (all ending on 2026-11-01), 8 cores / 8 threads, both window sizes.
e4() {
  "$PY" bench/batch_run.py --experiment e4_batch --symbols BTCUSDT ETHUSDT --end 2026-11-01 \
    --days 1 7 31 93 --cores 8 --repetitions "$REPS"
}

[ $# -gt 0 ] || { echo "usage: $0 e1|e2|e2b|e3|e4 ..."; exit 2; }
for experiment in "$@"; do
  "$experiment"
done

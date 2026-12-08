#!/bin/sh
# Runs inside the ums-golden image (cwd /opt/ums) under a frozen libfaketime clock.
#   container-run.sh capture  - bin/ums.sh gen-samples, snapshot data/input to data/golden-input, then run
#   container-run.sh run      - process whatever is in data/input (golden input copied in by a runner)
#
# GM_FAKETIME  frozen wall clock, local time in $TZ        (default "2025-06-15 10:00:00", TZ Asia/Singapore)
# GM_MODE      serial     - one run-once per stream, in GM_STREAMS order (deterministic; default)
#              concurrent - a single run-once, streams in parallel exactly as production runs them.
#                           Output is NOT reproducible: the shared DateUtil formatter races (UMS-433 /
#                           RA-2025-007), so it is for observation only, never for capturing goldens.
# GM_STREAMS   stream order for serial mode
set -e
cd "${UMS_HOME:-/opt/ums}"

: "${GM_FAKETIME:=2025-06-15 10:00:00}"
: "${GM_MODE:=serial}"
: "${GM_STREAMS:=MSC_SG,MSC_ID,PGW_SG,SMSC_SG}"

faked() {
    LD_PRELOAD=/usr/local/lib/libfaketime.so.1 FAKETIME="$GM_FAKETIME" FAKETIME_DONT_FAKE_MONOTONIC=1 "$@"
}

run() {
    case "$GM_MODE" in
      serial)
        # conf/ums.properties is the supported production override file (see README "Configuration");
        # only ums.streams is overridden, so each stream runs alone with its normal config.
        mkdir -p conf
        for s in $(printf '%s' "$GM_STREAMS" | tr ',' ' '); do
            case "$s" in *[!A-Za-z0-9_]*) echo "invalid stream name: $s" >&2; exit 2 ;; esac
            printf 'ums.streams=%s\n' "$s" > conf/ums.properties
            echo "=== run-once $s ($(faked date '+%Y-%m-%d %H:%M:%S %Z'))"
            faked bin/ums.sh run-once
        done
        rm -f conf/ums.properties
        ;;
      concurrent)
        echo "=== run-once all streams concurrently ($(faked date '+%Y-%m-%d %H:%M:%S %Z'))"
        faked bin/ums.sh run-once
        ;;
      *)
        echo "unknown GM_MODE=$GM_MODE" >&2; exit 2
        ;;
    esac
}

case "$1" in
  capture)
    rm -rf data
    faked bin/ums.sh gen-samples
    mkdir -p data/golden-input
    cp -rp data/input/. data/golden-input/
    run
    ;;
  run)
    run
    ;;
  *)
    echo "usage: $0 capture|run" >&2; exit 2
    ;;
esac
echo "=== control totals"
cat data/audit/control_totals_*.csv
echo "=== outputs"
find data/output -type f | sort

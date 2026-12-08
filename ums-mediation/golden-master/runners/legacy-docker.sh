#!/bin/sh
# Golden-master runner for the current (legacy) UMS: processes INPUT_DIR in a fresh ums-golden
# container under the same frozen clock and copies output/** and audit/* to OUTPUT_DIR.
#   usage: legacy-docker.sh INPUT_DIR OUTPUT_DIR
# Env: GM_IMAGE (default ums-golden), GM_FAKETIME, GM_MODE, GM_STREAMS (see container-run.sh).
set -e
IN=$1
OUT=$2
[ -d "$IN" ] && [ -n "$OUT" ] || { echo "usage: $0 INPUT_DIR OUTPUT_DIR" >&2; exit 2; }
IMAGE=${GM_IMAGE:-ums-golden}
mkdir -p "$OUT"

set --
for v in GM_FAKETIME GM_MODE GM_STREAMS; do
    eval "val=\${$v-}"
    [ -n "$val" ] && set -- "$@" -e "$v=$val"
done
cid=$(docker create "$@" "$IMAGE" sh golden-master/container-run.sh run)
trap 'docker rm -f "$cid" >/dev/null 2>&1' EXIT
docker cp "$IN/." "$cid:/opt/ums/data/input/"
docker start -a "$cid"
docker cp "$cid:/opt/ums/data/output" "$OUT/output"
docker cp "$cid:/opt/ums/data/audit" "$OUT/audit"

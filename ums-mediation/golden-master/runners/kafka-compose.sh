#!/bin/sh
# Golden-master runner for UMS with the decode stage in decoder-svc: starts Kafka + decoder-svc from
# ../../docker-compose.yml, then processes INPUT_DIR in a fresh ums-golden container (same frozen
# clock as legacy-docker.sh) with ums.decode.mode=kafka, and copies output/** and audit/* to OUTPUT_DIR.
#   usage: kafka-compose.sh INPUT_DIR OUTPUT_DIR
#   e.g.   golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh
# Env: GM_IMAGE (default ums-golden), GM_FAKETIME, GM_MODE, GM_STREAMS (see container-run.sh),
#      GM_COMPOSE_PROJECT (default ums-gm), GM_COMPOSE_BUILD (1 = rebuild decoder-svc, default 1),
#      GM_KEEP (1 = leave the compose stack running), plus the docker-compose.yml image overrides.
# decoder-svc's log is written next to OUTPUT_DIR (OUTPUT_DIR.decoder-svc.log).
set -e
IN=$1
OUT=$2
[ -d "$IN" ] && [ -n "$OUT" ] || { echo "usage: $0 INPUT_DIR OUTPUT_DIR" >&2; exit 2; }
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
IMAGE=${GM_IMAGE:-ums-golden}
PROJECT=${GM_COMPOSE_PROJECT:-ums-gm}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)

compose() { docker compose -f "$ROOT/docker-compose.yml" -p "$PROJECT" "$@"; }

cid=
cleanup() {
    [ -n "$cid" ] && docker rm -f "$cid" >/dev/null 2>&1
    compose logs --no-color decoder-svc > "$OUT.decoder-svc.log" 2>&1 || true
    compose logs --no-color billcore-udr-adapter > "$OUT.billcore-udr-adapter.log" 2>&1 || true
    [ "${GM_KEEP:-0}" = 1 ] || compose down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

compose down -v --remove-orphans >/dev/null 2>&1 || true
if [ "${GM_COMPOSE_BUILD:-1}" = 1 ]; then
    compose build decoder-svc billcore-udr-adapter
fi
compose up -d --wait kafka
compose up -d decoder-svc billcore-udr-adapter

echo "=== waiting for decoder-svc and billcore-udr-adapter to create Kafka topics"
i=0
until [ "$(compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null \
          | grep -cxE 'usage\.(raw|rejected|files|billing|billing\.files|billcore\.files)')" = 6 ]; do
    i=$((i + 1))
    [ $i -le 60 ] || { echo "services did not create their topics" >&2; compose logs decoder-svc billcore-udr-adapter >&2; exit 2; }
    sleep 2
done

set -- -e UMS_DECODE_MODE=kafka -e UMS_DECODE_INBOX=/var/ums/decoder-inbox -e UMS_BILLING_MODE=kafka -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092
for v in GM_FAKETIME GM_MODE GM_STREAMS; do
    eval "val=\${$v-}"
    [ -n "$val" ] && set -- "$@" -e "$v=$val"
done
cid=$(docker create --network "${PROJECT}_default" \
      -v "${PROJECT}_decoder-inbox:/var/ums/decoder-inbox" \
      -v "${PROJECT}_billcore-output:/opt/ums/data/output/billing" "$@" \
      "$IMAGE" sh golden-master/container-run.sh run)
docker cp "$IN/." "$cid:/opt/ums/data/input/"
docker start -a "$cid"
docker cp "$cid:/opt/ums/data/output" "$OUT/output"
mkdir -p "$OUT/output/billing"
docker cp "$cid:/opt/ums/data/output/billing/." "$OUT/output/billing/"
docker cp "$cid:/opt/ums/data/audit" "$OUT/audit"

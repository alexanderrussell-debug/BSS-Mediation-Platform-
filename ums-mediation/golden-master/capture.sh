#!/bin/sh
# Re-captures the golden master: builds the ums-golden image, runs
#   bin/ums.sh gen-samples && bin/ums.sh run-once
# under a frozen clock (GM_FAKETIME, default "2025-06-15 10:00:00" Asia/Singapore) and replaces
# golden/{input,output,audit} with the result.
#
#   golden-master/capture.sh [--no-build] [--verify N]
#     --no-build  reuse an existing ums-golden image
#     --verify N  afterwards re-run the golden input N times through runners/legacy-docker.sh and
#                 require GoldenDiff to report IDENTICAL every time (reproducibility check)
#
# Env: GM_IMAGE (ums-golden), GM_BUILD_IMAGE / GM_RUNTIME_IMAGE (base image overrides, e.g.
# mirror.gcr.io/library/maven:3.9-eclipse-temurin-21), GM_MAVEN_MIRROR (Maven Central mirror URL),
# GM_FAKETIME, GM_MODE (serial only for goldens), GM_STREAMS.
set -e
HERE=$(cd "$(dirname "$0")" && pwd)
MODULE=$(dirname "$HERE")
GOLDEN=$HERE/golden
IMAGE=${GM_IMAGE:-ums-golden}
BUILD=1
VERIFY=0
while [ $# -gt 0 ]; do
    case "$1" in
      --no-build) BUILD=0 ;;
      --verify) VERIFY=$2; shift ;;
      *) sed -n '2,16p' "$0"; exit 2 ;;
    esac
    shift
done
[ "${GM_MODE:-serial}" = serial ] || { echo "goldens must be captured with GM_MODE=serial (concurrent output races, UMS-433)" >&2; exit 2; }

if [ $BUILD = 1 ]; then
    set --
    [ -n "$GM_BUILD_IMAGE" ] && set -- "$@" --build-arg "BUILD_IMAGE=$GM_BUILD_IMAGE"
    [ -n "$GM_RUNTIME_IMAGE" ] && set -- "$@" --build-arg "RUNTIME_IMAGE=$GM_RUNTIME_IMAGE"
    [ -n "$GM_MAVEN_MIRROR" ] && set -- "$@" --build-arg "MAVEN_MIRROR=$GM_MAVEN_MIRROR"
    docker build "$@" -f "$HERE/Dockerfile.golden" -t "$IMAGE" "$(dirname "$MODULE")"
fi

set --
for v in GM_FAKETIME GM_STREAMS; do
    eval "val=\${$v-}"
    [ -n "$val" ] && set -- "$@" -e "$v=$val"
done
cid=$(docker create "$@" "$IMAGE" sh golden-master/container-run.sh capture)
trap 'docker rm -f "$cid" >/dev/null 2>&1' EXIT
docker start -a "$cid"

rm -rf "$GOLDEN"
mkdir -p "$GOLDEN"
docker cp "$cid:/opt/ums/data/golden-input" "$GOLDEN/input"
docker cp "$cid:/opt/ums/data/output" "$GOLDEN/output"
mkdir -p "$GOLDEN/audit"
docker cp "$cid:/opt/ums/data/audit/." "$GOLDEN/audit/"
find "$GOLDEN/audit" -type f ! -name 'control_totals_*.csv' -delete

faketime=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$cid" | sed -n 's/^GM_FAKETIME=//p')
tz=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$cid" | sed -n 's/^TZ=//p')
java=$(docker run --rm --entrypoint sh "$IMAGE" -c '$JAVA_HOME/bin/java -version 2>&1 | head -1')
{
    echo "# UMS golden master - written by capture.sh. GoldenDiff ignores this file."
    commit=$(git -C "$MODULE" rev-parse HEAD 2>/dev/null || echo unknown)
    if [ $BUILD = 1 ]; then echo "source_commit=$commit"; else echo "source_commit=unknown (--no-build reused image; checkout was $commit)"; fi
    echo "image_id=$(docker image inspect -f '{{.Id}}' "$IMAGE")"
    echo "faketime=$faketime"
    echo "tz=$tz"
    echo "mode=serial"
    echo "streams=${GM_STREAMS:-MSC_SG,MSC_ID,PGW_SG,SMSC_SG}"
    echo "runtime_java=$java"
    echo "# sha256 of every golden file"
    (cd "$GOLDEN" && find input output audit -type f | LC_ALL=C sort | xargs sha256sum)
} > "$GOLDEN/MANIFEST.txt"
echo "golden master written to $GOLDEN ($(find "$GOLDEN" -type f | wc -l) files)"

i=1
while [ "$i" -le "$VERIFY" ]; do
    echo "=== verify $i/$VERIFY"
    "$HERE/compare.sh" --work "$MODULE/target/golden-verify-$i"
    i=$((i + 1))
done

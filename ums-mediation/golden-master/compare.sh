#!/bin/sh
# Re-runs the golden input through an implementation under test and diffs its outputs against
# golden/ field by field (GoldenDiff.java).
#
#   golden-master/compare.sh [--runner CMD | --actual DIR] [--golden DIR] [--work DIR] [--max N]
#     --runner CMD  implementation under test, invoked as: CMD <inputDir> <outputDir>
#                   It must process <inputDir>/<STREAM>/* and write <outputDir>/output/{billing,dwh,
#                   ocs,fraud,reject}/* and <outputDir>/audit/control_totals_*.csv. GM_FAKETIME and
#                   TZ (and GM_STREAMS) are exported so it can pin its clock the same way. Default:
#                   runners/legacy-docker.sh (today's UMS in the ums-golden image).
#     --actual DIR  skip running anything and diff an existing output tree
#     --golden DIR  golden set (default golden-master/golden)
#     --work DIR    scratch dir (default target/golden-compare)
#     --max N       print at most N differences (default 500, 0 = all)
# Exit status: 0 identical, 1 differences, 2 usage / runner error.
#
# GoldenDiff runs on the host JDK (>= 7) if javac is on PATH, otherwise inside the ums-golden image.
set -e
HERE=$(cd "$(dirname "$0")" && pwd)
MODULE=$(dirname "$HERE")
GOLDEN=$HERE/golden
WORK=$MODULE/target/golden-compare
RUNNER=
ACTUAL=
MAX=500
while [ $# -gt 0 ]; do
    case "$1" in
      --runner) RUNNER=$2; shift ;;
      --actual) ACTUAL=$2; shift ;;
      --golden) GOLDEN=$2; shift ;;
      --work) WORK=$2; shift ;;
      --max) MAX=$2; shift ;;
      *) sed -n '2,19p' "$0"; exit 2 ;;
    esac
    shift
done
case "$MAX" in ''|*[!0-9]*|??????????*) echo "--max must be an integer 0..999999999" >&2; exit 2 ;; esac
GOLDEN=$(cd "$GOLDEN" && pwd)
mkdir -p "$WORK"
WORK=$(cd "$WORK" && pwd)

manifest() { sed -n "s/^$1=//p" "$GOLDEN/MANIFEST.txt" 2>/dev/null; }
export GM_FAKETIME="${GM_FAKETIME:-$(manifest faketime)}"
export TZ="${TZ:-$(manifest tz)}"
export GM_STREAMS="${GM_STREAMS:-$(manifest streams)}"

if [ -z "$ACTUAL" ]; then
    rm -rf "$WORK/input" "$WORK/actual"
    mkdir -p "$WORK/input" "$WORK/actual"
    cp -rp "$GOLDEN/input/." "$WORK/input/"   # runners may consume / archive their input
    echo "=== runner: ${RUNNER:-$HERE/runners/legacy-docker.sh} $WORK/input $WORK/actual  (GM_FAKETIME=$GM_FAKETIME TZ=$TZ)"
    if [ -z "$RUNNER" ]; then
        sh "$HERE/runners/legacy-docker.sh" "$WORK/input" "$WORK/actual"
    else
        sh -c "$RUNNER \"\$1\" \"\$2\"" runner "$WORK/input" "$WORK/actual"
    fi || { echo "runner failed" >&2; exit 2; }
    ACTUAL=$WORK/actual
fi
ACTUAL=$(cd "$ACTUAL" && pwd)

echo "=== GoldenDiff golden=$GOLDEN actual=$ACTUAL"
set +e
if command -v javac >/dev/null 2>&1; then
    mkdir -p "$WORK/classes"
    javac -nowarn -encoding ISO-8859-1 -source 1.7 -target 1.7 -d "$WORK/classes" "$HERE/GoldenDiff.java" 2>/dev/null \
        || javac -encoding ISO-8859-1 -d "$WORK/classes" "$HERE/GoldenDiff.java" || exit 2
    java -cp "$WORK/classes" GoldenDiff --golden "$GOLDEN" --actual "$ACTUAL" --max "$MAX"
else
    docker run --rm -v "$GOLDEN:/gm/golden:ro" -v "$ACTUAL:/gm/actual:ro" --entrypoint sh "${GM_IMAGE:-ums-golden}" \
        -c '$JAVA_HOME/bin/java -cp golden-master/classes GoldenDiff --golden /gm/golden --actual /gm/actual --max '"$MAX"
fi

#!/usr/bin/env bash
# Q3 한 회차. 사용: q3-run.sh <결과디렉토리> <E0|E1>
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=$1; MODE=$2
K="docker exec kexp-q3-kafka /opt/kafka/bin"
TOPIC="q3-$(echo $MODE | tr A-Z a-z)-$(date +%H%M%S)-$RANDOM"
mkdir -p "$OUT"
[ "$(docker inspect -f '{{.State.Paused}}' kexp-q3-es)" = false ] || docker unpause kexp-q3-es
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null
java -Xmx512m -jar "$ROOT/build/libs/exp.jar" q3-run --topic="$TOPIC" --mode="$MODE" --out="$OUT" > "$OUT/run.log" 2>&1
docker logs --since 30m kexp-q3-connect 2>&1 | grep -E "$TOPIC|ERROR|WARN" | grep -v "Reflections" | tail -400 > "$OUT/connect-excerpt.log" || true
curl -s -XDELETE "localhost:9200/$TOPIC" >/dev/null || true
$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$TOPIC" >/dev/null || true
tail -1 "$OUT/run.log"

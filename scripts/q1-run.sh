#!/usr/bin/env bash
# Q1 한 회차. 사용: q1-run.sh <결과디렉토리> <파티션> <concurrency> <버퍼상한(0=없음)> <블록ms> [mark]
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=$1; P=$2; CONC=$3; CAP=$4; BLOCK=$5; MARK=${6:-}
JAR=$ROOT/build/libs/exp.jar
K="docker exec kexp-q1-kafka /opt/kafka/bin"
TOPIC="q1-$(date +%H%M%S)-$RANDOM"
mkdir -p "$OUT"
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$TOPIC" --partitions "$P" --replication-factor 1 >/dev/null
java -Xmx2g -XX:+UseG1GC -jar "$JAR" q1-app --spring.kafka.bootstrap-servers=localhost:9092 \
  --q1.topic="$TOPIC" --q1.partitions="$P" --q1.concurrency="$CONC" --q1.buffer-cap="$CAP" --q1.out="$OUT" \
  > "$OUT/app.log" 2>&1 &
APP=$!
for i in $(seq 1 60); do [ -f "$OUT/ready" ] && break; sleep 1; done
if [ -n "$MARK" ]; then EXTRA="--mark=true"; else EXTRA="--block-ms=$BLOCK"; fi
java -Xmx256m -jar "$JAR" q1-producer --topic="$TOPIC" --partitions="$P" $EXTRA > "$OUT/producer.log" 2>&1 &
PROD=$!
# 결과가 나오거나 앱이 끝날 때까지
while kill -0 $APP 2>/dev/null; do sleep 2; done
kill $PROD 2>/dev/null || true; wait $PROD 2>/dev/null || true
$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$TOPIC" >/dev/null || true
echo "$TOPIC" > "$OUT/topic"
[ -f "$OUT/result.json" ] && echo "done $OUT" || { echo "NO RESULT $OUT"; exit 1; }

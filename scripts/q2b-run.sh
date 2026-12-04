#!/usr/bin/env bash
# Q2b 한 회차. 사용: q2b-run.sh <결과디렉토리> <K0|K1|K2>
# 시드 3,000건 → 컨슈머 기동 → 파티션 배정 30초 뒤 SIGKILL → 재기동(유휴 10초면 종료) → 검증
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=$1; MODE=$2
JAR=$ROOT/build/libs/exp.jar
K="docker exec kexp-q2b-kafka /opt/kafka/bin"
TOPIC="q2b-$MODE-$(date +%H%M%S)-$RANDOM"
mkdir -p "$OUT"
log() { echo "$(perl -MTime::HiRes=time -e 'printf "%d", time*1000'),$1" >> "$OUT/script-events.csv"; }
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null
java -jar "$JAR" q2b-seed --topic="$TOPIC" --n=3000 > "$OUT/seed.log" 2>&1
APPARGS="--spring.kafka.bootstrap-servers=localhost:9092 --q2b.topic=$TOPIC --q2b.mode=$MODE --q2b.out=$OUT"
java -Xmx512m -jar "$JAR" q2b-app $APPARGS > "$OUT/app-1.log" 2>&1 &
APP=$!
for i in $(seq 1 60); do ls "$OUT"/ready-* >/dev/null 2>&1 && break; sleep 0.5; done
log "assigned pid=$APP"
sleep 30
kill -KILL $APP; log "sigkill pid=$APP"
wait $APP 2>/dev/null || true
sleep 2
log "restart"
java -Xmx512m -jar "$JAR" q2b-app $APPARGS --q2b.exit-when-idle=true > "$OUT/app-2.log" 2>&1
log "restart-exit"
java -jar "$JAR" q2b-verify --out="$OUT" --n=3000 | tail -1
$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$TOPIC" >/dev/null || true

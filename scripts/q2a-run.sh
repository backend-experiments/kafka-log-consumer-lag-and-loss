#!/usr/bin/env bash
# Q2a 한 회차. 사용: q2a-run.sh <결과디렉토리> <acks> <idempotence> [--cost=true]
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=$1; ACKS=$2; IDEM=$3; EXTRA=${4:-}
K="docker exec kexp-q2a-broker-1 /opt/kafka/bin"
BS=kexp-q2a-broker-1:19091
TOPIC="q2a-$(date +%H%M%S)-$RANDOM"
mkdir -p "$OUT"
# 모든 브로커가 떠 있는지
for c in kexp-q2a-broker-1 kexp-q2a-broker-2 kexp-q2a-broker-3; do
  [ "$(docker inspect -f '{{.State.Running}}' $c)" = true ] || docker start $c >/dev/null
done
sleep 3
$K/kafka-topics.sh --bootstrap-server $BS --create --topic "$TOPIC" --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2 --config unclean.leader.election.enable=false >/dev/null
if [ -n "$EXTRA" ]; then
  $K/kafka-topics.sh --bootstrap-server $BS --create --topic "$TOPIC-probe" --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 >/dev/null
fi
$K/kafka-topics.sh --bootstrap-server $BS --describe --topic "$TOPIC" > "$OUT/topic-before.txt"
java -Xmx1g -jar "$ROOT/build/libs/exp.jar" q2a-run --topic="$TOPIC" --acks="$ACKS" --idempotence="$IDEM" --out="$OUT" $EXTRA > "$OUT/run.log" 2>&1
$K/kafka-topics.sh --bootstrap-server $BS --describe --topic "$TOPIC" > "$OUT/topic-after.txt" || true
$K/kafka-topics.sh --bootstrap-server $BS --delete --topic "$TOPIC" >/dev/null || true
[ -n "$EXTRA" ] && $K/kafka-topics.sh --bootstrap-server $BS --delete --topic "$TOPIC-probe" >/dev/null || true
tail -1 "$OUT/run.log"

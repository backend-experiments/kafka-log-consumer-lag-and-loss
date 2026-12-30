#!/usr/bin/env bash
# 질문 2 한 회차. 사용: q2-run.sh <회차 이름> <fault none|es-stop|connect-kill> <retries default|숫자> <id tpo|auto>
# 전제: compose --profile q2 가 떠 있다. 멈춤 조건에 걸리면 회차를 멈추고 3 으로 끝난다.
set -uo pipefail
export PATH="$HOME/.rd/bin:$PATH"
ROOT=$(cd "$(dirname "$0")/.." && pwd)
NAME=$1; FAULT=$2; RETRIES=$3; ID=$4
OUT=$ROOT/runs/q2/$NAME
KT="docker exec kexp-kafka /opt/kafka/bin"
TOPIC="q2-$NAME-$(date +%H%M%S)"
mkdir -p "$OUT"
python3 -I "$ROOT/scripts/watch.py" "$OUT" & WATCH=$!
$KT/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null
AT=30; [ "$FAULT" = connect-kill ] && AT=60
java -Xmx512m -jar "$ROOT/build/libs/exp.jar" q2-run --topic="$TOPIC" --fault="$FAULT" --retries="$RETRIES" --id="$ID" \
  --at-s=$AT --stop-s=30 --watch-s=300 --out="$OUT" > "$OUT/run.log" 2>&1 & RUN=$!
RC=0
while kill -0 $RUN 2>/dev/null; do
  if [ -f "$OUT/ABORT" ]; then kill $RUN; RC=3; break; fi
  sleep 2
done
wait $RUN 2>/dev/null
docker logs --since 40m kexp-connect 2>&1 | grep -E "$TOPIC|ERROR|WARN|Stopping|Starting" | grep -v Reflections | tail -400 > "$OUT/connect-excerpt.log"
docker inspect -f '{{.RestartCount}} {{.State.StartedAt}}' kexp-connect > "$OUT/connect-inspect.txt"
[ "$(docker inspect -f '{{.State.Running}}' kexp-es)" = true ] || docker start kexp-es >/dev/null
curl -s -XDELETE "localhost:9200/$TOPIC" >/dev/null
curl -s -XDELETE "localhost:8083/connectors/es-sink-$TOPIC" >/dev/null
$KT/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$TOPIC" >/dev/null 2>&1
touch "$OUT/stop"; wait $WATCH 2>/dev/null
tail -1 "$OUT/run.log"
exit $RC

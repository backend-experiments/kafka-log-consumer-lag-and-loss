#!/usr/bin/env bash
# 질문 1 한 회차를 세 단계로 나눈다. 파드 생성 · 삭제(kubectl 쓰기)는 이 스크립트가 하지 않고 단계 사이에 사람 · 에이전트가 단독으로 실행한다.
#   q1-run.sh prep    <회차> <구성 unbounded|c1|c2|c3>   → 토픽 생성, runs/q1/<회차>/pod.yaml 작성
#   (kubectl --context rancher-desktop apply -f runs/q1/<회차>/pod.yaml)
#   q1-run.sh measure <회차> <종류 mark|check60k|main> → 무부하 30초, 발행, 관측, 스냅숏. 멈춤 조건이면 3
#   (kubectl --context rancher-desktop -n kexp delete pod kexp-consumer)
#   q1-run.sh finish  <회차>                          → 토픽 삭제, VM 기록 회수, 집계
set -uo pipefail
export PATH="$HOME/.rd/bin:$PATH"
ROOT=$(cd "$(dirname "$0")/.." && pwd)
STEP=$1; NAME=$2
OUT=$ROOT/runs/${KEXP_RUNS_DIR:-q1}/$NAME; VMD=/tmp/kexp-runs/$NAME
KC="kubectl --context rancher-desktop -n kexp"
KT="docker exec kexp-kafka /opt/kafka/bin"
JAR=$ROOT/build/libs/exp.jar
ev() { echo "$(python3 -c 'import time;print(int(time.time()*1000))'),$1" >> "$OUT/events.csv"; }
LIVE_S=${KEXP_LIVE_S:-60}

case "$STEP" in
prep)
  CFG=$3; mkdir -p "$OUT"; TOPIC="q1-$NAME-$(date +%H%M%S)"; echo "$TOPIC" > "$OUT/topic"
  echo "epoch_ms,event" > "$OUT/events.csv"; ev "prep cfg=$CFG topic=$TOPIC"
  $KT/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null
  rdctl shell sudo mkdir -p "$VMD"
  "$ROOT/scripts/consumer-pod.sh" "$CFG" "$NAME" "$TOPIC" > "$OUT/pod.yaml"
  echo "$OUT/pod.yaml" ;;
measure)
  KIND=$3; TOPIC=$(cat "$OUT/topic")
  case "$KIND" in
    mark)     PARGS="--mark=true --mark-window-ms=60000 --backlog=0 --live-s=$LIVE_S" ;;
    check60k) PARGS="--backlog=60000 --live-s=$LIVE_S" ;;
    main)     PARGS="--backlog=640000 --live-s=$LIVE_S" ;;
  esac
  ev "measure kind=$KIND live_s=$LIVE_S"
  rm -f "$OUT/stop"
  python3 -I "$ROOT/scripts/watch.py" "$OUT" & WATCH=$!
  stopall() { touch "$OUT/stop"; rdctl shell sudo touch "$VMD/stop" 2>/dev/null; [ -n "${PROD:-}" ] && kill "$PROD" 2>/dev/null; [ -n "${K6:-}" ] && kill "$K6" 2>/dev/null; wait 2>/dev/null; }
  aborted() { [ -f "$OUT/ABORT" ]; }
  $KC wait --for=condition=Ready pod/kexp-consumer --timeout=90s >/dev/null || { ev "pod not ready"; stopall; exit 1; }
  for i in $(seq 1 60); do rdctl shell sh -c "ls $VMD/*/status.csv" >/dev/null 2>&1 && break; sleep 1; done
  sleep 5
  CU=$($KC get pod kexp-consumer -o jsonpath='{.metadata.uid}'); NU=$($KC get pod kexp-neighbor -o jsonpath='{.metadata.uid}')
  # 이전 시도가 남긴 stop 파일이 있으면 수집기가 바로 끝나므로 시작 전에 지운다.
  rm -f "$OUT/stop"; rdctl shell sudo rm -f "$VMD/stop"
  rdctl shell sudo sh -c "nohup sh $ROOT/scripts/vm-sampler.sh $VMD/cgroup.csv $CU $NU >/dev/null 2>&1 &"
  BL=$(echo "$PARGS" | sed -E 's/.*--backlog=([0-9]+).*/\1/')
  DUR=$((30 + BL / 10000 + LIVE_S + 40))
  k6 run -q --no-summary -e TARGET=http://localhost:30080/work -e RATE=50 -e DURATION=${DUR}s \
    --out csv="$OUT/k6.csv" "$ROOT/scripts/neighbor-load.js" > "$OUT/k6.log" 2>&1 & K6=$!
  ev baseline_start; sleep 30
  aborted && { stopall; exit 3; }
  ev producer_start
  java -Xmx256m -jar "$JAR" producer --topic="$TOPIC" $PARGS --out="$OUT/producer.json" > "$OUT/producer.log" 2>&1 & PROD=$!
  while kill -0 $PROD 2>/dev/null; do aborted && { stopall; exit 3; }; sleep 2; done
  PROD=; ev producer_end
  for i in $(seq 1 15); do aborted && { stopall; exit 3; }; sleep 2; done
  ev snapshot
  $KT/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$TOPIC-g" > "$OUT/group.txt" 2>&1
  $KT/kafka-run-class.sh org.apache.kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 --topic "$TOPIC" > "$OUT/end-offset.txt" 2>&1
  $KC get pod kexp-consumer -o json > "$OUT/pod-final.json" 2>&1
  $KC get pod kexp-neighbor -o json > "$OUT/neighbor-final.json" 2>&1
  $KC get events -o json > "$OUT/k8s-events.json" 2>&1
  kubectl --context rancher-desktop get node lima-rancher-desktop -o json > "$OUT/node-final.json" 2>&1
  $KC logs kexp-consumer > "$OUT/consumer-current.log" 2>&1
  $KC logs kexp-consumer --previous > "$OUT/consumer-previous.log" 2>&1
  stopall; ev measured ;;
finish)
  TOPIC=$(cat "$OUT/topic")
  $KT/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$TOPIC" >/dev/null 2>&1
  rdctl shell sudo tar -C /tmp/kexp-runs -cf - "$NAME" | tar -C "$OUT" -xf - && rm -rf "$OUT/vm" && mv "$OUT/$NAME" "$OUT/vm"
  rdctl shell sudo rm -rf "$VMD"
  ev finished
  python3 -I "$ROOT/scripts/analyze_q1.py" "$OUT"
  # 원자료 정리: k6 원자료는 gzip, 노드 JSON 에서 이미지 목록(실험 밖 이미지 이름)과 기기 식별자를 제거한다.
  gzip -f "$OUT/k6.csv"
  python3 -I -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p)); s=d.get("status",{}); s.pop("images",None); [s.get("nodeInfo",{}).pop(k,None) for k in ("machineID","systemUUID","bootID")]; a=d.get("metadata",{}).get("annotations",{}); k="flannel.alpha.coreos.com/backend-data"; b=json.loads(a.get(k) or "{}"); b.pop("VtepMAC",None); a.update({k:json.dumps(b,separators=(",",":"))} if k in a else {}); json.dump(d,open(p,"w"),indent=1)' "$OUT/node-final.json" ;;
esac

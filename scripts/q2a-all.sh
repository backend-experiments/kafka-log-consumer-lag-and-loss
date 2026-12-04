#!/usr/bin/env bash
# Q2a 전체: 비교군 넷 × 5회(회차 번호마다 넷을 돌아가며) + 대가 확인 1회. 클러스터는 이 질문 동안만 띄운다.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
R=$ROOT/docs/results/q2a/runs
mkdir -p "$R"
docker compose -f "$ROOT/infra/q2a/compose.yaml" up -d
for i in $(seq 1 60); do
  docker exec kexp-q2a-broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kexp-q2a-broker-1:19091 2>/dev/null | grep -c 'kexp-q2a-broker' | grep -q 3 && break
  sleep 2
done
for rep in 1 2 3 4 5; do
  "$ROOT/scripts/q2a-run.sh" "$R/P0-r$rep" 0 false
  "$ROOT/scripts/q2a-run.sh" "$R/P1-r$rep" 1 false
  "$ROOT/scripts/q2a-run.sh" "$R/P2-r$rep" all true
  "$ROOT/scripts/q2a-run.sh" "$R/P3-r$rep" all false
done
"$ROOT/scripts/q2a-run.sh" "$R/P2-cost" all true --cost=true
echo Q2A-ALL-DONE

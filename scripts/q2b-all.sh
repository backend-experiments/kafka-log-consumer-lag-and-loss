#!/usr/bin/env bash
# Q2b 전체 9회. 같은 회차 번호의 K0 · K1 · K2 를 서로 다른 토픽 · 그룹으로 동시에 돈다.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
R=$ROOT/docs/results/q2b/runs
mkdir -p "$R"
for rep in 1 2 3; do
  for m in K0 K1 K2; do "$ROOT/scripts/q2b-run.sh" "$R/$m-r$rep" $m > "$R/$m-r$rep.out" 2>&1 & done
  wait
  for m in K0 K1 K2; do echo "$m-r$rep $(tail -1 "$R/$m-r$rep.out")"; done
done
echo Q2B-ALL-DONE

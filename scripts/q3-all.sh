#!/usr/bin/env bash
# Q3 전체 6회. 회차 번호마다 E0 → E1.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
R=$ROOT/docs/results/q3/runs
mkdir -p "$R"
for rep in 1 2 3; do
  for m in E0 E1; do echo "$m-r$rep $("$ROOT/scripts/q3-run.sh" "$R/$m-r$rep" $m)"; done
done
echo Q3-ALL-DONE

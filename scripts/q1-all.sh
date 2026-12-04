#!/usr/bin/env bash
# Q1 전체 14회. 칸마다 2회, 순서는 칸을 섞어 돈다.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
R=$ROOT/docs/results/q1/runs
mkdir -p "$R"
for rep in 1 2; do
  "$ROOT/scripts/q1-run.sh" "$R/base-r$rep" 1 1 0 0 mark
  "$ROOT/scripts/q1-run.sh" "$R/A-30-r$rep" 1 1 0 30000
  "$ROOT/scripts/q1-run.sh" "$R/A-60-r$rep" 1 1 0 60000
  "$ROOT/scripts/q1-run.sh" "$R/A-120-r$rep" 1 1 0 120000
  "$ROOT/scripts/q1-run.sh" "$R/B-120-r$rep" 3 3 0 120000
  "$ROOT/scripts/q1-run.sh" "$R/Bp-120-r$rep" 3 1 0 120000
  "$ROOT/scripts/q1-run.sh" "$R/C-120-r$rep" 1 1 10000 120000
done
echo Q1-ALL-DONE

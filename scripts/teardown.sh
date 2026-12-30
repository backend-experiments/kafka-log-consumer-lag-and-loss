#!/usr/bin/env bash
# 실험 자원 철거와 잔여 확인. kubelet 예약 설정(/etc/rancher/k3s/config.yaml)은 남긴다.
export PATH="$HOME/.rd/bin:$PATH"
ROOT=$(cd "$(dirname "$0")/.." && pwd)
kubectl --context rancher-desktop delete namespace kexp --wait=true --timeout=120s 2>&1 | tail -1
docker compose -f "$ROOT/infra/compose.yaml" --profile q2 down -v 2>&1 | tail -1
rdctl shell sudo rm -rf /tmp/kexp-runs
echo "--- 잔여"
echo "namespace kexp: $(kubectl --context rancher-desktop get namespace kexp --no-headers 2>/dev/null | wc -l | tr -d ' ')"
echo "kexp containers: $(docker ps -a --filter name=kexp- --format '{{.Names}}' | wc -l | tr -d ' ')"
echo "kexp volumes: $(docker volume ls --filter name=kexp --format '{{.Name}}' | wc -l | tr -d ' ')"
echo "vm run dir: $(rdctl shell sh -c 'ls -d /tmp/kexp-runs 2>/dev/null | wc -l')"

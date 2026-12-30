#!/bin/sh
# VM 안에서 1초마다 메모리 지표를 남긴다. 사용: vm-sampler.sh <출력 csv> <소비자 파드 uid> <이웃 파드 uid>
# 같은 디렉토리에 stop 파일이 생기면 끝낸다.
OUT=$1; CU=$2; NU=$3; D=$(dirname "$OUT")
K=/sys/fs/cgroup/kubepods
pod() { for d in $K/pod$1 $K/burstable/pod$1 $K/besteffort/pod$1; do [ -d "$d" ] && { echo "$d"; return; }; done; echo none; }
ev() { [ -f "$1/memory.events" ] && awk '$1=="oom"{o=$2}$1=="oom_kill"{k=$2}END{printf "%s,%s",o+0,k+0}' "$1/memory.events" || printf ","; }
pr() { [ -f "$1/memory.pressure" ] && awk '{split($2,a,"=");v[$1]=a[2]}END{printf "%s,%s",v["some"],v["full"]}' "$1/memory.pressure" || printf ","; }
cur() { cat "$1/memory.current" 2>/dev/null || echo; }
echo "epoch_ms,vm_mem_available_kb,kubepods_max,kubepods_current,kubepods_oom,kubepods_oom_kill,kubepods_psi_some10,kubepods_psi_full10,consumer_current,consumer_oom,consumer_oom_kill,consumer_psi_some10,consumer_psi_full10,neighbor_current,neighbor_oom,neighbor_oom_kill" > "$OUT"
while [ ! -f "$D/stop" ]; do
  C=$(pod "$CU"); N=$(pod "$NU")
  MA=$(awk '/MemAvailable/{print $2}' /proc/meminfo)
  echo "$(date +%s%3N),$MA,$(cat $K/memory.max),$(cur $K),$(ev $K),$(pr $K),$(cur $C),$(ev $C),$(pr $C),$(cur $N),$(ev $N)" >> "$OUT"
  sleep 1
done

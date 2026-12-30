"""멈춤 조건 감시 + 2초 상태 수집. 사용: python3 -I watch.py <출력 디렉토리>
<출력>/stop 파일이 생기면 끝낸다. 멈춤 조건에 걸리면 <출력>/ABORT 에 사유를 쓴다(철거는 회차 스크립트가 한다)."""
import json, os, re, subprocess, sys, time

OUT = sys.argv[1]
CTX = ["kubectl", "--context", "rancher-desktop"]
os.makedirs(OUT, exist_ok=True)
W = open(os.path.join(OUT, "watch.csv"), "a")
P = open(os.path.join(OUT, "pods.csv"), "a")
W.write("epoch_ms,host_free_pct,docker_ps_s,vm_mem_available_kb,node_ready,node_mem_pressure,stray_containers,abort\n")
P.write("epoch_ms,pod,phase,reason,ready,restarts,state,state_reason,exit_code,last_reason,last_exit_code,last_finished\n")


def sh(cmd, timeout=10):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return r.stdout
    except subprocess.TimeoutExpired:
        return None


def abort(reason):
    with open(os.path.join(OUT, "ABORT"), "a") as f:
        f.write(f"{int(time.time()*1000)} {reason}\n")


while not os.path.exists(os.path.join(OUT, "stop")):
    t = int(time.time() * 1000)
    reasons = []
    m = re.search(r"free percentage: (\d+)%", sh(["memory_pressure"]) or "")
    free = int(m.group(1)) if m else -1
    if 0 <= free < 20: reasons.append(f"host_free={free}%")
    s = time.time(); names = sh(["docker", "ps", "--format", "{{.Names}}"], timeout=15); dps = time.time() - s
    if names is None or dps > 5: reasons.append(f"docker_ps={dps:.1f}s")
    stray = []
    for n in (names or "").split():
        if n.startswith("kexp-"): continue
        mm = re.match(r"k8s_[^_]+_[^_]+_([^_]+)_", n)
        if mm and mm.group(1) in ("kube-system", "kexp"): continue
        stray.append(n)
    if stray: reasons.append("stray=" + ";".join(stray))
    ma = sh(["rdctl", "shell", "awk", "/MemAvailable/{print $2}", "/proc/meminfo"])
    ma = int(ma.strip()) if ma and ma.strip().isdigit() else -1
    if 0 <= ma < 1024 * 1024: reasons.append(f"vm_mem_available={ma}kB")
    ready = mp = "?"
    nj = sh(CTX + ["get", "nodes", "-o", "json"])
    try:
        items = json.loads(nj)["items"]
        if len(items) != 1 or items[0]["metadata"]["name"] != "lima-rancher-desktop":
            reasons.append("context_mismatch")
        cond = {c["type"]: c["status"] for c in items[0]["status"]["conditions"]}
        ready, mp = cond.get("Ready"), cond.get("MemoryPressure")
        if ready != "True": reasons.append("node_not_ready")
    except Exception:
        reasons.append("node_query_failed")
    pj = sh(CTX + ["-n", "kexp", "get", "pods", "-o", "json"])
    try:
        for it in json.loads(pj)["items"]:
            st = it["status"]
            for cs in st.get("containerStatuses", []) or [{}]:
                state = cs.get("state", {}); last = cs.get("lastState", {}).get("terminated", {})
                k = next(iter(state), "")
                P.write(",".join(str(x) for x in [t, it["metadata"]["name"], st.get("phase"), st.get("reason", ""),
                        cs.get("ready", ""), cs.get("restartCount", ""), k, state.get(k, {}).get("reason", ""),
                        state.get(k, {}).get("exitCode", ""), last.get("reason", ""), last.get("exitCode", ""),
                        last.get("finishedAt", "")]) + "\n")
    except Exception:
        pass
    if reasons: abort(" ".join(reasons))
    W.write(f"{t},{free},{dps:.2f},{ma},{ready},{mp},{';'.join(stray)},{'|'.join(reasons)}\n")
    W.flush(); P.flush()
    time.sleep(max(0, 2 - (time.time() * 1000 - t) / 1000))

"""질문 1 회차 집계. 사용: python3 -I analyze_q1.py <회차 디렉토리>  → summary.json 을 쓰고 요약을 출력한다."""
import csv, glob, json, os, re, statistics, struct, sys
from collections import defaultdict

D = sys.argv[1]
J = lambda p: json.load(open(p)) if os.path.exists(p) else {}
ev = {}
for r in csv.DictReader(open(os.path.join(D, "events.csv"))):
    ev.setdefault(r["event"].split()[0], int(r["epoch_ms"]))
prod = J(os.path.join(D, "producer.json"))
S = prod.get("sent", 0)

# 커밋 위치 · 끝 오프셋(오프셋 0 은 LONG/MARK, LOG seq s 는 오프셋 s+1)
committed = end = None
for line in open(os.path.join(D, "group.txt")) if os.path.exists(os.path.join(D, "group.txt")) else []:
    f = line.split()
    if len(f) >= 6 and f[2] == "0":
        committed = None if f[3] == "-" else int(f[3]); end = int(f[4])
if end is None:
    m = re.search(r":0:(\d+)", open(os.path.join(D, "end-offset.txt")).read())
    end = int(m.group(1)) if m else None
ccount = max(0, (committed or 0) - 1)

# 인스턴스 장부
inst = []
for d in sorted(glob.glob(os.path.join(D, "vm", "*", "ledger.bin"))):
    first, last, drained, consumed, upd = struct.unpack(">qqqqq", open(d, "rb").read()[:40])
    res = J(os.path.join(os.path.dirname(d), "result.json"))
    inst.append(dict(dir=os.path.basename(os.path.dirname(d)), t0=res.get("t0"), first=first, lastDrained=last,
                     drained=drained, consumed=consumed, contiguous=(drained == 0 or last - first + 1 == drained),
                     maxHeap=res.get("maxHeap"), gc=res.get("gc"), result=res))
inst.sort(key=lambda x: x["t0"] or 0)
pod = J(os.path.join(D, "pod-final.json"))
cs = (pod.get("status", {}).get("containerStatuses") or [{}])[0]
alive = pod.get("status", {}).get("phase") == "Running" and "running" in cs.get("state", {})

drainedSet = set()
overlap = 0
for i in inst:
    if i["drained"] > 0:
        rng = range(i["first"], i["lastDrained"] + 1)
        overlap += sum(1 for s in rng if s in drainedSet) if len(drainedSet) < 3_000_000 else 0
        drainedSet.update(rng)
pending = set()
if alive and inst:
    a = inst[-1]
    if a["consumed"] > 0:
        pending = set(range(max(a["first"], a["lastDrained"] + 1), a["first"] + a["consumed"]))
lostSet = [s for s in range(ccount) if s not in drainedSet and s not in pending]
lag = (S - ccount) if committed is not None else S
drainedCommitted = sum(1 for s in drainedSet if s < ccount)
pendingCommitted = sum(1 for s in pending if s < ccount)
# 독립 대조: 죽은 인스턴스의 장부 버퍼(소비 − 비움) 대 다음 인스턴스 시작까지의 빈칸
gaps = []
for a, b in zip(inst, inst[1:]):
    if a["consumed"] == 0: continue
    gaps.append(dict(inst=a["dir"], ledgerBuffer=a["consumed"] - a["drained"],
                     gapToNext=b["first"] - (a["lastDrained"] + 1) if b["first"] >= 0 else None,
                     consumedEndToNext=b["first"] - (a["first"] + a["consumed"]) if b["first"] >= 0 else None))

# 이웃 1초 p99
by = defaultdict(list); fails = defaultdict(int)
if os.path.exists(os.path.join(D, "k6.csv")):
    for r in csv.DictReader(open(os.path.join(D, "k6.csv"))):
        if r["metric_name"] == "http_req_duration": by[int(r["timestamp"])].append(float(r["metric_value"]))
        if r["metric_name"] == "http_req_failed" and r["metric_value"] == "1": fails[int(r["timestamp"])] += 1
def p99(v): v = sorted(v); return v[min(len(v) - 1, int(len(v) * 0.99))]
p = {s: p99(v) for s, v in by.items() if v}
b0, b1 = ev.get("baseline_start", 0) // 1000, ev.get("producer_start", 0) // 1000
base = [p[s] for s in sorted(p) if b0 + 1 <= s < b1]
half = len(base) // 2
bmed = statistics.median(base) if base else None
var = abs(statistics.median(base[half:]) - statistics.median(base[:half])) / statistics.median(base[:half]) if half else None
c1abs = next((i["t0"] + i["result"]["c1_t_ms"] for i in inst if "c1_t_ms" in i["result"]), ev.get("producer_start"))
e0, e1 = c1abs // 1000, ev.get("producer_end", 0) // 1000
evw = [p[s] for s in sorted(p) if e0 <= s <= e1]
evFails = sum(v for s, v in fails.items() if e0 <= s <= e1)

# cgroup · 감시
cg = list(csv.DictReader(open(os.path.join(D, "vm", "cgroup.csv")))) if os.path.exists(os.path.join(D, "vm", "cgroup.csv")) else []
num = lambda r, k: float(r[k]) if r.get(k) not in (None, "", "max") else None
def mx(k): v = [num(r, k) for r in cg if num(r, k) is not None]; return max(v) if v else None
def mn(k): v = [num(r, k) for r in cg if num(r, k) is not None]; return min(v) if v else None
def delta(k): v = [num(r, k) for r in cg if num(r, k) is not None]; return (v[-1] - v[0]) if v else None
w = list(csv.DictReader(open(os.path.join(D, "watch.csv"))))
pods = list(csv.DictReader(open(os.path.join(D, "pods.csv"))))
cons = [r for r in pods if r["pod"] == "kexp-consumer"]
nb = [r for r in pods if r["pod"] == "kexp-neighbor"]
terms = sorted({(r["last_reason"], r["last_exit_code"], r["last_finished"]) for r in cons if r["last_reason"]})
terms += sorted({(r["state_reason"], r["exit_code"], "final") for r in cons if r["state"] == "terminated"})
k8sev = J(os.path.join(D, "k8s-events.json")).get("items", [])
evReasons = defaultdict(int)
for e in k8sev:
    if e.get("involvedObject", {}).get("name") in ("kexp-consumer", "kexp-neighbor") or e.get("involvedObject", {}).get("kind") == "Node":
        evReasons[e["involvedObject"]["name"] + ":" + e["reason"]] += e.get("count", 1) or 1
logs = "".join(open(os.path.join(D, f), errors="ignore").read() for f in ("consumer-current.log", "consumer-previous.log") if os.path.exists(os.path.join(D, f)))

r0 = inst[0]["result"] if inst else {}
summary = dict(
    run=os.path.basename(D), sent=S, producerAcked=prod.get("acked"), producerFailed=prod.get("failed"),
    committedOffset=committed, endOffset=end, instances=[{k: v for k, v in i.items() if k != "result"} for i in inst],
    alive=alive, drainedUnique=len(drainedSet), drainedCommitted=drainedCommitted, redrainedOverlap=overlap,
    lost=len(lostSet), remainingLag=lag, remainingAliveBufferCommitted=pendingCommitted,
    balance=dict(sent=S, sum=drainedCommitted + len(lostSet) + pendingCommitted + lag), deadInstanceCheck=gaps,
    checkpoints={k: v for k, v in r0.items() if re.match(r"c\d_|lagAtC1|bufferPeak|catchupMs|done", k)},
    perMsgHeapB=((r0["c2_heap"] - r0["c0_heap"]) / r0["c2_buffer"]) if r0.get("c2_buffer") else None,
    heapDeltaC1C0MB=((r0["c1_heap"] - r0["c0_heap"]) / 1e6) if "c1_heap" in r0 else None,
    neighbor=dict(baselineMedianP99ms=bmed, baselineHalfVariation=var, eventMaxP99ms=max(evw) if evw else None,
                  eventMedianP99ms=statistics.median(evw) if evw else None,
                  eventMaxOverBaseline=(max(evw) / bmed) if evw and bmed else None, eventFailedReqs=evFails,
                  restartsMax=max((int(r["restarts"] or 0) for r in nb), default=None)),
    consumer=dict(restartsMax=max((int(r["restarts"] or 0) for r in cons), default=None), terminations=terms,
                  podReasons=sorted({r["reason"] for r in cons if r["reason"]}), phases=sorted({r["phase"] for r in cons}),
                  oomeInLogs=logs.count("OutOfMemoryError")),
    node=dict(memoryPressureSeen=any(r["node_mem_pressure"] == "True" for r in w), notReadySeen=any(r["node_ready"] not in ("True",) for r in w)),
    cgroup=dict(kubepodsMax=mx("kubepods_max"), kubepodsPeak=mx("kubepods_current"), kubepodsOomKillDelta=delta("kubepods_oom_kill"),
                consumerPeak=mx("consumer_current"), consumerOomKillDelta=delta("consumer_oom_kill"),
                consumerPsiFull10Max=mx("consumer_psi_full10"), kubepodsPsiFull10Max=mx("kubepods_psi_full10"),
                neighborPeak=mx("neighbor_current"), vmMemAvailableMinKB=mn("vm_mem_available_kb")),
    k8sEvents=dict(evReasons),
    watch=dict(hostFreeMinPct=min((int(r["host_free_pct"]) for r in w if r["host_free_pct"] not in ("", "-1")), default=None),
               vmMemAvailableMinKB=min((int(r["vm_mem_available_kb"]) for r in w if r["vm_mem_available_kb"] not in ("", "-1")), default=None),
               dockerPsMaxS=max((float(r["docker_ps_s"]) for r in w), default=None),
               abort=open(os.path.join(D, "ABORT")).read() if os.path.exists(os.path.join(D, "ABORT")) else ""),
)
json.dump(summary, open(os.path.join(D, "summary.json"), "w"), indent=2, ensure_ascii=False, default=str)
print(json.dumps({k: summary[k] for k in ("run", "sent", "lost", "remainingLag", "balance", "consumer", "neighbor", "node", "watch")}, ensure_ascii=False, default=str))

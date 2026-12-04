"""Q2a 회차 결과를 표로 모은다. 사용: python analyze_q2a.py <docs/results/q2a>"""
import csv, json, os, sys
base = sys.argv[1]; runs = os.path.join(base, "runs")
keys = ["killedLeaderId", "attempted", "acked", "errored", "pendingAfterClose", "foundUnique",
        "ackedLost", "attemptLost", "dupKeys", "dupExtraRecords", "erroredButPresent", "isrWaitMs"]
rows = []
for d in sorted(os.listdir(runs)):
    p = os.path.join(runs, d, "result.json")
    if os.path.exists(p):
        r = json.load(open(p)); rows.append({"run": d, **{k: r[k] for k in keys}})
with open(os.path.join(base, "q2a_runs.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["run"] + keys); w.writeheader(); w.writerows(rows)
for r in rows: print(r)

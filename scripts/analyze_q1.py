"""Q1 회차 결과를 표 · 회귀 · 그래프로 모은다. 사용: python analyze_q1.py <docs/results/q1>"""
import csv, json, os, sys

base = sys.argv[1]
runs = os.path.join(base, "runs")
rows = []
for d in sorted(os.listdir(runs)):
    p = os.path.join(runs, d, "result.json")
    if not os.path.exists(p):
        continue
    r = json.load(open(p))
    cell = d.rsplit("-r", 1)[0]
    rows.append({
        "run": d, "cell": cell,
        "lag_at_c1": r.get("lagAtC1"), "max_applog_lag_in_block": r.get("maxApplogLagInBlock"),
        "c0_mb": r["c0_heap"] / 1e6, "c1_c0_mb": (r["c1_heap"] - r["c0_heap"]) / 1e6,
        "c2_c0_mb": (r["c2_heap"] - r["c0_heap"]) / 1e6, "c3_c0_mb": (r["c3_heap"] - r["c0_heap"]) / 1e6,
        "buffer_at_c2": r["c2_buffer"], "buffer_peak": r["bufferPeak"], "dropped": r["droppedTotal"],
        "catchup_ms": r.get("catchupMs"),
        "bytes_per_msg_at_c2": (r["c2_heap"] - r["c0_heap"]) / r["c2_buffer"] if r["c2_buffer"] > 0 else None,
    })
with open(os.path.join(base, "q1_runs.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)

def fit(xs, ys):
    n = len(xs); mx = sum(xs) / n; my = sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs); sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    b = sxy / sxx; a = my - b * mx
    ss_res = sum((y - (a + b * x)) ** 2 for x, y in zip(xs, ys)); ss_tot = sum((y - my) ** 2 for y in ys)
    return a, b, 1 - ss_res / ss_tot

A = [r for r in rows if r["cell"].startswith("A-")]
out = {}
if len({r["cell"] for r in A}) >= 2:
    for xname in ("buffer_at_c2", "lag_at_c1"):
        xs = [r[xname] for r in A]; ys = [r["c2_c0_mb"] * 1e6 for r in A]
        a, b, r2 = fit(xs, ys)
        out[xname] = {"intercept_bytes": a, "bytes_per_msg": b, "r2": r2, "heap_2m_msgs_mb": b * 2_000_000 / 1e6,
                      "heap_2m_msgs_gib": b * 2_000_000 / 2**30}
json.dump(out, open(os.path.join(base, "q1_fit.json"), "w"), indent=2)
print(json.dumps(out, indent=2))
for r in rows:
    print({k: (round(v, 2) if isinstance(v, float) else v) for k, v in r.items()})

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    # 한글 글꼴: 있으면 쓰고 없으면 matplotlib 기본 글꼴로 넘어간다
    matplotlib.rcParams["font.family"] = ["AppleGothic", "Apple SD Gothic Neo", "NanumGothic", "Noto Sans CJK KR", "DejaVu Sans"]
    matplotlib.rcParams["axes.unicode_minus"] = False
    fig, ax = plt.subplots(2, 1, figsize=(10, 7), sharex=True)
    names = {"A-120-r1": "출발 구성",
             "B-120-r1": "종류별 파티션 + 스레드 3",
             "Bp-120-r1": "종류별 파티션 + 스레드 1 (1회차, 느린 따라잡기)",
             "C-120-r1": "버퍼 상한 1만"}
    for d, name in names.items():
        p = os.path.join(runs, d, "timeline.csv")
        if not os.path.exists(p):
            continue
        t, lag, buf, heap = [], [], [], []
        for x in csv.DictReader(open(p)):
            t.append(int(x["t_ms"]) / 1000); lag.append(int(x["applog_lag"])); buf.append(int(x["buffer_len"]))
        st = {"C-120-r1": dict(linestyle="--", linewidth=1.2), "A-120-r1": dict(linewidth=3, alpha=0.6)}.get(d, dict(linewidth=1.5))
        ax[0].plot(t, lag, label=name, **st); ax[1].plot(t, buf, label=name, **st)
    ax[0].set_ylabel("로그 랙 (건)"); ax[1].set_ylabel("출력 버퍼 길이 (건)"); ax[1].set_xlabel("앱 시작 뒤 경과 (초)")
    ax[0].legend(); ax[1].legend(); ax[0].set_title("Q1 리스너 120초 막힘: 로그 랙과 출력 버퍼 (구성마다 1회차)")
    fig.tight_layout(); fig.savefig(os.path.join(base, "q1_timeline.png"), dpi=110)
    if A:
        fig, ax = plt.subplots(figsize=(6, 4))
        ax.scatter([r["buffer_at_c2"] for r in A], [r["c2_c0_mb"] for r in A])
        if "buffer_at_c2" in out:
            f = out["buffer_at_c2"]; xs = [0, max(r["buffer_at_c2"] for r in A)]
            ax.plot(xs, [(f["intercept_bytes"] + f["bytes_per_msg"] * x) / 1e6 for x in xs], "--",
                    label=f'{f["bytes_per_msg"]:.0f} B/msg, R2={f["r2"]:.4f}')
            ax.legend()
        ax.set_xlabel("buffer length at c2"); ax.set_ylabel("live heap c2 - c0 (MB)"); ax.set_title("Q1 A: live heap vs backlog")
        fig.tight_layout(); fig.savefig(os.path.join(base, "q1_heap_fit.png"), dpi=110)
except ImportError:
    print("matplotlib 없음: 그래프 생략")

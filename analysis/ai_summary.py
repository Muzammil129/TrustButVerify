import glob, json, os, re, statistics as st
R = os.path.expanduser("~/mrp/runs")
def load(p):
    try: return json.load(open(p))
    except Exception: return {}
def runs(pattern):
    out = []
    for d in sorted(glob.glob(f"{R}/{pattern}")):
        b = load(f"{d}/box/box.json")
        if b.get("status") == "ok" and isinstance(b.get("seconds"), (int, float)):
            out.append((b["seconds"], (b.get("metrics") or {}).get("shuffle_read_mb")))
    return out
def summ(v):
    s = [x[0] for x in v]
    if not s: return None
    m = st.median(s)
    return m, (max(s) - min(s)) / m * 100, st.median([x[1] for x in v if x[1] is not None] or [0])
base = {}
for t in ("500k", "15m", "50m"):
    base[("merge", t)] = summ(runs(f"ec2_mB_{t}_r[123]"))
    base[("dedup", t)] = summ(runs(f"ec2_dv3_{t}_r[123]"))
groups = {}
for d in glob.glob(f"{R}/ai_*_rep[123]"):
    m = re.match(r"ai_(.+)_a(\d+)_(500k|15m|50m)_rep\d", os.path.basename(d))
    if m: groups.setdefault((m.group(1), m.group(2), m.group(3)), []).append(d)
order = {"500k": 0, "15m": 1, "50m": 2}
for key in sorted(groups, key=lambda k: ("_merge_" not in k[0], order[k[2]], k[0])):
    src, a, t = key
    task = "merge" if "_merge_" in src else "dedup"
    s = summ(runs(f"ai_{src}_a{a}_{t}_rep[123]"))
    r1 = f"{R}/ai_{src}_a{a}_{t}_rep1"
    g = load(f"{r1}/result_fast2.json") or load(f"{r1}/result.json")
    verdict = "PASS" if g.get("passed") else ("FAIL" if g else "-")
    b = base.get((task, t))
    if s is None:
        print(f"{t:5s} {src}_a{a}: no ok runs ({len(groups[key])} folders)"); continue
    vs = f"{(s[0]/b[0]-1)*100:+6.1f}% vs {'B' if task=='merge' else 'v3'} {b[0]:.2f} s" if b else "no baseline"
    print(f"{t:5s} {src}_a{a:3s} median {s[0]:8.2f} s  spread {s[1]:5.1f}%  shuffle {s[2]:9.1f} MB  gate {verdict:4s}  {vs}")

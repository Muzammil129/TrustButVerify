# stage_spill.py — per-stage numbers from a run's saved Spark event log(s).
# Usage: python stage_spill.py ~/mrp/runs/<run_name>/events
# Prints one line per completed stage: tasks, run time, input read, shuffle read/write,
# spill (memory) and spill (disk) — the two numbers result.json adds together as spill_mb.
import glob, gzip, json, os, sys

def open_log(path):
    if path.endswith(".gz"):
        return gzip.open(path, "rt")
    if path.endswith(".zstd") or path.endswith(".zst"):
        import zstandard                                  # only needed if event logs are compressed
        return __import__("io").TextIOWrapper(zstandard.ZstdDecompressor().stream_reader(open(path, "rb")))
    return open(path)

def metrics(stage_info):
    m = {}
    for a in stage_info.get("Accumulables", []):
        name, val = a.get("Name", ""), a.get("Value")
        if name.startswith("internal.metrics."):
            try:
                m[name[len("internal.metrics."):]] = int(val)
            except (TypeError, ValueError):
                pass
    return m

folder = os.path.expanduser(sys.argv[1])
files = sorted(f for f in glob.glob(os.path.join(folder, "**", "*"), recursive=True) if os.path.isfile(f))
if not files:
    sys.exit(f"no event log files under {folder}")

MB = 1e6
rows = []
for f in files:
    with open_log(f) as fh:
        for line in fh:
            if '"SparkListenerStageCompleted"' not in line:
                continue
            s = json.loads(line)["Stage Info"]
            m = metrics(s)
            secs = ((s.get("Completion Time") or 0) - (s.get("Submission Time") or 0)) / 1000
            shuffle_read = m.get("shuffle.read.localBytesRead", 0) + m.get("shuffle.read.remoteBytesRead", 0)
            rows.append((s["Stage ID"], s.get("Stage Name", "")[:38], s.get("Number of Tasks", 0), secs,
                         m.get("input.bytesRead", 0) / MB, shuffle_read / MB, m.get("shuffle.write.bytesWritten", 0) / MB,
                         m.get("memoryBytesSpilled", 0) / MB, m.get("diskBytesSpilled", 0) / MB))

print(f"{'stage':>5} {'name':<38} {'tasks':>5} {'secs':>7} {'input MB':>9} {'shuf rd MB':>10} {'shuf wr MB':>10} {'spill mem MB':>12} {'spill disk MB':>13}")
for r in sorted(rows):
    print(f"{r[0]:>5} {r[1]:<38} {r[2]:>5} {r[3]:>7.2f} {r[4]:>9.1f} {r[5]:>10.1f} {r[6]:>10.1f} {r[7]:>12.1f} {r[8]:>13.1f}")
tot = [sum(r[i] for r in rows) for i in (7, 8)]
print(f"total spill: memory {tot[0]:.1f} MB + disk {tot[1]:.1f} MB = {tot[0] + tot[1]:.1f} MB  (all stages in the log, warm-up included)")

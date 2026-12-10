# check_output_sliced.py — same checks as check_output.py, run one slice of payments at a time.
# Slice = payments whose uetr starts with a given hex prefix. Every check is either
# "within one payment" (a payment never spans two slices) or a sum per day / per value,
# so slice results add up to exactly the full-data result. Medians and ratios are
# computed once at the end from the summed numbers.
# Usage: python check_output_sliced.py [prefix_len]   (1 = 16 slices, default; 2 = 256 slices)
import collections, itertools, os, glob, statistics, sys
from datetime import date
import pyarrow.dataset as ds
import pyarrow.compute as pc

OUT = "out"
PREFIX_LEN = int(sys.argv[1]) if len(sys.argv) > 1 else 1
PREFIXES = ["".join(p) for p in itertools.product("0123456789abcdef", repeat=PREFIX_LEN)]

d_data = ds.dataset(f"{OUT}/data", format="parquet", partitioning="hive")
d_pt   = ds.dataset(f"{OUT}/truth/payment_truth", format="parquet", partitioning="hive")
d_vt   = ds.dataset(f"{OUT}/truth/version_truth", format="parquet", partitioning="hive")

def load(d, prefix):
    return d.to_table(filter=pc.starts_with(pc.field("uetr"), pattern=prefix)).to_pylist()

# running totals, one per print in the original
T = collections.Counter()                     # plain integer counts
n_versions, final_status = collections.Counter(), collections.Counter()
resend, pairs = collections.Counter(), collections.Counter()
per_day = collections.Counter()               # rows per arrival day
upd = collections.defaultdict(lambda: [0, 0]) # day -> [rows, updates]
rep = collections.defaultdict(lambda: [0, 0, 0, 0])  # day -> [rows, rows in repeats, payments repeated, most rows for one payment]
dest_counts = collections.Counter()

for prefix in PREFIXES:
    data, pt, vt = load(d_data, prefix), load(d_pt, prefix), load(d_vt, prefix)
    T["data"] += len(data); T["pt"] += len(pt); T["vt"] += len(vt)

    statuses = collections.defaultdict(set)
    for r in data:
        statuses[r["uetr"]].add(r["status"])
    T["acsc_rjct"] += sum(1 for s in statuses.values() if {"ACSC", "RJCT"} <= s)

    stale_seq = {p["uetr"]: p["stale_version_seq"] for p in pt}
    by_payment = collections.defaultdict(list)
    for r in vt:
        if r["version_seq"] != stale_seq[r["uetr"]]:
            by_payment[r["uetr"]].append(r)
    for rows in by_payment.values():
        rows.sort(key=lambda r: r["version_seq"])
        for party in ("debtor_defect", "creditor_defect"):
            seq = [r[party] for r in rows]
            T["clean_broken"] += sum(1 for a, b in zip(seq, seq[1:]) if a == "CLEAN" and b != "CLEAN")

    T["missing"] += len({p["uetr"] for p in pt} - {r["uetr"] for r in data})
    n_versions.update(p["n_versions"] for p in pt)
    final_status.update(p["expected_status"] for p in pt)
    T["late"] += sum(p["late_older_version"] for p in pt)
    T["stale"] += sum(p["stale_repeat"] for p in pt)
    resend.update(p["resend"] for p in pt)
    pairs.update(p["same_status_pair"] for p in pt)

    groups = collections.defaultdict(list)
    for r in data:
        groups[(r["uetr"], r["version_seq"])].append(r)
    for rows in groups.values():
        if len(rows) > 1:
            a = {k: v for k, v in rows[0].items() if k != "arrival_date"}
            for other in rows[1:]:
                b = {k: v for k, v in other.items() if k != "arrival_date"}
                if a != b:
                    T["mismatch"] += 1

    seen = {}
    for (uetr, seq), rows in sorted(groups.items()):
        t = rows[0]["event_ts"]
        if uetr in seen and t < seen[uetr]:
            T["backwards"] += 1
        seen[uetr] = t

    keys = set(groups)
    T["winners_missing"] += sum(1 for p in pt if (p["uetr"], p["winning_version_seq"]) not in keys)

    defect = {(r["uetr"], r["version_seq"]): r for r in vt}
    for p in pt:
        first = defect[(p["uetr"], 1)]
        win = defect[(p["uetr"], p["winning_version_seq"])]
        for party in ("debtor", "creditor"):
            expected = first[f"{party}_defect"] != "CLEAN" and win[f"{party}_defect"] == "CLEAN"
            if p[f"{party}_corrected"] != expected:
                T["corrected_wrong"] += 1

    per_day.update(str(r["arrival_date"]) for r in data)

    # update ratios: "seen on an earlier day" is per payment, so it stays inside the slice
    by_day = collections.defaultdict(list)
    for r in data:
        by_day[str(r["arrival_date"])].append(r["uetr"])
    seen_u = set()
    for day in sorted(by_day):
        uetrs = by_day[day]
        upd[day][0] += len(uetrs)
        upd[day][1] += sum(1 for u in uetrs if u in seen_u)
        seen_u.update(uetrs)

    dest = {r["uetr"]: r["dest_country"] for r in data}
    dest_counts.update(dest.values())

    # same-batch repeats: per payment within a day, so it stays inside the slice
    for day in sorted(by_day):
        per_payment = collections.Counter(by_day[day])
        repeated = {u: n for u, n in per_payment.items() if n > 1}
        x = rep[day]
        x[0] += len(by_day[day]); x[1] += sum(repeated.values()); x[2] += len(repeated)
        x[3] = max(x[3], max(per_payment.values()))

    del data, pt, vt, statuses, stale_seq, by_payment, groups, seen, keys, defect, by_day, dest

# ---- printing, in the original's order and format ----
print("data rows:", T["data"], "| payments:", T["pt"], "| version_truth rows:", T["vt"])
print("rows per payment:", round(T["data"] / T["pt"], 3))
print("labels leaked into data:", [c for c in d_data.schema.names if "defect" in c or "trap" in c or c.startswith("_")])
print("payments with ACSC and RJCT:", T["acsc_rjct"])
print("clean -> broken (real versions only):", T["clean_broken"])
print("payments missing from data:", T["missing"])
print("versions per payment:", n_versions)
print("final statuses:", final_status)
def first_seen_order(counter, col):
    # the original prints these dicts in first-appearance order; pc.unique keeps that order (one small column)
    return {k: counter[k] for k in pc.unique(d_pt.to_table(columns=[col]).column(col)).to_pylist()}
print("traps -> late:", T["late"], "| stale:", T["stale"], "| resend:", first_seen_order(resend, "resend"),
      "| pairs:", first_seen_order(pairs, "same_status_pair"))
print("resend copies that differ:", T["mismatch"])
print("times going backwards:", T["backwards"])
print("winners missing from data:", T["winners_missing"])
print("corrected flags that disagree:", T["corrected_wrong"])

weekday_sizes = [n for d, n in per_day.items() if date.fromisoformat(d).weekday() < 5]
weekend_sizes = [n for d, n in per_day.items() if date.fromisoformat(d).weekday() >= 5]
print("batches:", len(per_day))
print("weekday batches -> min:", min(weekday_sizes), "| median:", statistics.median(weekday_sizes), "| max:", max(weekday_sizes))
print("weekend batches -> min:", min(weekend_sizes), "| median:", statistics.median(weekend_sizes), "| max:", max(weekend_sizes))

results = [(day, upd[day][0], upd[day][1]) for day in sorted(upd)]
for day, n, u in results:
    print(day, "rows:", n, "| updates:", u, "| ratio:", round(u / n, 3))
weekday = [u / n for d, n, u in results if date.fromisoformat(d).weekday() < 5]
weekend = [u / n for d, n, u in results if date.fromisoformat(d).weekday() >= 5]
overall = sum(u for _, _, u in results) / sum(n for _, n, _ in results)
print("update ratio -> weekday median:", round(statistics.median(weekday), 3),
      "| weekend median:", round(statistics.median(weekend), 3),
      "| overall:", round(overall, 3))

total = sum(dest_counts.values())
for country, n in dest_counts.most_common():
    print(country, n, f"{n / total:.1%}")

repl = [(day, *rep[day]) for day in sorted(rep)]
for day, n, r_rows, r_pay, most in repl:
    print(day, "rows:", n, "| rows in repeats:", r_rows, f"({r_rows / n:.1%})",
          "| payments repeated:", r_pay, "| most rows for one payment:", most)
weekday_share = [r / n for d, n, r, _, _ in repl if date.fromisoformat(d).weekday() < 5]
print("same-batch repeats -> weekday median share of rows:", f"{statistics.median(weekday_share):.1%}")

files = glob.glob(f"{OUT}/data/arrival_date=*/*.parquet")
sizes = {os.path.basename(os.path.dirname(f)).split("=")[1]: os.path.getsize(f) for f in files}
total_bytes = sum(sizes.values())
print("data files:", len(files), "| total:", round(total_bytes / 1e6, 1), "MB",
      "| bytes per row:", round(total_bytes / T["data"], 1))
weekday_mb = [b / 1e6 for d, b in sizes.items() if date.fromisoformat(d).weekday() < 5]
print("weekday batch file -> median:", round(statistics.median(weekday_mb), 2), "MB | max:", round(max(weekday_mb), 2), "MB")

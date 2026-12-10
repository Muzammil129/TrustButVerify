import collections
import pyarrow.dataset as ds

OUT = "out"
data = ds.dataset(f"{OUT}/data", format="parquet", partitioning="hive").to_table().to_pylist()
pt   = ds.dataset(f"{OUT}/truth/payment_truth", format="parquet", partitioning="hive").to_table().to_pylist()
vt   = ds.dataset(f"{OUT}/truth/version_truth", format="parquet", partitioning="hive").to_table().to_pylist()

print("data rows:", len(data), "| payments:", len(pt), "| version_truth rows:", len(vt))
print("rows per payment:", round(len(data) / len(pt), 3))
print("labels leaked into data:", [c for c in data[0] if "defect" in c or "trap" in c or c.startswith("_")])

statuses = collections.defaultdict(set)
for r in data:
    statuses[r["uetr"]].add(r["status"])
print("payments with ACSC and RJCT:", sum(1 for s in statuses.values() if {"ACSC", "RJCT"} <= s))

stale_seq = {p["uetr"]: p["stale_version_seq"] for p in pt}
by_payment = collections.defaultdict(list)
for r in vt:
    if r["version_seq"] != stale_seq[r["uetr"]]:
        by_payment[r["uetr"]].append(r)
bad = 0
for rows in by_payment.values():
    rows.sort(key=lambda r: r["version_seq"])
    for party in ("debtor_defect", "creditor_defect"):
        seq = [r[party] for r in rows]
        bad += sum(1 for a, b in zip(seq, seq[1:]) if a == "CLEAN" and b != "CLEAN")
print("clean -> broken (real versions only):", bad)

print("payments missing from data:", len({p["uetr"] for p in pt} - {r["uetr"] for r in data}))
print("versions per payment:", collections.Counter(p["n_versions"] for p in pt))
print("final statuses:", collections.Counter(p["expected_status"] for p in pt))
print("traps -> late:", sum(p["late_older_version"] for p in pt),
      "| stale:", sum(p["stale_repeat"] for p in pt),
      "| resend:", dict(collections.Counter(p["resend"] for p in pt)),
      "| pairs:", dict(collections.Counter(p["same_status_pair"] for p in pt)))

# resend copies are identical to their original (apart from arrival day)
groups = collections.defaultdict(list)
for r in data:
    groups[(r["uetr"], r["version_seq"])].append(r)
mismatch = 0
for rows in groups.values():
    if len(rows) > 1:
        a = {k: v for k, v in rows[0].items() if k != "arrival_date"}
        for other in rows[1:]:
            b = {k: v for k, v in other.items() if k != "arrival_date"}
            if a != b:
                mismatch += 1
print("resend copies that differ:", mismatch)

# times never go backwards within a payment (by version_seq)
backwards = 0
for uetr, rows in collections.defaultdict(list, {}).items():
    pass
seen = {}
for (uetr, seq), rows in sorted(groups.items()):
    t = rows[0]["event_ts"]
    if uetr in seen and t < seen[uetr]:
        backwards += 1
    seen[uetr] = t
print("times going backwards:", backwards)

# the winning version exists in the data for every payment
keys = set(groups)
print("winners missing from data:", sum(1 for p in pt if (p["uetr"], p["winning_version_seq"]) not in keys))

# check 9: recompute the corrected flags from version_truth + the winner
defect = {(r["uetr"], r["version_seq"]): r for r in vt}
wrong = 0
for p in pt:
    first = defect[(p["uetr"], 1)]
    win = defect[(p["uetr"], p["winning_version_seq"])]
    for party in ("debtor", "creditor"):
        expected = first[f"{party}_defect"] != "CLEAN" and win[f"{party}_defect"] == "CLEAN"
        if p[f"{party}_corrected"] != expected:
            wrong += 1
print("corrected flags that disagree:", wrong)

# spec-card numbers 1: batch sizes (rows per arrival day)
import statistics
from datetime import date

per_day = collections.Counter(str(r["arrival_date"]) for r in data)

weekday_sizes = [n for d, n in per_day.items() if date.fromisoformat(d).weekday() < 5]
weekend_sizes = [n for d, n in per_day.items() if date.fromisoformat(d).weekday() >= 5]

print("batches:", len(per_day))
print("weekday batches -> min:", min(weekday_sizes), "| median:", statistics.median(weekday_sizes), "| max:", max(weekday_sizes))
print("weekend batches -> min:", min(weekend_sizes), "| median:", statistics.median(weekend_sizes), "| max:", max(weekend_sizes))

def update_ratios(rows):
    """Per arrival day: how many rows belong to a payment already seen on an earlier day."""
    by_day = collections.defaultdict(list)
    for r in rows:
        by_day[str(r["arrival_date"])].append(r["uetr"])

    seen = set()
    results = []                                    # one (day, rows, updates) per day, in date order
    for day in sorted(by_day):
        uetrs = by_day[day]
        updates = sum(1 for u in uetrs if u in seen)
        results.append((day, len(uetrs), updates))
        seen.update(uetrs)
    return results


def summarise_ratios(results):
    weekday = [u / n for d, n, u in results if date.fromisoformat(d).weekday() < 5]
    weekend = [u / n for d, n, u in results if date.fromisoformat(d).weekday() >= 5]
    overall = sum(u for _, _, u in results) / sum(n for _, n, _ in results)
    print("update ratio -> weekday median:", round(statistics.median(weekday), 3),
          "| weekend median:", round(statistics.median(weekend), 3),
          "| overall:", round(overall, 3))


results = update_ratios(data)
for day, n, u in results:
    print(day, "rows:", n, "| updates:", u, "| ratio:", round(u / n, 3))
summarise_ratios(results)

# spec-card numbers 3: skew — share of payments per destination country
dest = {r["uetr"]: r["dest_country"] for r in data}          # one entry per payment
counts = collections.Counter(dest.values())
total = len(dest)
for country, n in counts.most_common():
    print(country, n, f"{n / total:.1%}")

# spec-card numbers 4: same payment more than once in one batch
def same_batch_repeats(rows):
    """Per arrival day: rows and payments that appear more than once in that day's batch."""
    by_day = collections.defaultdict(list)
    for r in rows:
        by_day[str(r["arrival_date"])].append(r["uetr"])

    results = []
    for day in sorted(by_day):
        per_payment = collections.Counter(by_day[day])                 # rows per payment in this batch
        repeated = {u: n for u, n in per_payment.items() if n > 1}     # payments with 2+ rows here
        rows_in_repeats = sum(repeated.values())
        results.append((day, len(by_day[day]), rows_in_repeats, len(repeated), max(per_payment.values())))
    return results


rep = same_batch_repeats(data)
for day, n, r_rows, r_pay, most in rep:
    print(day, "rows:", n, "| rows in repeats:", r_rows, f"({r_rows / n:.1%})",
          "| payments repeated:", r_pay, "| most rows for one payment:", most)

weekday_share = [r / n for d, n, r, _, _ in rep if date.fromisoformat(d).weekday() < 5]
print("same-batch repeats -> weekday median share of rows:", f"{statistics.median(weekday_share):.1%}")

# spec-card numbers 5: data size on disk
import os, glob

files = glob.glob(f"{OUT}/data/arrival_date=*/*.parquet")
sizes = {os.path.basename(os.path.dirname(f)).split("=")[1]: os.path.getsize(f) for f in files}

total_bytes = sum(sizes.values())
print("data files:", len(files), "| total:", round(total_bytes / 1e6, 1), "MB",
      "| bytes per row:", round(total_bytes / len(data), 1))

weekday_mb = [b / 1e6 for d, b in sizes.items() if date.fromisoformat(d).weekday() < 5]
print("weekday batch file -> median:", round(statistics.median(weekday_mb), 2), "MB | max:", round(max(weekday_mb), 2), "MB")
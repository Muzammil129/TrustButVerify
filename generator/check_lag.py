# check_lag.py — is B's 14-day MERGE window (merge_v6_lean line 35) wide enough for this tier?
# B matches an existing row only if  t.event_ts >= midnight(arrival day) - 14 days.
# For every row arriving AFTER its payment's first arrival day (so a row already exists to match),
# compare against the payment's OLDEST event_ts: the row B must find is never older than that,
# so if the oldest is inside the window, B is safe (conservative bound).
# Run from the tier folder (reads out/data). Reads 3 columns only.
import pyarrow as pa, pyarrow.compute as pc, pyarrow.dataset as ds

import sys
WINDOW_DAYS = int(sys.argv[1]) if len(sys.argv) > 1 else 14
DAY_US = 86_400 * 1_000_000

t = ds.dataset("out/data", format="parquet", partitioning="hive").to_table(columns=["uetr", "event_ts", "arrival_date"])
arr = t["arrival_date"]
if pa.types.is_dictionary(arr.type):
    arr = arr.cast(arr.type.value_type)
if not pa.types.is_date32(arr.type):
    arr = pc.cast(pc.cast(arr, pa.string()), pa.date32())
arr_us = pc.multiply(pc.cast(arr.cast(pa.int32()), pa.int64()), DAY_US)          # midnight of arrival day, µs since 1970
ts_us = pc.cast(pc.cast(t["event_ts"], pa.timestamp("us")), pa.int64())
t = pa.table({"uetr": t["uetr"], "arr_us": arr_us, "ts_us": ts_us})

g = t.group_by("uetr").aggregate([("ts_us", "min"), ("arr_us", "min")])
j = t.join(g, "uetr")
later = j.filter(pc.greater(j["arr_us"], j["arr_us_min"]))                 # arrives after the payment's first day

margin_us = pc.subtract(later["ts_us_min"], pc.subtract(later["arr_us"], WINDOW_DAYS * DAY_US))
lag_days = pc.divide(pc.cast(pc.subtract(later["arr_us"], later["ts_us_min"]), pa.float64()), DAY_US)

print("rows:", t.num_rows, "| payments:", g.num_rows, "| rows arriving after their payment's first day:", later.num_rows)
print("rows outside the window (conservative):", pc.sum(pc.less(margin_us, 0)).as_py() or 0)
print("smallest margin: %.2f hours" % (pc.min(margin_us).as_py() / 3.6e9))
print("longest lag (arrival midnight - oldest event_ts): %.2f days" % pc.max(lag_days).as_py())

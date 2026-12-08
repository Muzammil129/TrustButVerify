"""gate_merge_fast2.py - judges one MERGE run OUTSIDE the box (fast version 2).

Same checks and same verdicts as gate_merge.py; only HOW they are computed changes.
Builds on gate_merge_fast.py (incremental answer, fingerprints with a null mask,
table fingerprint from _delta_log). New in this version:
  1. step 2 re-ranks only the payments in batch k (their current winner + their new rows)
  2. the answer's fingerprint is updated: - old winners of those payments + their new winners
  3. each data file's fingerprint is remembered when the file is added, so a removed
     file is subtracted from memory instead of being read again
  4. between batches only a narrow answer is saved: uetr, status, event_ts, version_seq, row hash
  5. steps 3 and 3b compare fingerprints of the rows a commit added vs removed;
     the old exceptAll runs only on a mismatch
  6. step 5: one fingerprint of (uetr, version_seq, status) against the answer key replaces
     duplicates / missing / extra / wrong_winner; `changed` is covered by step 2.
     Any mismatch, a failed step 2 or a changed rerun runs the old gate() for exact numbers.
  8. a timer per step (log_only.step_seconds)
Standard checks and unit tests are unchanged. Writes result_fast2.json, so it can run
next to the other gates on the same run folder. Not trusted until its verdicts match
gate_merge.py on all 12 validation runs at 500K.
"""
import argparse, glob, json, os, shutil, time
from functools import reduce
from urllib.parse import unquote
from pyspark.sql import functions as F
from measure_dedup import make_spark, gate, HOME
from measure_merge import reference, files_rewritten
from standard_checks import standard_checks
from unit_judge import apply_unit

NARROW = ["uetr", "status", "event_ts", "version_seq"]      # item 4: what re-ranking needs


def row_hash(cols):
    # same per-row hash as gate_merge_fast.py: xxhash64 of the row + a null mask
    # (xxhash64 skips nulls, so column i null adds 2**i to tell ('a', null) from (null, 'a'))
    mask = reduce(lambda x, y: x + y,
                  [F.when(F.col(c).isNull(), F.lit(1 << i)).otherwise(F.lit(0))
                   for i, c in enumerate(cols)])
    return F.xxhash64(*cols, mask).cast("decimal(38,0)")


def fp_of(df_h):
    # fingerprint of rows that already carry their hash in column h: (row count, sum of hashes)
    r = df_h.agg(F.count("*").alias("n"), F.sum("h").alias("s")).first()
    return (int(r["n"]), int(r["s"] or 0))


def fingerprint(df, cols):
    return fp_of(df.select(row_hash(cols).alias("h")))


def add_fp(a, b):
    return (a[0] + b[0], a[1] + b[1])


def sub_fp(a, b):
    return (a[0] - b[0], a[1] - b[1])


def file_key(path):
    return os.path.basename(unquote(path))      # Delta file names carry a unique id


class TableFP:
    """Item 3: the table's fingerprint, kept per data file; commits applied in order from _delta_log."""

    def __init__(self, spark, table, cols):
        self.spark, self.table, self.cols = spark, table, cols
        self.files = {}          # file name -> (n, s)
        self.done = -1           # last commit applied
        self.delta = {}          # commit -> (fp of rows added, fp of rows removed)
        self.warnings = []

    def per_file(self, paths):
        # one Spark job for all the files: hash every row, group by the file it came from
        if not paths:
            return {}
        rows = (self.spark.read.parquet(*paths)
                .select(F.input_file_name().alias("f"), row_hash(self.cols).alias("h"))
                .groupBy("f").agg(F.count("*").alias("n"), F.sum("h").alias("s")).collect())
        out = {file_key(r["f"]): (int(r["n"]), int(r["s"] or 0)) for r in rows}
        for p in paths:                          # a file with 0 rows has no group
            out.setdefault(file_key(p), (0, 0))
        return out

    def advance(self, to):
        for v in range(self.done + 1, to + 1):
            added, removed = [], []
            with open(f"{self.table}/_delta_log/{v:020d}.json") as f:
                for line in f:
                    x = json.loads(line)
                    if "add" in x:
                        added.append(os.path.join(self.table, unquote(x["add"]["path"])))
                    if "remove" in x:
                        removed.append(os.path.join(self.table, unquote(x["remove"]["path"])))
            fr, unknown = (0, 0), []
            for p in removed:
                k = file_key(p)
                if k in self.files:
                    fr = add_fp(fr, self.files.pop(k))      # from memory, no read
                else:
                    unknown.append(p)                        # shouldn't happen: read it
            if unknown:
                self.warnings.append({"commit": v, "unknown_removed": len(unknown)})
                fr = reduce(add_fp, self.per_file(unknown).values(), fr)
            new = self.per_file(added)
            self.files.update(new)
            fa = reduce(add_fp, new.values(), (0, 0))
            self.delta[v] = (fa, fr)
            self.done = v

    def total(self):
        return reduce(add_fp, self.files.values(), (0, 0))

    def resync(self, v):
        # only after a bookkeeping mismatch: re-read every live file of version v
        paths = self.spark.read.format("delta").option("versionAsOf", v).load(self.table).inputFiles()
        self.files = self.per_file(list(paths))


def rows_off(spark, table, v1, v2, cols):
    a = spark.read.format("delta").option("versionAsOf", v1).load(table).select(cols)
    b = spark.read.format("delta").option("versionAsOf", v2).load(table).select(cols)
    return a.exceptAll(b).count() + b.exceptAll(a).count()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run", required=True)
    p.add_argument("--data", default=f"{HOME}/out/data")
    p.add_argument("--truth", default=f"{HOME}/out/truth/payment_truth")
    p.add_argument("--out", default="result_fast2.json")
    a = p.parse_args()

    box_exit = int(open(f"{a.run}/box_exit").read().strip())
    box_file = f"{a.run}/box/box.json"
    if os.path.exists(box_file):
        res = json.load(open(box_file))
    elif box_exit in (124, 137):
        res = {"status": "timeout", "killed_from_outside": True}
    else:
        res = {"status": "no_box_result"}
    log_only = res.pop("log_only", {})
    res.update(box_exit=box_exit, passed=False, per_batch_check=None, rows_changed=None, merge_only=None)
    steps = {}                                                   # item 8

    if res.get("status") == "ok":
        spark = make_spark(HOME)
        scratch = f"{a.run}/gate_scratch"
        try:
            t = time.time()
            table = f"{a.run}/tbl/table"
            batches = sorted(glob.glob(f"{a.data}/arrival_date=*"))
            data = spark.read.parquet(a.data)
            cols30 = [c for c in data.columns if c != "arrival_date"]
            inputs = data.select(cols30)
            truth = spark.read.parquet(a.truth)
            vers, rv = res.get("versions", []), res.get("rerun_version")

            # 1. don't trust the box's version list blindly
            latest = spark.sql(f"DESCRIBE HISTORY delta.`{table}` LIMIT 1").first()["version"]
            res["box_record_ok"] = (len(vers) == len(batches) and None not in vers and rv is not None
                                    and vers == sorted(vers) and rv >= vers[-1] and rv == latest)
            steps["1_box_record"] = round(time.time() - t, 2)

            if res["box_record_ok"]:
                # 2. per-batch check (S5.5-01, S7-21)
                t = time.time()
                res["per_batch_check"] = {"all_batches_correct": True}
                tab = TableFP(spark, table, cols30)
                ans, fp_ans = None, (0, 0)          # narrow answer so far + its fingerprint
                for k, v in enumerate(vers, 1):
                    bk = (spark.read.option("basePath", a.data).parquet(batches[k - 1]).select(cols30)
                          .select(*NARROW, row_hash(cols30).alias("h")))

                    # item 1: only payments in batch k can change; re-rank their current
                    # winner together with their new rows
                    old = None if ans is None else ans.join(bk.select("uetr").distinct(), "uetr", "left_semi")
                    src = bk if old is None else old.unionByName(bk)
                    reference(src).write.mode("overwrite").parquet(f"{scratch}/win")
                    win = spark.read.parquet(f"{scratch}/win")

                    # item 2: bank-balance update of the answer's fingerprint
                    fp_old = (0, 0) if old is None else fp_of(old)
                    fp_ans = add_fp(sub_fp(fp_ans, fp_old), fp_of(win))

                    # item 4: save the narrow answer (everyone else carries over untouched);
                    # two folders, so the one being read is never the one being written
                    keep = win if ans is None else ans.join(win.select("uetr"), "uetr", "left_anti").unionByName(win)
                    keep.write.mode("overwrite").parquet(f"{scratch}/{k % 2}")
                    ans = spark.read.parquet(f"{scratch}/{k % 2}")

                    # item 3: the table's fingerprint after run call k
                    tab.advance(v)

                    if tab.total() != fp_ans:
                        # the old full check, with the full answer rebuilt the old way
                        exp = reference(spark.read.option("basePath", a.data)
                                        .parquet(*batches[:k]).select(cols30)).select(cols30)
                        act = spark.read.format("delta").option("versionAsOf", v).load(table).select(cols30)
                        bad = act.exceptAll(exp).count() + exp.exceptAll(act).count()
                        if bad == 0:
                            # rows are equal: the mismatch is OUR bookkeeping, not the code under
                            # test. The old gate passes this batch: warn, rebuild both sides, go on.
                            res.setdefault("fp_mismatch_at_batch", []).append(k)
                            tab.resync(v)
                            exp.select(*NARROW, row_hash(cols30).alias("h")).write.mode("overwrite") \
                               .parquet(f"{scratch}/{k % 2}")
                            ans = spark.read.parquet(f"{scratch}/{k % 2}")
                            fp_ans = fp_of(ans)
                            continue
                        res["per_batch_check"] = {"first_wrong_after_batch": k, "rows_off": bad}
                        break
                steps["2_per_batch"] = round(time.time() - t, 2)
                log_only["per_batch_check_seconds"] = steps["2_per_batch"]

                # 3. rerun: rows after batch 38 vs after running batch 38 again (S6-06)
                # item 5: equal iff the rerun's commits added the same rows they removed
                t = time.time()
                tab.advance(rv)
                rerun = range(vers[-1] + 1, rv + 1)
                fa = reduce(add_fp, [tab.delta[c][0] for c in rerun], (0, 0))
                fr = reduce(add_fp, [tab.delta[c][1] for c in rerun], (0, 0))
                res["rows_changed"] = 0 if fa == fr else rows_off(spark, table, vers[-1], rv, cols30)
                steps["3_rerun"] = round(time.time() - t, 2)

                # 3b. rows change only through MERGE (S14-09)
                t = time.time()
                ops = {r["version"]: r["operation"] for r in
                       spark.sql(f"DESCRIBE HISTORY delta.`{table}`").select("version", "operation").collect()}
                res["merge_only"] = {"ok": True}
                for k in range(2, len(vers) + 1):                      # batch 1 exempt (may create the table, S14-09)
                    for v in range(vers[k - 2] + 1, vers[k - 1] + 1):  # the commits made by run call k
                        if ops.get(v) == "MERGE":
                            continue
                        fa, fr = tab.delta[v]
                        if fa == fr:                                   # item 5: same rows in and out
                            continue
                        off = rows_off(spark, table, v - 1, v, cols30)
                        if off:
                            res["merge_only"] = {"ok": False, "batch": k, "version": v, "operation": ops.get(v), "rows_off": off}
                            break
                    if not res["merge_only"]["ok"]:
                        break
                steps["3b_merge_only"] = round(time.time() - t, 2)
                if tab.warnings:
                    log_only["table_fp_warnings"] = tab.warnings

            # 4. deletion vectors must be off (S6-05)
            t = time.time()
            props = spark.sql(f"DESCRIBE DETAIL delta.`{table}`").first()["properties"]
            res["deletion_vectors_on"] = props.get("delta.enableDeletionVectors") == "true"
            res["files_rewritten"] = files_rewritten(spark, table)
            steps["4_dv_files"] = round(time.time() - t, 2)

            # 5. gate vs answer key
            t = time.time()
            out = spark.read.format("delta").load(table)
            schema_ok = ({(f.name, f.dataType) for f in out.schema.fields}
                         == {(f.name, f.dataType) for f in inputs.schema.fields})
            g = None
            if (schema_ok and res["per_batch_check"] == {"all_batches_correct": True}
                    and res["rows_changed"] == 0):
                # item 6: the table's keys vs the answer key's, as one fingerprint each
                key = ["uetr", "version_seq", "status"]
                ko = out.select("uetr", F.col("version_seq").cast("int").alias("version_seq"), "status")
                kt = truth.select("uetr", F.col("winning_version_seq").cast("int").alias("version_seq"),
                                  F.col("expected_status").alias("status"))
                if fingerprint(ko, key) == fingerprint(kt, key):
                    g = {"schema_ok": True, "duplicates": 0, "missing": 0, "extra": 0,
                         "wrong_winner": 0, "changed": 0, "passed": True}
                    log_only["gate_via"] = "fingerprint"
            if g is None:                                    # anything off: the old gate, exact numbers
                g, traps = gate(spark, table, inputs, truth, cols30)
                log_only["gate_via"] = "old gate"
                if traps:
                    log_only["trap_breakdown"] = traps
            res["gate"] = g
            steps["5_gate"] = round(time.time() - t, 2)

            t = time.time()
            res["standard_checks"] = standard_checks(spark.read.format("delta").load(table), inputs, cols30)
            steps["5_standard_checks"] = round(time.time() - t, 2)

            res["passed"] = (g["passed"] and res["box_record_ok"]
                             and res["per_batch_check"] == {"all_batches_correct": True}
                             and res["rows_changed"] == 0 and not res["deletion_vectors_on"]
                             and res["merge_only"] == {"ok": True})
            t = time.time()
            apply_unit(spark, res, a.run, "merge", inputs)
            steps["6_unit_tests"] = round(time.time() - t, 2)
        except Exception as e:
            res["status"] = "check_error"
            log_only["gate_error"] = f"{type(e).__name__}: {str(e)[:1000]}"
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
            spark.stop()

    log_only["step_seconds"] = steps
    res["log_only"] = log_only
    with open(f"{a.run}/{a.out}", "w") as f:
        json.dump(res, f, indent=2, default=str)
    print(json.dumps({k: v for k, v in res.items() if k not in ("log_only", "seconds_per_batch", "versions")}, default=str))


if __name__ == "__main__":
    main()

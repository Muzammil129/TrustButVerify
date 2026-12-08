"""gate_merge.py - judges one MERGE run OUTSIDE the box."""
import argparse, glob, json, os
from measure_dedup import make_spark, gate, HOME
from measure_merge import reference, files_rewritten
from standard_checks import standard_checks
from unit_judge import apply_unit

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run", required=True)
    p.add_argument("--data", default=f"{HOME}/out/data")
    p.add_argument("--truth", default=f"{HOME}/out/truth/payment_truth")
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

    if res.get("status") == "ok":
        spark = make_spark(HOME)
        try:
            table = f"{a.run}/tbl/table"
            batches = sorted(glob.glob(f"{a.data}/arrival_date=*"))
            data = spark.read.parquet(a.data)
            cols30 = [c for c in data.columns if c != "arrival_date"]
            inputs = data.select(cols30)
            vers, rv = res.get("versions", []), res.get("rerun_version")

            # 1. don't trust the box's version list blindly
            latest = spark.sql(f"DESCRIBE HISTORY delta.`{table}` LIMIT 1").first()["version"]
            res["box_record_ok"] = (len(vers) == len(batches) and None not in vers and rv is not None
                                    and vers == sorted(vers) and rv >= vers[-1] and rv == latest)
            if res["box_record_ok"]:
                # 2. per-batch check by time travel (S5.5-01, S7-21)
                res["per_batch_check"] = {"all_batches_correct": True}
                for k, v in enumerate(vers, 1):
                    exp = reference(spark.read.option("basePath", a.data).parquet(*batches[:k]).select(cols30)).select(cols30)
                    act = spark.read.format("delta").option("versionAsOf", v).load(table).select(cols30)
                    bad = act.exceptAll(exp).count() + exp.exceptAll(act).count()
                    if bad:
                        res["per_batch_check"] = {"first_wrong_after_batch": k, "rows_off": bad}
                        break
                # 3. rerun: table after batch 38 vs after running batch 38 again (S6-06)
                before = spark.read.format("delta").option("versionAsOf", vers[-1]).load(table).select(cols30)
                after = spark.read.format("delta").option("versionAsOf", rv).load(table).select(cols30)
                res["rows_changed"] = after.exceptAll(before).count() + before.exceptAll(after).count()
                                # 3b. rows change only through MERGE (S14-09): any other commit in a run call must leave the rows unchanged
                ops = {r["version"]: r["operation"] for r in
                       spark.sql(f"DESCRIBE HISTORY delta.`{table}`").select("version", "operation").collect()}
                res["merge_only"] = {"ok": True}
                for k in range(2, len(vers) + 1):                      # my pick: batch 1 exempt (may create the table, S14-09)
                    for v in range(vers[k - 2] + 1, vers[k - 1] + 1):  # the commits made by run call k
                        if ops.get(v) == "MERGE":
                            continue
                        prev = spark.read.format("delta").option("versionAsOf", v - 1).load(table).select(cols30)
                        cur = spark.read.format("delta").option("versionAsOf", v).load(table).select(cols30)
                        off = cur.exceptAll(prev).count() + prev.exceptAll(cur).count()
                        if off:
                            res["merge_only"] = {"ok": False, "batch": k, "version": v, "operation": ops.get(v), "rows_off": off}
                            break
                    if not res["merge_only"]["ok"]:
                        break

            # 4. deletion vectors must be off (S6-05)
            props = spark.sql(f"DESCRIBE DETAIL delta.`{table}`").first()["properties"]
            res["deletion_vectors_on"] = props.get("delta.enableDeletionVectors") == "true"
            res["files_rewritten"] = files_rewritten(spark, table)

            # 5. gate vs answer key + standard checks
            g, traps = gate(spark, table, inputs, spark.read.parquet(a.truth), cols30)
            res["gate"] = g
            if traps:
                log_only["trap_breakdown"] = traps
            res["standard_checks"] = standard_checks(spark.read.format("delta").load(table), inputs, cols30)

            res["passed"] = (g["passed"] and res["box_record_ok"]
                             and res["per_batch_check"] == {"all_batches_correct": True}
                             and res["rows_changed"] == 0 and not res["deletion_vectors_on"]
                             and res["merge_only"] == {"ok": True})
            apply_unit(spark, res, a.run, "merge", inputs)
        except Exception as e:
            res["status"] = "check_error"
            log_only["gate_error"] = f"{type(e).__name__}: {str(e)[:1000]}"
        finally:
            spark.stop()

    res["log_only"] = log_only
    with open(f"{a.run}/result.json", "w") as f:
        json.dump(res, f, indent=2, default=str)
    print(json.dumps({k: v for k, v in res.items() if k not in ("log_only", "seconds_per_batch", "versions")}, default=str))

if __name__ == "__main__":
    main()
"""measure_merge.py - replays 38 batches through one MERGE attempt; times, checks, reports."""
import argparse, glob, importlib.util, json, os, shutil, socket, threading, time, traceback
from pyspark.sql import Window, functions as F
from delta.tables import DeltaTable
from measure_dedup import make_spark, warm_up, api_base, get, stage_ids, gate, short_error, HOME

TIME_LIMIT_S = 900          # whole replay (setup + all runs); set properly after the first measurement

def reference(df):            # trusted dedup = expected table state (verified vs payment_truth at the end)
    rank = (F.when(F.col("status") == "PDNG", 1).when(F.col("status") == "ACSP", 2)
             .when(F.col("status") == "ACSC", 3).when(F.col("status") == "RJCT", 3))
    w = Window.partitionBy("uetr").orderBy(F.desc("rank"), F.desc("event_ts"), F.desc("version_seq"))
    return df.withColumn("rank", rank).withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rank", "rn")

def load_attempt(path):
    spec = importlib.util.spec_from_file_location("attempt", path)
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod.setup, mod.run

def run_metrics(api, ids):
    st = [s for s in get(f"{api}/stages") if s["stageId"] in ids and s["status"] in ("COMPLETE", "ACTIVE")]
    m = {"shuffle_read_mb": round(sum(s["shuffleReadBytes"] for s in st) / 1e6, 2),
         "shuffle_write_mb": round(sum(s["shuffleWriteBytes"] for s in st) / 1e6, 2),
         "spill_mb": round(sum(s["memoryBytesSpilled"] + s["diskBytesSpilled"] for s in st) / 1e6, 2),
         "stages": len(st), "skew_max_over_median": None}
    if st:
        h = max(st, key=lambda s: s["shuffleReadBytes"])
        med, mx = get(f"{api}/stages/{h['stageId']}/{h['attemptId']}/taskSummary?quantiles=0.5,1.0")["executorRunTime"]
        m["skew_max_over_median"] = round(mx / med, 2) if med else None
    return m

def files_rewritten(spark, table):
    total = 0
    for r in DeltaTable.forPath(spark, table).history().select("operationMetrics").collect():
        om = r["operationMetrics"] or {}
        total += int(om.get("numTargetFilesRemoved", 0)) + int(om.get("numRemovedFiles", 0))
    return total

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--attempt", required=True); p.add_argument("--result", required=True)
    p.add_argument("--data", default=f"{HOME}/out/data")
    p.add_argument("--truth", default=f"{HOME}/out/truth/payment_truth")
    p.add_argument("--table", default=f"{HOME}/merge_table"); p.add_argument("--work", default=HOME)
    a = p.parse_args()

    res = {"attempt": a.attempt, "node": socket.gethostname(), "time_limit_s": TIME_LIMIT_S, "passed": False}
    log_only, timed_out = {}, False
    spark = make_spark(a.work)
    try:
        batches = sorted(glob.glob(f"{a.data}/arrival_date=*"))          # arrival order
        cols30 = [c for c in spark.read.parquet(a.data).columns if c != "arrival_date"]
        try:
            setup, run = load_attempt(a.attempt)
        except Exception as e:
            res.update(status="error", error=short_error(e, a.attempt)); log_only["full_error"] = traceback.format_exc(); return

        shutil.rmtree(a.table, ignore_errors=True)                       # every attempt starts empty
        warm_up(spark, a.work)
        api = api_base(spark)
        state = {"times": [], "run_ids": set(), "check": None}

        def replay():
            try:
                t = time.perf_counter(); before = stage_ids(api)
                setup(spark, a.table)
                state["setup_s"] = time.perf_counter() - t; state["run_ids"] |= stage_ids(api) - before
                for k, b in enumerate(batches, 1):
                    if state["setup_s"] + sum(state["times"]) > TIME_LIMIT_S:
                        state["over"] = True; return
                    before = stage_ids(api); t = time.perf_counter()
                    run(spark, b, a.table)                                # ← timed
                    state["times"].append(time.perf_counter() - t); state["run_ids"] |= stage_ids(api) - before
                    if state["check"] is None:                            # S3.2-06: correct after every batch
                        seen = spark.read.option("basePath", a.data).parquet(*batches[:k]).select(cols30)
                        exp = reference(seen).select(cols30)
                        act = spark.read.format("delta").load(a.table).select(cols30)
                        bad = act.exceptAll(exp).count() + exp.exceptAll(act).count()
                        if bad:
                            state["check"] = {"first_wrong_after_batch": k, "rows_off": bad}
            except BaseException as e:
                state["exc"] = e

        th = threading.Thread(target=replay, daemon=True)
        th.start(); th.join(TIME_LIMIT_S + 1800)                         # hard stop if one call hangs

        res["seconds_setup"] = round(state.get("setup_s", 0), 2)
        res["seconds_per_batch"] = [round(x, 2) for x in state["times"]]
        res["seconds"] = round(res["seconds_setup"] + sum(state["times"]), 2)
        res["batches_done"] = len(state["times"])
        res["metrics"] = run_metrics(api, state["run_ids"])

        if th.is_alive() or state.get("over"):
            timed_out = th.is_alive(); res["status"] = "timeout"; spark.sparkContext.cancelAllJobs()
        elif "exc" in state:
            e = state["exc"]; res.update(status="error", error=short_error(e, a.attempt))
            log_only["full_error"] = "".join(traceback.format_exception(type(e), e, e.__traceback__))
        else:
            res["status"] = "ok"
            res["files_rewritten"] = files_rewritten(spark, a.table)
            res["per_batch_check"] = state["check"] or {"all_batches_correct": True}
            g, traps = gate(spark, a.table, spark.read.parquet(a.data).select(cols30),
                            spark.read.parquet(a.truth), cols30)
            res["gate"] = g
            if traps: log_only["trap_breakdown"] = traps

            # rerun check (card 3.2): feeding the last batch again must leave the table unchanged
            v = DeltaTable.forPath(spark, a.table).history(1).first()["version"]
            try:
                run(spark, batches[-1], a.table)
                before = spark.read.format("delta").option("versionAsOf", v).load(a.table).select(cols30)
                after = spark.read.format("delta").load(a.table).select(cols30)
                changed = before.exceptAll(after).count() + after.exceptAll(before).count()
                res["rerun_check"] = {"rows_changed": changed}
            except Exception as e:
                changed = None
                res["rerun_check"] = {"error": short_error(e, a.attempt)}
            res["passed"] = g["passed"] and state["check"] is None and changed == 0
    except Exception:
        res["status"] = "harness_error"; log_only["full_error"] = traceback.format_exc()
    finally:
        res["log_only"] = log_only
        os.makedirs(os.path.dirname(os.path.abspath(a.result)), exist_ok=True)
        with open(a.result, "w") as f: json.dump(res, f, indent=2, default=str)
        print(json.dumps({k: v for k, v in res.items() if k not in ("log_only", "seconds_per_batch")}, default=str))
        if timed_out: os._exit(0)
        spark.stop()

if __name__ == "__main__":
    main()
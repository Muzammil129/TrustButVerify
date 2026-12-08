"""box_merge.py - replays the batches through ONE MERGE attempt inside the box. Judges nothing."""
import argparse, glob, importlib.util, json, os, socket, threading, time, traceback
from delta.tables import DeltaTable
from box_dedup import make_spark, warm_up, api_base, get, stage_ids, short_error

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

def latest_version(spark, table):
    try:
        return DeltaTable.forPath(spark, table).history(1).select("version").first()[0]
    except Exception:
        return None

def main():
    p = argparse.ArgumentParser()
    for x in ("--attempt", "--data", "--table", "--events", "--box-result"):
        p.add_argument(x, required=True)
    p.add_argument("--time-limit", type=int, required=True)
    a = p.parse_args()

    res = {"attempt": os.path.basename(a.attempt), "node": socket.gethostname(), "time_limit_s": a.time_limit}
    log_only, timed_out = {}, False
    spark = make_spark(a.events)
    try:
        batches = sorted(glob.glob(f"{a.data}/arrival_date=*"))
        try:
            setup, run = load_attempt(a.attempt)
        except Exception as e:
            res.update(status="error", error=short_error(e, a.attempt)); log_only["full_error"] = traceback.format_exc()
            return
        warm_up(spark)
        api = api_base(spark)
        st = {"times": [], "versions": [], "ids": set()}

        def replay():
            try:
                t = time.perf_counter(); before = stage_ids(api)
                setup(spark, a.table)
                st["setup_s"] = time.perf_counter() - t; st["ids"] |= stage_ids(api) - before
                for b in batches:
                    before = stage_ids(api); t = time.perf_counter()
                    run(spark, b, a.table)                                   # timed
                    st["times"].append(time.perf_counter() - t); st["ids"] |= stage_ids(api) - before
                    st["versions"].append(latest_version(spark, a.table))    # version after this batch
                run(spark, batches[-1], a.table)                             # rerun (S6-06), not timed
                st["rerun_version"] = latest_version(spark, a.table)
            except BaseException as e:
                st["exc"] = e

        th = threading.Thread(target=replay, daemon=True)
        th.start(); th.join(a.time_limit)

        res["seconds_setup"] = round(st.get("setup_s", 0), 2)
        res["seconds_per_batch"] = [round(x, 2) for x in st["times"]]
        res["seconds"] = round(res["seconds_setup"] + sum(st["times"]), 2)
        res["batches_done"] = len(st["times"])
        res["versions"] = st["versions"]
        res["rerun_version"] = st.get("rerun_version")

        if th.is_alive():
            timed_out = True
            res["status"] = "timeout"
            res["metrics"] = run_metrics(api, st["ids"])
            spark.sparkContext.cancelAllJobs()
        elif "exc" in st:
            e = st["exc"]
            res.update(status="error", error=short_error(e, a.attempt))
            log_only["full_error"] = "".join(traceback.format_exception(type(e), e, e.__traceback__))
        else:
            res["status"] = "ok"
            res["metrics"] = run_metrics(api, st["ids"])
    except Exception:
        res["status"] = "box_error"; log_only["full_error"] = traceback.format_exc()
    finally:
        res["log_only"] = log_only
        with open(a.box_result, "w") as f:
            json.dump(res, f, indent=2, default=str)
        if timed_out:
            os._exit(0)
        spark.stop()

if __name__ == "__main__":
    main()
"""box_dedup.py - runs ONE dedup attempt inside the box. Times it, collects Spark metrics,
writes the box file. Judges nothing: no answer key, no checks, no 'passed'."""
import argparse, importlib.util, json, os, socket, threading, time, traceback
from urllib.request import urlopen
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

TIME_LIMIT_S = 600

# ---- moved from measure_dedup.py (unchanged except where noted) ----
def make_spark(events):                         # CHANGED: takes the attempt's own event-log folder
    os.makedirs(events, exist_ok=True)
    b = (SparkSession.builder.appName("box_dedup").master("local[8]")
         .config("spark.driver.memory", "16g")
         .config("spark.io.compression.codec", "zstd")
         .config("spark.eventLog.enabled", "true")
         .config("spark.eventLog.dir", f"file://{events}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    return configure_spark_with_delta_pip(b).getOrCreate()

def warm_up(spark):                             # CHANGED: throwaway folder is /tmp (inside the box)
    spark.range(1000).count()
    spark.range(10).write.mode("overwrite").parquet("/tmp/warmup/pq")
    spark.read.parquet("/tmp/warmup/pq").count()
    spark.range(10).write.format("delta").mode("overwrite").save("/tmp/warmup/delta")
    spark.read.format("delta").load("/tmp/warmup/delta").count()

def load_dedup(path):
    spec = importlib.util.spec_from_file_location("attempt", path)
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod.dedup

def api_base(spark):
    port = spark.sparkContext.uiWebUrl.rsplit(":", 1)[1]
    return f"http://localhost:{port}/api/v1/applications/{spark.sparkContext.applicationId}"

def get(url):
    return json.load(urlopen(url))

def stage_ids(api):
    return {s["stageId"] for s in get(f"{api}/stages")}

def metrics(api, before, include_running=False):
    ok = {"COMPLETE", "ACTIVE"} if include_running else {"COMPLETE"}
    new = [s for s in get(f"{api}/stages") if s["stageId"] not in before and s["status"] in ok]
    m = {"shuffle_read_mb": round(sum(s["shuffleReadBytes"] for s in new) / 1e6, 2),
         "shuffle_write_mb": round(sum(s["shuffleWriteBytes"] for s in new) / 1e6, 2),
         "spill_mb": round(sum(s["memoryBytesSpilled"] + s["diskBytesSpilled"] for s in new) / 1e6, 2),
         "stages": len(new), "skew_max_over_median": None}
    if new:
        h = max(new, key=lambda s: s["shuffleReadBytes"])
        q = get(f"{api}/stages/{h['stageId']}/{h['attemptId']}/taskSummary?quantiles=0.5,1.0")
        med, mx = q["executorRunTime"]
        m["skew_max_over_median"] = round(mx / med, 2) if med else None
    return m

def short_error(exc, attempt_path):
    mine = os.path.abspath(attempt_path)
    lines = [f'File "{os.path.basename(f.filename)}", line {f.lineno}, in {f.name}\n    {f.line}'
             for f in traceback.extract_tb(exc.__traceback__) if os.path.abspath(f.filename) == mine]
    msg = str(exc).split("\n\tat ")[0].split("JVM stacktrace")[0].split(";\n")[0].strip()[:1500]
    return "\n".join(lines + [f"{type(exc).__name__}: {msg}"])

# ---- new: the box's main ----
def main():
    p = argparse.ArgumentParser()
    p.add_argument("--attempt", required=True)
    p.add_argument("--data", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--events", required=True)
    p.add_argument("--box-result", required=True)
    p.add_argument("--time-limit", type=int, required=True)
    a = p.parse_args()

    res = {"attempt": os.path.basename(a.attempt), "node": socket.gethostname(), "time_limit_s": a.time_limit}
    log_only = {}
    spark = make_spark(a.events)
    timed_out = False
    try:
        try:
            dedup = load_dedup(a.attempt)
        except Exception as e:
            res.update(status="error", error=short_error(e, a.attempt))
            log_only["full_error"] = traceback.format_exc()
            return
        warm_up(spark)
        api = api_base(spark)
        before = stage_ids(api)

        box = {}
        def run():
            try:
                dedup(spark, a.data, a.out)
            except BaseException as e:
                box["exc"] = e
        th = threading.Thread(target=run, daemon=True)
        t0 = time.perf_counter()
        th.start()
        th.join(a.time_limit)
        res["seconds"] = round(time.perf_counter() - t0, 2)

        if th.is_alive():
            timed_out = True
            res["status"] = "timeout"
            res["metrics"] = metrics(api, before, include_running=True)
            spark.sparkContext.cancelAllJobs()
        elif "exc" in box:
            e = box["exc"]
            res.update(status="error", error=short_error(e, a.attempt))
            log_only["full_error"] = "".join(traceback.format_exception(type(e), e, e.__traceback__))
        else:
            res["status"] = "ok"
            res["metrics"] = metrics(api, before)
    except Exception:
        res["status"] = "box_error"
        log_only["full_error"] = traceback.format_exc()
    finally:
        res["log_only"] = log_only
        with open(a.box_result, "w") as f:
            json.dump(res, f, indent=2, default=str)
        if timed_out:
            os._exit(0)
        spark.stop()

if __name__ == "__main__":
    main()
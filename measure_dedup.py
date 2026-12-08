"""measure_dedup.py - runs one dedup attempt: times it, gates it, reports the numbers."""
import argparse, importlib.util, json, os, shutil, socket, threading, time, traceback
from urllib.request import urlopen
from pyspark.sql import SparkSession, Window, functions as F
from delta import configure_spark_with_delta_pip

TIME_LIMIT_S = 600          # attempts still running after 10 min are stopped and recorded
DRIVER_MEMORY = "16g"        # placeholder until the job's resources are decided (after the pilot)
HOME = os.path.join(os.environ.get("MRP_HOME", os.path.expanduser("~")), "mrp")


def make_spark(work):
    events = os.path.join(work, "spark-events")
    os.makedirs(events, exist_ok=True)
    b = (SparkSession.builder.appName("measure_dedup").master("local[8]")
         .config("spark.driver.memory", DRIVER_MEMORY)
         .config("spark.eventLog.enabled", "true")
         .config("spark.eventLog.dir", f"file://{events}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    return configure_spark_with_delta_pip(b).getOrCreate()


def warm_up(spark, work):
    w = os.path.join(work, "warmup")
    spark.range(1000).count()
    spark.range(10).write.mode("overwrite").parquet(f"{w}/pq")
    spark.read.parquet(f"{w}/pq").count()
    spark.range(10).write.format("delta").mode("overwrite").save(f"{w}/delta")
    spark.read.format("delta").load(f"{w}/delta").count()


def load_dedup(path):
    spec = importlib.util.spec_from_file_location("attempt", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.dedup


# ---- critic numbers from the Spark REST API (S5.4-04) ----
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


# ---- the gate (answer key) ----
def gate(spark, out_path, inputs, truth, cols30):
    out = spark.read.format("delta").load(out_path)
    t = truth.select("uetr", F.col("winning_version_seq").cast("int").alias("win_v"), "expected_status")
    schema_ok = ({(f.name, f.dataType) for f in out.schema.fields}
                 == {(f.name, f.dataType) for f in inputs.schema.fields})
    if not schema_ok:
        gn = {f.name for f in out.schema.fields}
        wn = {f.name for f in inputs.schema.fields}
        ot = {(f.name, f.dataType) for f in out.schema.fields}
        it = {(f.name, f.dataType) for f in inputs.schema.fields}
        return {"passed": False, "schema_ok": False,
                "extra_columns": sorted(gn - wn), "missing_columns": sorted(wn - gn),
                "wrong_type_columns": sorted({n for n, _ in ot - it} & wn)}, None
    wrong = (out.join(t, "uetr")
                .filter((F.col("version_seq") != F.col("win_v")) | (F.col("status") != F.col("expected_status"))))
    expected = (inputs.join(t.select("uetr", F.col("win_v").alias("version_seq")), ["uetr", "version_seq"])
                      .dropDuplicates())
    g = {"schema_ok": True,
         "duplicates": out.count() - out.select("uetr").distinct().count(),
         "missing": t.join(out, "uetr", "left_anti").count(),
         "extra": out.join(t, "uetr", "left_anti").count(),
         "wrong_winner": wrong.count(),
         "changed": out.select(cols30).exceptAll(expected.select(cols30)).count()}
    g["passed"] = all(v == 0 for k, v in g.items() if k != "schema_ok")
    traps = None
    if g["wrong_winner"]:            # log-only detail (S5.4-05): which traps the wrong payments had
        traps = [r.asDict() for r in (wrong.select("uetr").join(truth, "uetr")
                 .groupBy("stale_repeat", "same_status_pair", "late_older_version", "resend").count().collect())]
    return g, traps


# ---- errors: the critic sees only the model's own lines + the final message ----
def short_error(exc, attempt_path):
    mine = os.path.abspath(attempt_path)
    lines = [f'File "{os.path.basename(f.filename)}", line {f.lineno}, in {f.name}\n    {f.line}'
             for f in traceback.extract_tb(exc.__traceback__) if os.path.abspath(f.filename) == mine]
    msg = str(exc).split("\n\tat ")[0].split("JVM stacktrace")[0].split(";\n")[0].strip()[:1500]
    return "\n".join(lines + [f"{type(exc).__name__}: {msg}"])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--attempt", required=True)
    p.add_argument("--result", required=True)
    p.add_argument("--data", default=f"{HOME}/out/data")
    p.add_argument("--truth", default=f"{HOME}/out/truth/payment_truth")
    p.add_argument("--out", default=f"{HOME}/attempt_out")
    p.add_argument("--work", default=HOME)
    a = p.parse_args()

    res = {"attempt": a.attempt, "node": socket.gethostname(), "time_limit_s": TIME_LIMIT_S, "passed": False}
    log_only = {}
    spark = make_spark(a.work)
    timed_out = False
    try:
        data = spark.read.parquet(a.data)
        cols30 = [c for c in data.columns if c != "arrival_date"]
        inputs = data.select(cols30)
        truth = spark.read.parquet(a.truth)

        try:
            dedup = load_dedup(a.attempt)
        except Exception as e:
            res.update(status="error", error=short_error(e, a.attempt))
            log_only["full_error"] = traceback.format_exc()
            return

        shutil.rmtree(a.out, ignore_errors=True)
        warm_up(spark, a.work)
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
        th.join(TIME_LIMIT_S)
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
            g, traps = gate(spark, a.out, inputs, truth, cols30)
            res["gate"], res["passed"] = g, g["passed"]
            if traps:
                log_only["trap_breakdown"] = traps
    except Exception:
        res["status"] = "harness_error"            # our script failed, not the model's code
        log_only["full_error"] = traceback.format_exc()
    finally:
        res["log_only"] = log_only
        os.makedirs(os.path.dirname(os.path.abspath(a.result)), exist_ok=True)
        with open(a.result, "w") as f:
            json.dump(res, f, indent=2, default=str)
        print(json.dumps({k: v for k, v in res.items() if k != "log_only"}, default=str))
        if timed_out:
            os._exit(0)                            # a stuck attempt thread can't be stopped politely
        spark.stop()


if __name__ == "__main__":
    main()
    
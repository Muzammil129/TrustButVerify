"""gate_dedup.py - judges one dedup run OUTSIDE the box."""
import argparse, json, os
from measure_dedup import make_spark, gate, HOME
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
    res["box_exit"] = box_exit
    res["passed"] = False

    if res.get("status") == "ok":
        spark = make_spark(HOME)
        try:
            data = spark.read.parquet(a.data)
            cols30 = [c for c in data.columns if c != "arrival_date"]
            inputs = data.select(cols30)
            out_path = f"{a.run}/out/table"
            g, traps = gate(spark, out_path, inputs, spark.read.parquet(a.truth), cols30)
            res["gate"], res["passed"] = g, g["passed"]
            if traps:
                log_only["trap_breakdown"] = traps
            out = spark.read.format("delta").load(out_path)
            res["standard_checks"] = standard_checks(out, inputs, cols30)
            apply_unit(spark, res, a.run, "dedup", inputs)
        except Exception as e:
            res["status"] = "check_error"
            log_only["gate_error"] = f"{type(e).__name__}: {str(e)[:1000]}"
        finally:
            spark.stop()

    res["log_only"] = log_only
    with open(f"{a.run}/result.json", "w") as f:
        json.dump(res, f, indent=2, default=str)
    print(json.dumps({k: v for k, v in res.items() if k != "log_only"}, default=str))

if __name__ == "__main__":
    main()
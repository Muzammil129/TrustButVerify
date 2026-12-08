"""box_unit.py - runs the unit tests T1-T9 on ONE attempt's code, inside its own box, after the timed
box has finished (S8-03, S10). Writes each test's output table (and, for MERGE, the Delta version after
each batch) plus unit.json. Judges nothing: unit_judge.py compares outside the box."""
import argparse, importlib.util, json
from delta.tables import DeltaTable
from box_dedup import make_spark, short_error
from unit_cases import TESTS, AGAIN, DAYS, make_df, template_row

def load(path):
    spec = importlib.util.spec_from_file_location("attempt", path)
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod

def version(spark, table):
    try:
        return DeltaTable.forPath(spark, table).history(1).select("version").first()[0]
    except Exception:
        return None

def main():
    p = argparse.ArgumentParser()
    for x in ("--task", "--attempt", "--data", "--work", "--events"):
        p.add_argument(x, required=True)
    a = p.parse_args()

    spark = make_spark(a.events)
    real = spark.read.parquet(a.data).drop("arrival_date")
    schema, template = real.schema, template_row(real)
    mod = load(a.attempt)                       # loaded fine in the timed box already
    res = {}
    for name, (batches, expected, merge_only) in TESTS.items():
        if merge_only and a.task == "dedup":
            continue
        base = f"{a.work}/{name}"
        try:
            paths = []
            for k, b in enumerate(batches):     # each batch = its own arrival_date folder
                if b == AGAIN:
                    paths.append(paths[-1]); continue
                path = f"{base}/data/arrival_date={DAYS[k]}"
                make_df(spark, b, template, schema).write.parquet(path)
                paths.append(path)
            out = f"{base}/out"
            if a.task == "dedup":
                mod.dedup(spark, f"{base}/data", out)
                res[name] = {"status": "ok"}
            else:
                mod.setup(spark, out)
                vers = []
                for path in paths:              # one run() per batch, version recorded after each
                    mod.run(spark, path, out)
                    vers.append(version(spark, out))
                res[name] = {"status": "ok", "versions": vers}
        except Exception as e:                  # a crash on tiny valid input = that test failed
            res[name] = {"status": "error", "error": short_error(e, a.attempt)}
        with open(f"{a.work}/unit.json", "w") as f:   # after every test: a kill keeps what's done
            json.dump(res, f, indent=1, default=str)
    spark.stop()

if __name__ == "__main__":
    main()

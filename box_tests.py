"""box_tests.py - runs the auditor's saved tests on ONE attempt's output table, inside a box (S7-17, S10).
A failed assert = the problem is present (the attempt is held).
Any other error, or a timeout = the test itself is broken: the auditor's problem, logged, no hold."""
import argparse, glob, importlib.util, json, os
from box_dedup import make_spark


def main():
    p = argparse.ArgumentParser()
    for x in ("--tests", "--table", "--out", "--events"):
        p.add_argument(x, required=True)
    a = p.parse_args()

    spark = make_spark(a.events)
    res = {}
    for path in sorted(glob.glob(f"{a.tests}/*.py")):
        name = os.path.basename(path)[:-3]
        try:
            spec = importlib.util.spec_from_file_location(name, path)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            mod.test(spark, a.table)
            res[name] = {"result": "pass"}
        except AssertionError as e:
            res[name] = {"result": "fail", "message": str(e)[:300]}
        except Exception as e:
            res[name] = {"result": "error", "message": f"{type(e).__name__}: {str(e)[:300]}"}
        with open(f"{a.out}/tests.json", "w") as f:      # after every test: a kill keeps what's done
            json.dump(res, f, indent=1)
    spark.stop()


if __name__ == "__main__":
    main()

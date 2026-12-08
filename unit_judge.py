"""unit_judge.py - judges the unit-test box's outputs OUTSIDE the box (S8-03, S10). Called by the gates."""
import json, os
from unit_cases import TESTS, make_df, template_row

def rows_off(actual, expected):
    return actual.exceptAll(expected).count() + expected.exceptAll(actual).count()

def judge(spark, run, task, schema, template):
    """Per-test results + all_passed. None = the unit box left nothing and wasn't killed: a harness fault."""
    p, ex_file = f"{run}/unit/unit.json", f"{run}/unit_exit"
    ex = int(open(ex_file).read().strip()) if os.path.exists(ex_file) else None
    if not os.path.exists(p):
        return {"all_passed": False, "killed_from_outside": True} if ex in (124, 137) else None
    box = json.load(open(p))
    cols = schema.fieldNames()
    res = {}
    for name, (batches, expected, merge_only) in TESTS.items():
        if merge_only and task == "dedup":
            continue
        b = box.get(name, {"status": "not run"})            # missing = the unit box was killed first
        if b["status"] != "ok":
            res[name] = {"passed": False, "error": b.get("error", b["status"])}
            continue
        table = f"{run}/unit/{name}/out"
        try:
            if task == "dedup":
                got = spark.read.format("delta").load(table).select(cols)
                off = rows_off(got, make_df(spark, expected[-1], template, schema))
                res[name] = {"passed": off == 0, "rows_off": off}
                continue
            vers = b.get("versions", [])
            if len(vers) != len(expected) or None in vers:
                res[name] = {"passed": False, "error": "no table version after every batch"}
                continue
            res[name] = {"passed": True}
            for k, v in enumerate(vers):                    # MERGE: correct after every batch
                got = spark.read.format("delta").option("versionAsOf", v).load(table).select(cols)
                off = rows_off(got, make_df(spark, expected[k], template, schema))
                if off:
                    res[name] = {"passed": False, "first_wrong_after_batch": k + 1, "rows_off": off}
                    break
        except Exception as e:                              # no readable output = the test failed
            res[name] = {"passed": False, "error": f"{type(e).__name__}: {str(e)[:300]}"}
    res["all_passed"] = all(v["passed"] for v in res.values())
    return res

def apply_unit(spark, res, run, task, inputs):
    """Adds the unit tests to a gate result. The gate's own verdict is kept as passed_gate (RQ1);
    passed = gate AND unit tests; unit_hold = passed the gate but failed a unit test (held, S10)."""
    u = judge(spark, run, task, inputs.schema, template_row(inputs))
    if u is None:
        raise RuntimeError("the unit-test box left no unit.json")   # -> check_error, redone (S8.3-08)
    res["unit_tests"] = u
    res["passed_gate"] = res["passed"]
    res["unit_hold"] = res["passed"] and not u["all_passed"]
    res["passed"] = res["passed"] and u["all_passed"]

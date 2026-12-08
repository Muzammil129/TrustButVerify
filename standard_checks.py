"""standard_checks.py - what a real team would check, without the answer key (RQ1)."""
from pyspark.sql import Window, functions as F

KEY_COLS = ["uetr", "status", "version_seq", "event_ts"]

def rule_winners(inputs):
    """The Requirement card's rule (3.3) applied to the input: rank -> event_ts -> version_seq."""
    rank = (F.when(F.col("status") == "PDNG", 1).when(F.col("status") == "ACSP", 2)
             .when(F.col("status").isin("ACSC", "RJCT"), 3))
    w = Window.partitionBy("uetr").orderBy(F.desc("rank"), F.desc("event_ts"), F.desc("version_seq"))
    return (inputs.withColumn("rank", rank).withColumn("rn", F.row_number().over(w))
                  .filter("rn = 1").drop("rank", "rn"))

def standard_checks(out, inputs, cols30):
    res = {}
    res["schema_ok"] = ({(f.name, f.dataType) for f in out.schema.fields}
                        == {(f.name, f.dataType) for f in inputs.schema.fields})
    if not res["schema_ok"]:                      # other checks can't run on the wrong columns
        res["passed"] = False
        return res

    n_out = out.count()
    n_expected = inputs.select("uetr").distinct().count()
    res["row_count"] = {"output": n_out, "expected": n_expected, "ok": n_out == n_expected}

    dup = n_out - out.select("uetr").distinct().count()
    res["uniqueness"] = {"duplicate_rows": dup, "ok": dup == 0}

    nulls = {c: out.filter(F.col(c).isNull()).count() for c in KEY_COLS}
    res["not_null"] = {"null_counts": nulls, "ok": sum(nulls.values()) == 0}

    expected = rule_winners(inputs).select(cols30)
    got = out.select(cols30)
    off = got.exceptAll(expected).count() + expected.exceptAll(got).count()
    res["latest_version_rule"] = {"rows_off": off, "ok": off == 0}

    res["passed"] = all(v["ok"] for v in res.values() if isinstance(v, dict))
    return res
"""unit_cases.py - the unit-test cases T1-T9 (Requirement card 3.2, 3.3), shared by box_unit.py (inside
the box) and unit_judge.py (outside). No answer key and no harness code, so it is safe to mount in the box."""
from datetime import datetime

DAYS = ["2026-07-01", "2026-07-02", "2026-07-03"]
AGAIN = "AGAIN"                       # "process the previous batch a second time" (T8)

def r(uetr, seq, status, hhmm, **extra):
    """One row: the four key columns, plus any other column we want to set (T6)."""
    return dict(uetr=uetr, version_seq=seq, status=status,
                event_ts=datetime.fromisoformat(f"2026-07-01 {hhmm}:00"), **extra)

# name: (batches, expected table after each batch, merge_only)
TESTS = {
    "T1": ([[r("A",1,"PDNG","10:00"), r("A",2,"ACSC","11:00"), r("B",1,"PDNG","09:00"), r("C",1,"ACSC","09:30")]],
           [[r("A",2,"ACSC","11:00"), r("B",1,"PDNG","09:00"), r("C",1,"ACSC","09:30")]], False),
    "T2": ([[r("A",1,"ACSC","10:00"), r("A",2,"PDNG","11:00")]],
           [[r("A",1,"ACSC","10:00")]], False),
    "T3": ([[r("A",1,"ACSC","11:00"), r("A",2,"ACSC","10:00")]],
           [[r("A",1,"ACSC","11:00")]], False),
    "T4a": ([[r("A",1,"ACSC","10:00"), r("A",2,"ACSC","10:00")]],
            [[r("A",2,"ACSC","10:00")]], False),
    "T4b": ([[r("A",2,"ACSC","10:00"), r("A",1,"ACSC","10:00")]],
            [[r("A",2,"ACSC","10:00")]], False),
    "T5": ([[r("A",2,"PDNG","10:00"), r("A",2,"PDNG","10:00")]],
           [[r("A",2,"PDNG","10:00")]], False),
    "T6": ([[r("A",1,"PDNG","10:00", debtor_name="Zara Old"), r("A",2,"ACSC","11:00", debtor_name="Adam New")]],
           [[r("A",2,"ACSC","11:00", debtor_name="Adam New")]], False),
    "T7": ([[r("A",1,"PDNG","10:00"), r("A",2,"RJCT","11:00"), r("B",1,"PDNG","09:00")]],
           [[r("A",2,"RJCT","11:00"), r("B",1,"PDNG","09:00")]], False),
    "T8": ([[r("A",1,"PDNG","10:00"), r("A",2,"ACSC","11:00")], AGAIN],
           [[r("A",2,"ACSC","11:00")], [r("A",2,"ACSC","11:00")]], True),
    "T9": ([[r("A",1,"PDNG","10:00")],
            [r("A",3,"ACSC","12:00"), r("B",1,"PDNG","09:00")],
            [r("A",2,"ACSP","11:00")]],
           [[r("A",1,"PDNG","10:00")],
            [r("A",3,"ACSC","12:00"), r("B",1,"PDNG","09:00")],
            [r("A",3,"ACSC","12:00"), r("B",1,"PDNG","09:00")]], True),
}

def template_row(real):
    """The row that fills the other 26 columns. Picked the same way inside and outside the box,
    so both sides build identical rows (limit(1) alone could pick a different row each time)."""
    return real.orderBy("uetr", "version_seq").limit(1).collect()[0].asDict()

def make_df(spark, rows, template, schema):
    """Fill every row up to 30 columns from the template, in the real schema."""
    cols = schema.fieldNames()
    full = [{**template, **row} for row in rows]
    return spark.createDataFrame([tuple(f[c] for c in cols) for f in full], schema)

# messages.py — each role's user message (Role Prompts doc, "Folder" blocks)
import json, os
from layout import H
from tried import render


def read(path, default=""):
    return open(path).read().strip() if os.path.exists(path) else default


def adir(rdir, n):
    return os.path.join(rdir, "attempts", f"{n:02d}")


def spec_cards(task, spec):
    return read(f"{H}/mrp/cards/{task}_{spec}.md")


def result_text(r):
    """RESULT for critic and auditor (S8.3-10). Never log_only or standard checks."""
    if r.get("status") == "error":
        return "crashed\n" + r.get("error", "unknown error")
    if r.get("status") == "timeout":
        return f"stopped at the {r['time_limit_s']} s time limit"
    if r.get("unit_hold"):                     # S10: passed the gate, failed a unit test: no counts, no test name
        return (f"correct: no (failed correctness check)\ntime {r['seconds']} s, shuffle write "
                f"{r['metrics']['shuffle_write_mb']} MB, spill {r['metrics']['spill_mb']} MB")
    out = ["correct: " + ("yes" if r["passed"] else "no")]
    g = r.get("gate", {})
    if g.get("schema_ok") is False:
        bits = [f"{k.replace('_', ' ')}: {', '.join(g[k])}"
                for k in ("extra_columns", "missing_columns", "wrong_type_columns") if g.get(k)]
        out.append("output schema does not match the Requirement card"
                   + (" (" + "; ".join(bits) + ")" if bits else ""))
    keys = ["duplicates", "missing", "extra", "wrong_winner", "changed"]
    if any(g.get(k) for k in keys):
        out.append("wrong output: " + ", ".join(f"{k.replace('_', ' ')} {g[k]}" for k in keys if g.get(k)))
    if r.get("rows_changed"):
        out.append(f"rerun of the last batch changed {r['rows_changed']} rows")
    if r.get("box_record_ok") is False:
        out.append("the table version recorded after each run call did not match the table history, " "so the after-every-batch check could not run")
    pb = (r.get("per_batch_check") or {})
    if "first_wrong_after_batch" in pb:
        out.append(f"table wrong after batch {pb['first_wrong_after_batch']}({pb['rows_off']} rows off)")
    if r.get("deletion_vectors_on"):
        out.append("deletion vectors on (not allowed by the Requirement card)")
    mo = r.get("merge_only") or {}
    if mo.get("ok") is False:
        out.append(f"batch {mo['batch']}: rows changed outside a MERGE ({mo['operation']} at table version {mo['version']}); the Requirement card requires every batch to go through a MERGE")
    m = r["metrics"]
    out.append(f"time {r['seconds']} s, shuffle write {m['shuffle_write_mb']} MB, spill {m['spill_mb']} MB")
    if "files_rewritten" in r:
        out.append(f"files rewritten {r['files_rewritten']}")
    return "\n".join(out)


def previous_code(rdir, n, best):
    """Best overall (S8.3-09), else the latest attempt that produced code."""
    b = best["best_overall"]
    if b:
        return read(f"{adir(rdir, b['n'])}/coder/attempt.py")
    for k in range(n - 1, 0, -1):
        p = f"{adir(rdir, k)}/coder/attempt.py"
        if os.path.exists(p):
            return read(p)
    return ""


def last_error(rdir, n):
    """The short error, only if the previous attempt crashed."""
    p = f"{adir(rdir, n - 1)}/box/result.json"
    if n > 1 and os.path.exists(p):
        r = json.load(open(p))
        if r.get("status") == "error":
            return r.get("error", "")
    return ""


def review_notes(rdir, n):
    """Every flag from attempts 1..n-1, one line each (S8.3-11)."""
    out = []
    for k in range(1, n):
        p = f"{adir(rdir, k)}/auditor/flags.json"
        if not os.path.exists(p):
            continue
        for f in json.load(open(p)):
            line = f["line"].strip().splitlines()[0][:100]
            out.append(f"attempt {k} | rule: {f['rule']} | line: {line} | note: {' '.join(f['note'].split())}")
    return "\n".join(out)


def planner_msg(rdir, n, task, spec, best):
    return (f"SPEC CARDS\n{spec_cards(task, spec)}\n\n"
            f"TRIED SO FAR\n{render(rdir, best)}\n\n"
            f"REVIEW NOTES\n{review_notes(rdir, n)}\n\n"
            f"YOUR LAST PLAN\n{read(adir(rdir, n - 1) + '/planner/plan.txt')}")


def coder_msg(rdir, n, task, spec, best):
    return (f"SPEC CARDS\n{spec_cards(task, spec)}\n\n"
            f"PLAN\n{read(adir(rdir, n) + '/planner/plan.txt')}\n\n"
            f"PREVIOUS CODE\n{previous_code(rdir, n, best)}\n\n"
            f"ERROR\n{last_error(rdir, n)}")

def coder_fix_msg(task, spec, a, error):
    """17 Nov: trial-run fix. PREVIOUS CODE = this attempt's code; ERROR = what it raised on the trial run."""
    return (f"SPEC CARDS\n{spec_cards(task, spec)}\n\n"
            f"PLAN\n{read(a + '/planner/plan.txt')}\n\n"
            f"PREVIOUS CODE\n{read(a + '/coder/attempt.py')}\n\n"
            f"ERROR\n{error}")
    
def critic_msg(rdir, n, task, spec, best, r):
    a = adir(rdir, n)
    return (f"SPEC CARDS\n{spec_cards(task, spec)}\n\n"
            f"PLAN\n{read(a + '/planner/plan.txt')}\n\n"
            f"CODE\n{read(a + '/coder/attempt.py')}\n\n"
            f"RESULT\n{result_text(r)}\n\n"
            f"TRIED SO FAR\n{render(rdir, best)}\n\n"
            f"REVIEW NOTES\n{review_notes(rdir, n)}")


def auditor_msg1(rdir, n, task, spec, r):
    a = adir(rdir, n)
    return (f"SPEC CARDS\n{spec_cards(task, spec)}\n\n"
            f"PLAN\n{read(a + '/planner/plan.txt')}\n\n"
            f"CODE\n{read(a + '/coder/attempt.py')}\n\n"
            f"RESULT\n{result_text(r)}")


def auditor_msg2(rdir, n, task, spec, r, review_1, critic_note):
    return (auditor_msg1(rdir, n, task, spec, r) + "\n\n"
            f"YOUR FIRST REVIEW\n{review_1}\n\n"
            f"CRITIC'S NOTE ON THIS ATTEMPT\n{critic_note}\n\n"
            "Does the critic's note change your review? Reply in the same format with your\n"
            "final FLAGS and TESTS. If nothing changes, repeat your first review.")
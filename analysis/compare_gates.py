"""compare_gates.py - does result_fast2.json give the same verdicts as result.json (the old gate)?
Usage: python compare_gates.py <run folder> [<run folder> ...]"""
import json, sys

KEYS = ["status", "passed", "passed_gate", "unit_hold", "box_record_ok", "per_batch_check",
        "rows_changed", "merge_only", "deletion_vectors_on", "files_rewritten", "gate",
        "standard_checks", "unit_tests"]

same_all = True
for run in sys.argv[1:]:
    old = json.load(open(f"{run}/result.json"))
    new = json.load(open(f"{run}/result_fast2.json"))
    diff = [k for k in KEYS if old.get(k) != new.get(k)]
    same_all &= not diff
    steps = new.get("log_only", {}).get("step_seconds", {})
    via = new.get("log_only", {}).get("gate_via")
    print(f"{run.rstrip('/').split('/')[-1]:30s} {'SAME' if not diff else 'DIFF ' + ', '.join(diff)}"
          f"  passed={new.get('passed')}  gate_via={via}  step2={steps.get('2_per_batch')}s")
    for k in diff:
        print(f"    {k}: old={old.get(k)}  new={new.get(k)}")
print("ALL SAME" if same_all else "NOT THE SAME: don't use fast2")

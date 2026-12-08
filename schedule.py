"""schedule.py - writes the run order for the job chain (H3 step 6, S3.1-12)."""
import json, os, random, sys
from layout import write_json

HROOT = os.environ.get("HARNESS_ROOT", os.path.expanduser("~/mrp/harness"))
MODELS = ["qwen", "glm", "deepseek"]
TASKS = ["dedup", "merge"]
REPEATS = 3
SEED = 42          # placeholder (my pick); goes in the ledger once you confirm

def build(spec, rng):
    order = []
    for r in range(1, REPEATS + 1):
        round_runs = [f"{m}_{t}_{spec}_r{r}" for m in MODELS for t in TASKS]
        rng.shuffle(round_runs)
        order += round_runs
    return order

def main():
    spec = sys.argv[1]
    path = f"{HROOT}/schedule.json"
    sched = json.load(open(path)) if os.path.exists(path) else {"seed": SEED, "specs": [], "runs": []}
    if spec in sched["specs"]:
        sys.exit(f"spec {spec} is already scheduled")
    rng = random.Random(f"{sched['seed']}-{spec}")
    sched["runs"] += build(spec, rng)
    sched["specs"].append(spec)
    write_json(path, sched)
    print(len(sched["runs"]), "runs")
    print("\n".join(sched["runs"]))

if __name__ == "__main__":
    main()
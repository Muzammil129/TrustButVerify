"""run_all.py - one job's work: go down schedule.json, run what isn't done (H3 step 6, S8.2-04)."""
import json, os, subprocess, sys

HROOT = os.environ.get("HARNESS_ROOT", os.path.expanduser("~/mrp/harness"))
MRP = os.path.dirname(os.path.abspath(__file__))
LOOP = os.environ.get("LOOP", f"{MRP}/loop.py")      # a test can swap in a fake loop

def status(name):
    p = f"{HROOT}/runs/{name}/state.json"
    return json.load(open(p))["status"] if os.path.exists(p) else "new"

def main():
    runs = json.load(open(f"{HROOT}/schedule.json"))["runs"]
    for name in runs:
        if status(name) == "done":
            continue
        model, task, spec, rep = name.split("_")
        subprocess.run([sys.executable, LOOP, model, task, spec, rep[1:]], cwd=MRP)
        if status(name) != "done":
            print(f"stopping: {name} is {status(name)}")
            sys.exit(1)
    print("all runs done")

if __name__ == "__main__":
    main()
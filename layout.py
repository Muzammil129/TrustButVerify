# layout.py — builds the harness folder tree (H3 step 5)
import glob, hashlib, json, os
from datetime import datetime
import glob, hashlib, json, os, shutil

H = os.environ.get("MRP_HOME", os.path.expanduser("~"))
ROOT = os.environ.get("HARNESS_ROOT", f"{H}/mrp/harness")
STEPS = ["planner", "coder", "box", "critic", "auditor"]


def write_json(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)            # all-or-nothing swap


def file_hashes(pattern):
    # my pick: a fingerprint of each prompt/card file, so run.json proves exactly which text was used
    out = {}
    for p in sorted(glob.glob(pattern)):
        out[os.path.basename(p)] = hashlib.sha256(open(p, "rb").read()).hexdigest()[:12]
    return out


def run_name(model, task, spec, repeat):
    return f"{model}_{task}_{spec}_r{repeat}"


def make_run(model, provider, task, spec, repeat):
    rdir = os.path.join(ROOT, "runs", run_name(model, task, spec, repeat))
    if os.path.exists(rdir):
        if json.load(open(f"{rdir}/state.json"))["status"] == "done":
            raise RuntimeError(f"{rdir} is already done; schedule.json not updated?")
        return rdir
    os.makedirs(os.path.join(rdir, "attempts"))
    os.makedirs(os.path.join(rdir, "auditor_tests"))
    write_json(f"{rdir}/run.json", {
        "model": model, "provider": provider, "task": task,
        "spec": spec, "repeat": repeat,
        "prompts": file_hashes(f"{H}/mrp/prompts/*.md"),
        "cards": file_hashes(f"{H}/mrp/cards/*.md"),
        "started": datetime.now().isoformat(timespec="seconds"),
    })
    write_json(f"{rdir}/state.json", {"last_finished": 0, "status": "running"})
    write_json(f"{rdir}/best.json", {"best_overall": None, "best_clean": None})
    write_json(f"{rdir}/held.json", [])
    open(f"{rdir}/tried_so_far.txt", "w").close()
    open(f"{rdir}/resumes.log", "w").close()
    return rdir


def make_attempt(rdir, n):
    adir = os.path.join(rdir, "attempts", f"{n:02d}")
    if os.path.exists(adir):
        shutil.rmtree(adir)          # half-filled attempt: never judged, redo from scratch
        ...
    for step in STEPS:
        os.makedirs(os.path.join(adir, step))
    return adir


if __name__ == "__main__":
    r = make_run("qwen", "vllm", "dedup", "A", 1)
    a = make_attempt(r, 1)
    print(r)
    print(a)
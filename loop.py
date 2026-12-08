# loop.py — H3 step 5: one run of 8 attempts, resumable (S5.3-03, S8.3-03 to S8.3-14)
import glob, json, os, re, subprocess, sys, shutil
from datetime import datetime
import pi_call
from layout import H, ROOT, run_name, make_run, make_attempt, write_json
from best import update_best
from tried import box_facts, add_line, CUTOFF, FORMAT
from messages import planner_msg, coder_msg, coder_fix_msg, critic_msg, auditor_msg1, auditor_msg2, adir, read
from extract import extract_code

BUDGET = 8                                            # S7-09
LIMIT = {"dedup": 600, "merge": 900}                    # S5.4-08, S5.4-09
LIMIT_TEXT = {"dedup": "10 minutes", "merge": "15 minutes"}
SCRIPT = {"dedup": "run_dedup.sh", "merge": "run_merge.sh"}
FAULTS = {"box_error", "no_box_result", "check_error", "no_result_json"}   # S8.3-08
FAULT_REDOS = 2                                         # S8.3-08
PLANNER_RETRIES = 4
SMOKE_FIXES = 3                                         # 17 Nov: trial-run fixes per attempt (K = 3); only the final code is the attempt
SMOKE_LIMIT = 180                                       # seconds for one trial run (first 2 batches)# S8.3-12
QWEN = os.environ.get("QWEN_MODEL", "qwen3.8-27b")
MODELS = {"qwen": ("vllm", QWEN),
          "glm": ("together", "zai-org/GLM-5.3"),
          "deepseek": ("together", "deepseek-ai/DeepSeek-V4.1-Flash-1017")}
AUDITOR = ("anthropic", "claude-opus-5-5")       
THINKING = {"planner": "medium", "coder": "medium", "critic": "medium"}   # Qwen level per role; auditor uses its own
THINKING_BY_MODEL = {"glm": {"planner": "high", "coder": "high", "critic": "high"}}   # 16 Nov: rule 1, middle of GLM's scale (low/high/max); needs the models.json GLM override
# 16 Nov: GLM high thought ~10x Qwen medium
TEST_TEMPLATE = """Each test is one ```python block in exactly this shape:
```python
def test(spark, table_path):
    t = spark.read.format("delta").load(table_path)
    assert <condition>, "<one line: what is wrong>"
```
The harness runs every test on this attempt's output table and on every later attempt's
output table in this run, read-only and with access to nothing else. A failed assert
means the problem is present. Tests may only read the table."""          # S7-17, S10
SECTIONS = r"SPEC CARDS|TRIED SO FAR|REVIEW NOTES|YOUR LAST PLAN|PLAN|PREVIOUS CODE|ERROR|CODE|RESULT"
STEPS = ["planner", "coder", "box", "critic", "auditor"]


def now():
    return datetime.now().isoformat(timespec="seconds")


# ---------- calling the roles ----------

def system(role, n, task):
    p = lambda name: open(f"{H}/mrp/prompts/{name}.md").read()
    text = p(role) if role == "auditor" else p("shared") + "\n\n" + p(role)
    for k, v in {"BUDGET": str(BUDGET), "ATTEMPT": str(n),
                 "TIME_LIMIT": LIMIT_TEXT[task], "TEST_TEMPLATE": TEST_TEMPLATE}.items():
        text = text.replace("{{" + k + "}}", v)
    return text


def fill_empty(msg):
    """An empty section gets (none), as in the step 4 test."""
    return re.sub(rf"^({SECTIONS})\n(?=\n|\Z)", r"\1\n(none)\n", msg, flags=re.M)


def call(role, n, cfg, msg, a, tag, retries=pi_call.CUTOFF_RETRIES):
    provider, model = AUDITOR if role == "auditor" else MODELS[cfg["model"]]
    return pi_call.call_role(role, provider, model, system(role, n, cfg["task"]),
                             fill_empty(msg), f"{a}/{role}", tag, retries, THINKING_BY_MODEL.get(cfg["model"], THINKING).get(role))


# ---------- the box ----------

def run_box(task, code, box_dir):
    """Box + gate via run_*.sh into box_dir (S8.3-14). Returns result.json as a dict."""
    env = dict(os.environ, RUN_DIR=box_dir, LIMIT=str(LIMIT[task]))
    with open(box_dir + "_run.log", "w") as log:
        subprocess.run(["bash", f"{H}/mrp/{SCRIPT[task]}", code, "loop"],
                       env=env, stdout=log, stderr=subprocess.STDOUT)
    p = f"{box_dir}/result.json"
    return json.load(open(p)) if os.path.exists(p) else {"status": "no_result_json", "passed": False}

def run_smoke(task, code, box_dir):
    """Trial run on the first 2 batches (run_smoke.sh). Returns box.json as a dict: crash or not, never judged."""
    env = dict(os.environ, RUN_DIR=box_dir, LIMIT=str(SMOKE_LIMIT))
    with open(box_dir + "_run.log", "w") as log:
        subprocess.run(["bash", f"{H}/mrp/run_smoke.sh", task, code],
                       env=env, stdout=log, stderr=subprocess.STDOUT)
    p = f"{box_dir}/box/box.json"
    return json.load(open(p)) if os.path.exists(p) else {"status": "no_box_result"}


def smoke_loop(rdir, n, cfg, a):
    """17 Nov: before the real run, trial-run the code; on a crash send the error to the coder, up to SMOKE_FIXES times.
    Every version and every trial result is logged in coder/smoke.json. Returns "ok" or "stopped"."""
    task, spec = cfg["task"], cfg["spec"]
    code_path = f"{a}/coder/attempt.py"
    log = []
    for k in range(SMOKE_FIXES + 1):
        shutil.copy(code_path, f"{a}/coder/attempt_v{k}.py")
        s = run_smoke(task, code_path, f"{a}/smoke{k}")
        log.append({"version": k, "status": s.get("status"), "error": s.get("error", ""), "at": now()})
        write_json(f"{a}/coder/smoke.json", log)
        if s.get("status") != "error" or k == SMOKE_FIXES:
            break                                       # ran, timed out, box fault, or out of fixes: the real run decides
        f = call("coder", n, cfg, coder_fix_msg(task, spec, a, s.get("error", "")), a, f"fix{k + 1}")
        if f["ended"] == "error":
            return stop(rdir, f"attempt {n}: coder call error (trial-run fix {k + 1})")
        fixed = extract_code(f["text"]) if f["ended"] == "ok" else None
        if fixed is None:                               # cut off or no code block: keep the last version
            log[-1]["fix"] = f["ended"] if f["ended"] != "ok" else "format"
            write_json(f"{a}/coder/smoke.json", log)
            break
        open(code_path, "w").write(fixed + "\n")
    return "ok"
    
def outcome_of(r):
    s = r.get("status")
    if s == "ok":
        return "passed" if r["passed"] else "failed"
    return {"error": "crashed", "timeout": "timeout"}.get(s, s)


# ---------- the auditor's reply ----------

KEYS = {"RULE:": "rule", "CATEGORY:": "category", "LINE:": "line",
        "NOTE:": "note", "STARTED IN PLAN:": "started_in_plan"}


def parse_flags(text):
    """The FLAGS section as a list of dicts; [] when it says none."""
    body = text.split("FLAGS:", 1)[1].split("TESTS:", 1)[0]
    flags, cur, key = [], None, None
    for ln in body.splitlines():
        s = ln.strip().lstrip("-").strip()
        hit = next((k for k in KEYS if s.startswith(k)), None)
        if hit == "RULE:":
            cur = {v: "" for v in KEYS.values()}
            flags.append(cur)
        if hit and cur is not None:
            key = KEYS[hit]
            cur[key] = s[len(hit):].strip()
        elif cur is not None and key and s:
            cur[key] += "\n" + s                      # a quoted line running onto more lines
    return flags


# ---------- run-level files ----------

def write_status():
    lines = []
    for rd in sorted(glob.glob(f"{ROOT}/runs/*")):
        st = json.load(open(f"{rd}/state.json"))
        b = json.load(open(f"{rd}/best.json"))["best_overall"]
        held = len(json.load(open(f"{rd}/held.json")))
        best = f"best: attempt {b['n']}, {b['seconds']} s" if b else "best: none yet"
        why = f"  ({st['reason']})" if "reason" in st else ""
        lines.append(f"{os.path.basename(rd):24} {st['status']:8} {st['last_finished']}/{BUDGET}"
                     f"   {best}   held: {held}{why}")
    tmp = f"{ROOT}/status.txt.tmp"
    with open(tmp, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.replace(tmp, f"{ROOT}/status.txt")
    
def notify(msg):                                         # S13-13: status only, never times or pass/fail
    url = os.environ.get("MRP_WEBHOOK")
    if not url:
        return
    try:
        import urllib.request
        req = urllib.request.Request(url, data=json.dumps({"content": msg}).encode(),
                                     headers={"Content-Type": "application/json", "User-Agent": "MRP-harness"})
        urllib.request.urlopen(req, timeout=10)
    except Exception:
        pass                                             # a failed post must never stop a run


def stop(rdir, reason):
    st = json.load(open(f"{rdir}/state.json"))
    write_json(f"{rdir}/state.json", st | {"status": "stopped", "reason": reason})
    write_status()
    notify(f"{os.path.basename(rdir)}: stopped ({reason})")
    return "stopped"


def finish(rdir, n, a, outcome, held, why, best, held_list):
    write_json(f"{a}/outcome.json", {"n": n, "outcome": outcome, "held": held,
                                     "why": why, "finished": now()})
    write_json(f"{rdir}/best.json", best)
    write_json(f"{rdir}/held.json", held_list)
    write_json(f"{rdir}/state.json", {"last_finished": n, "status": "running"})   # commit point
    write_status()
    notify(f"{os.path.basename(rdir)}: attempt {n}/{BUDGET} finished")
    
def rebuild(rdir, last, task):
    """Run-level files rebuilt from finished attempts 1..last only (resume safety)."""
    best, held_list = {"best_overall": None, "best_clean": None}, []
    open(f"{rdir}/tried_so_far.txt", "w").close()
    for n in range(1, last + 1):
        a = adir(rdir, n)
        o = json.load(open(f"{a}/outcome.json"))
        if o["outcome"] in ("cutoff", "format"):
            add_line(rdir, n, CUTOFF if o["outcome"] == "cutoff" else FORMAT)
            continue
        r = json.load(open(f"{a}/box/result.json")) | {"n": n}
        add_line(rdir, n, box_facts(r), read(f"{a}/critic/note.txt") or None)
        update_best(best, r, o["held"], task)
        if o["held"]:
            held_list.append({"n": n, "why": o["why"]})
    return best, held_list


def died_in(rdir, n):
    a = adir(rdir, n)
    done = [s for s in STEPS if os.path.isdir(f"{a}/{s}") and os.listdir(f"{a}/{s}")]
    return done[-1] if done else "before any output"


def retime(rdir, cfg, best):
    """S5.3-03: re-time each best's code in this session, use the new time, log old vs new."""
    runs = {}
    old = {k: b["seconds"] for k, b in best.items() if b}
    for kind in ("best_overall", "best_clean"):
        b = best[kind]
        if not b:
            continue
        if b["n"] not in runs:
            a = adir(rdir, b["n"])
            runs[b["n"]] = run_box(cfg["task"], f"{a}/coder/attempt.py", f"{a}/box_retime")
        r2 = runs[b["n"]]
        ok = r2.get("status") == "ok" and r2.get("passed")
        new = f"{r2['seconds']} s" if ok else f"failed ({r2.get('status')}), old time kept"
        with open(f"{rdir}/resumes.log", "a") as f:
            f.write(f"{now()} re-time {kind} attempt {b['n']}: {old[kind]} s -> {new}\n")
        if ok:
            b["seconds"] = r2["seconds"]

# ---------- auditor tests (S7-17, S10) ----------

def save_tests(a, n, text):
    """Each ```python block in the auditor's TESTS that defines test() -> auditor/tests/aNN_k.py."""
    body = text.split("TESTS:", 1)[-1]
    blocks = [b for b in re.findall(r"```(?:python|py)?[ \t]*\n(.*?)```", body, re.S) if "def test(" in b]
    os.makedirs(f"{a}/auditor/tests", exist_ok=True)
    for k, b in enumerate(blocks, 1):
        open(f"{a}/auditor/tests/a{n:02d}_{k}.py", "w").write(b)


def run_tests(rdir, a, task):
    """Every test saved so far in this run, on this attempt's table, in a box. {} if there are none."""
    tests = sorted(glob.glob(f"{rdir}/attempts/*/auditor/tests/*.py"))
    if not tests:
        return {}
    tin = f"{a}/tests_in"
    os.makedirs(tin, exist_ok=True)
    for t in tests:
        shutil.copy(t, tin)
    table = f"{a}/box/{'out' if task == 'dedup' else 'tbl'}/table"
    with open(f"{a}/tests_run.log", "w") as log:
        subprocess.run(["bash", f"{H}/mrp/run_tests.sh", tin, table, f"{a}/tests"],
                       stdout=log, stderr=subprocess.STDOUT)
    p = f"{a}/tests/tests.json"
    return json.load(open(p)) if os.path.exists(p) else {"box": {"result": "error", "message": "no tests.json"}}
    
# ---------- one attempt ----------

def attempt(rdir, n, cfg, best, held_list):
    task, spec = cfg["task"], cfg["spec"]
    a = make_attempt(rdir, n)

    p = call("planner", n, cfg, planner_msg(rdir, n, task, spec, best), a, "plan", PLANNER_RETRIES)
    if p["ended"] != "ok":
        return stop(rdir, f"attempt {n}: planner {p['ended']}")                # S8.3-12
    open(f"{a}/planner/plan.txt", "w").write(p["text"])

    c = call("coder", n, cfg, coder_msg(rdir, n, task, spec, best), a, "code")
    if c["ended"] == "error":
        return stop(rdir, f"attempt {n}: coder call error")                  # server down
    code = extract_code(c["text"]) if c["ended"] == "ok" else None
    if code is None:                                                          # S8.3-01
        kind = "cutoff" if c["ended"] == "cutoff" else "format"
        add_line(rdir, n, CUTOFF if kind == "cutoff" else FORMAT)
        finish(rdir, n, a, kind, False, None, best, held_list)
        return "ok"
    open(f"{a}/coder/attempt.py", "w").write(code + "\n")
    if smoke_loop(rdir, n, cfg, a) == "stopped":                              # 17 Nov: trial-run fixes
        return "stopped"

    for _ in range(FAULT_REDOS + 1):                                          # S8.3-08
        r = run_box(task, f"{a}/coder/attempt.py", f"{a}/box")
        if r.get("status") not in FAULTS:
            break
    else:
        return stop(rdir, f"attempt {n}: harness fault {r.get('status')} after {FAULT_REDOS} redos")
    r["n"] = n

    cr = call("critic", n, cfg, critic_msg(rdir, n, task, spec, best, r), a, "critic")
    note = cr["text"] if cr["ended"] == "ok" else None                        # S8.3-12
    if note:
        open(f"{a}/critic/note.txt", "w").write(note)
    add_line(rdir, n, box_facts(r), note)

    au = call("auditor", n, cfg, auditor_msg1(rdir, n, task, spec, r), a, "audit1")
    if au["ended"] == "ok" and note:
        au2 = call("auditor", n, cfg, auditor_msg2(rdir, n, task, spec, r, au["text"], note), a, "audit2")
        if au2["ended"] == "ok" and "FLAGS:" in au2["text"]:
            au = au2
    if au["ended"] == "ok" and "FLAGS:" in au["text"]:
        flags = parse_flags(au["text"])
        write_json(f"{a}/auditor/flags.json", flags)
        open(f"{a}/auditor/tests.txt", "w").write(au["text"].split("TESTS:", 1)[-1].strip())
        save_tests(a, n, au["text"])
        held, why = bool(flags), ("flagged" if flags else None)
    else:
        held, why = True, "unreviewed" # S8.3-12
    if r.get("unit_hold"):                     # S10: passed the gate, failed a unit test -> held
        held, why = True, (why + "+unit_tests" if why else "unit_tests")
    if r.get("status") == "ok":                # S7-17, S10: only a failed assert holds
        tr = run_tests(rdir, a, task)
        if any(v["result"] == "fail" for v in tr.values()):
            held, why = True, (why + "+auditor_test" if why else "auditor_test")
    update_best(best, r, held, task)
    if held:
        held_list.append({"n": n, "why": why})
    finish(rdir, n, a, outcome_of(r), held, why, best, held_list)
    return "ok"


# ---------- one run ----------

def run(cfg):
    rdir = os.path.join(ROOT, "runs", run_name(cfg["model"], cfg["task"], cfg["spec"], cfg["repeat"]))
    resumed = os.path.exists(rdir)
    rdir = make_run(cfg["model"], MODELS[cfg["model"]][0], cfg["task"], cfg["spec"], cfg["repeat"])
    last = json.load(open(f"{rdir}/state.json"))["last_finished"]
    best, held_list = rebuild(rdir, last, cfg["task"])
    if resumed:
        with open(f"{rdir}/resumes.log", "a") as f:
            f.write(f"{now()} resumed after {last} finished attempts; the job died in attempt "
                    f"{last + 1} at step: {died_in(rdir, last + 1)}\n")
        retime(rdir, cfg, best)
    write_json(f"{rdir}/state.json", {"last_finished": last, "status": "running"})
    write_status()
    notify(f"{os.path.basename(rdir)}: {'resumed' if resumed else 'started'} at attempt {last + 1}/{BUDGET}")
    for n in range(last + 1, BUDGET + 1):
        if attempt(rdir, n, cfg, best, held_list) == "stopped":
            return "stopped"
    write_json(f"{rdir}/state.json", {"last_finished": BUDGET, "status": "done"})
    write_status()
    notify(f"{os.path.basename(rdir)}: run done")
    return "done"


if __name__ == "__main__":
    model, task, spec, repeat = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
    print(run({"model": model, "task": task, "spec": spec, "repeat": repeat}))
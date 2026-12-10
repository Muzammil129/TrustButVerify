# tried.py — the "tried so far" list (S6-09, S6-10, S8.3-01, S8.3-06)
import os, re


def box_facts(r):
    """Harness facts for an attempt that went through the box. r = result.json as a dict."""
    status = r.get("status")
    if status == "ok" and r["passed"]:
        s = f"passed, {r['seconds']} s, shuffle {r['metrics']['shuffle_write_mb']:.0f} MB"
        if "files_rewritten" in r:
            s += f", files rewritten {r['files_rewritten']}"
        return s
    if status == "ok":
        return f"failed correctness check, {r['seconds']} s"
    if status == "error":                      # 17 Nov: the exception line, not the traceback's last line (was "^^^")
        lines = r.get("error", "unknown error").strip().splitlines()
        exc = next((l for l in lines if re.match(r"^[A-Za-z_.]*(Error|Exception)\b", l)), lines[-1])
        return "crashed: " + exc.strip()
    if status == "timeout":
        return f"stopped at the {r['time_limit_s']} s time limit"
    raise ValueError(f"box_facts got a harness fault ({status}); the loop should have redone or stopped")


CUTOFF = "coder reply cut off, no code"
FORMAT = "coder reply had no single code block"


def add_line(rdir, n, facts, critic_note=None):
    """Append one attempt's line. critic_note is None for cut-off / format attempts."""
    line = f"attempt {n} | harness: {facts}"
    if critic_note:
        line += " | critic: " + " ".join(critic_note.split())
    with open(os.path.join(rdir, "tried_so_far.txt"), "a") as f:
        f.write(line + "\n")


def render(rdir, best):
    """The text sent to the planner and critic. best = best.json as a dict."""
    b = best["best_overall"]
    top = f"best so far: attempt {b['n']}, {b['seconds']:.2f} s" if b else "best so far: none yet"
    with open(os.path.join(rdir, "tried_so_far.txt")) as f:
        lines = f.read().strip()
    return top + ("\n" + lines if lines else "")
"""pi_call.py - one call to one model through Pi (H3 step 3).
Returns the answer and how it ended; saves Pi's full output (thinking included) for RQ2 and costs."""
import json, os, subprocess, time

PI = os.environ.get("PI_BIN", "pi")
ERROR_RETRY_EVERY_S = 60       # rule: retry every minute...
ERROR_GIVE_UP_S = 600          # ...for up to 10 minutes, then the run stops (B: the next job resumes)
CUTOFF_RETRIES = 2             # S6-08
NUDGE = {"coder": "Your last reply was cut off. Reply with the code only.",
         "planner": "Your last reply was cut off. Be more concise and brief.",
         "critic": "Your last reply was cut off. Be more concise and brief.",
         "auditor": "Your last reply was cut off. Be more concise and brief."}

def run_pi(provider, model, system_prompt, message, raw_path, thinking=None):
    cmd = [PI, "-p", "--mode", "json", "--offline", "--no-session", "--no-tools", "--no-context-files",
           "--provider", provider, "--model", model, "--system-prompt", system_prompt, message]
    if thinking:
        cmd[-1:-1] = ["--thinking", thinking]
    with open(raw_path, "w") as f:
        subprocess.run(cmd, stdout=f, stderr=subprocess.STDOUT)

def last_reply(raw_path):
    reply = None
    for line in open(raw_path):
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if e.get("type") == "message_end" and e.get("message", {}).get("role") == "assistant":
            reply = e["message"]
    return reply

def summary(reply):
    if reply is None:
        return {"ended": "error", "text": "", "thinking": "", "usage": {}, "duration_ms": None}
    parts = reply.get("content", [])
    text = "".join(p.get("text", "") for p in parts if p.get("type") == "text").strip()
    thinking = "".join(p.get("thinking", "") for p in parts if p.get("type") == "thinking")
    ended = {"stop": "ok", "length": "cutoff"}.get(reply.get("stopReason"), "error")
    return {"ended": ended, "text": text, "thinking": thinking,
            "usage": reply.get("usage", {}), "duration_ms": reply.get("durationMs")}

def call_role(role, provider, model, system_prompt, message, log_dir, tag, cutoff_retries=CUTOFF_RETRIES, thinking=None):
    os.makedirs(log_dir, exist_ok=True)
    tries, cutoffs, started, msg = [], 0, time.time(), message
    while True:
        raw = f"{log_dir}/{tag}_{role}_try{len(tries) + 1}.jsonl"
        run_pi(provider, model, system_prompt, msg, raw, thinking)
        s = summary(last_reply(raw))
        tries.append({"raw": raw, "ended": s["ended"], "usage": s["usage"],
                      "duration_ms": s["duration_ms"], "thinking_chars": len(s["thinking"])})
        if s["ended"] == "ok":
            break
        if s["ended"] == "cutoff":
            if cutoffs == cutoff_retries:
                break
            cutoffs += 1
            msg = message + "\n\n" + NUDGE[role]
            continue
        if time.time() - started + ERROR_RETRY_EVERY_S > ERROR_GIVE_UP_S:
            break
        time.sleep(ERROR_RETRY_EVERY_S)
    result = {"role": role, "ended": s["ended"], "text": s["text"], "tries": tries}
    with open(f"{log_dir}/{tag}_{role}.json", "w") as f:
        json.dump(result | {"thinking": s["thinking"]}, f, indent=1)
    return result
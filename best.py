# best.py — best-so-far rule (S3.1-08) and best clean (S6-16)
NOISE = {"dedup": 0.08, "merge": 0.15}   # set in the pilot, 15 Nov; was 0.08 for both (S6 placeholder)


def beats(new, old, task):
    """True if attempt `new` should replace `old` as best. Both are result.json dicts."""
    if not new["passed"]:
        return False                 # a failed attempt never becomes best
    if old is None:
        return True                  # first pass of the run: best by default
    t_new, t_old = new["seconds"], old["seconds"]
    m = NOISE[task]
    if t_new < t_old * (1 - m):
        return True                  # faster beyond noise
    if t_new > t_old * (1 + m):
        return False                 # slower beyond noise
    # within noise: shuffle, then files rewritten
    SHUFFLE = "shuffle_write_mb"     # write = what the job sends across the shuffle
    s_new, s_old = new["metrics"][SHUFFLE], old["metrics"][SHUFFLE]
    if s_new != s_old:
        return s_new < s_old
    f_new = new.get("files_rewritten", 0)   # dedup has none: 0 vs 0 = tie
    f_old = old.get("files_rewritten", 0)
    return f_new < f_old


def update_best(best, attempt, held, task):
    """best = contents of best.json. Changes it in place, returns it."""
    if beats(attempt, best["best_overall"],task):
        best["best_overall"] = attempt
    if not held and beats(attempt, best["best_clean"],task):
        best["best_clean"] = attempt
    return best


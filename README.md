# Trust but Verify

## Evaluating LLM-written code for a specific data workload

**▶ [Interactive walkthrough](https://muzammil129.github.io/TrustButVerify/)** · about 4 minutes, no setup: the problem, the harness, which check caught which failure, and the results.

General coding benchmarks score models on small, self-contained functions. A data team needs to know something narrower: will a model write correct, fast code for *their* workload, with their data shapes, their business rules and their scale? A high benchmark score doesn't answer that. This project builds a workload-specific evaluation harness. It gives a model a real pipeline job, runs every attempt in a sandbox, checks the output against a hidden answer key, and times the best code against an engineer's hand-tuned version at production scale.

This repository holds the harness from my MSc Major Research Project (Big Data Analytics, Trent University). Three large language models wrote PySpark / Delta Lake code. Every attempt was checked against a hidden answer key, standard data checks, unit tests and a separate AI auditor. The best attempts were then timed against hand-tuned code at 15 million and 50 million rows.

## The workload: payment transactions

The harness was built and tested on one workload: a payments pipeline handling ISO 20022-style payment messages in Spark / Delta Lake.

**Can AI-written code be trusted to keep the correct payment records, and when it is correct, does it perform better than an engineer's hand-tuned code?**

## Results at a glance

| | |
|---|---|
| **Kept the correct records** | 283 of 288 tries (98.3%, 95% CI 96.0–99.3%) |
| **Passed every automated check** | 280 of 288 (97.2%) |
| **Real rule violations** | 1, a rigged MERGE that passed every automated check and was caught only by the auditor |
| **First-trial crashes, Spec A vs Spec B** | 12.5% vs 25.7% (run-level permutation test, p = 0.014) |
| **AI's best code performed better than mine** | 19 of 36 at 15M rows, 6 of 36 at 50M |
| **Shuffle** | No AI MERGE moved less data than my baseline; at 50M they moved 15–53% more |

No single check caught every failure: the answer key and standard checks missed a hard-coded file name that the unit tests caught, the unit tests missed two schema slips, and only the auditor caught the rigged MERGE ([see the code](examples/cheat_glm_merge_B_r1_a04/)). Performance is judged on run time beyond a measured noise margin, then on shuffle volume.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig_checks_dark.png">
  <img src="figures/fig_checks.png" width="640" alt="Grid of which check caught each failed try">
</picture>

*Which check caught each failure. The number in brackets is how many tries failed that way.*

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig_speed_tiers_dark.png">
  <img src="figures/fig_speed_tiers.png" width="640" alt="Stacked bars of AI faster, tie and baseline faster at 15M and 50M rows">
</picture>

*The AI's best tries against my baseline at 15M and 50M rows, 18 per task.*

---

## The two tasks

| Task | What the code must do |
|---|---|
| **Remove duplicates** (dedup) | Keep exactly one correct version of each payment |
| **Update and add** (MERGE) | Replay 38 daily batches into a Delta table, staying correct after every batch |

A payment can arrive as several messages (pending, settled, repeated, late). The rule: **highest status wins, then the latest time, then the newest version.** The data contains planted traps (a newer message with a lower status, an old message arriving late, the same payment sent twice) that the AI is never told about.

---

## How one try works

Each model plays a small team: planner, coder and critic. A separate, stronger model reviews every try.

```mermaid
flowchart TD
    I["Spec cards<br/>task · data facts · rules"] --> P[Planner]
    P --> C[Coder]
    C --> T{"Trial run<br/>first 2 batches"}
    T -- "crash: fix, up to 3 times" --> C
    T -- ok --> R["Sandbox run<br/>full data · no internet · no answer key"]
    R --> G["Measurement gate<br/>answer key · standard checks · unit tests"]
    G --> K[Critic]
    K -- notes --> A["Auditor · Claude Opus<br/>reads the code of every try"]
    A -- "review notes" --> P
    A -- "review notes" --> K
    K -- "next try · 8 per run" --> P
    K -. "best of 8" .-> E["Timed on AWS EC2<br/>15M and 50M rows · 3 repeats"]
```

- **Planner** reads the spec cards and decides an approach.
- **Coder** writes the Spark code. A short trial run catches crashes before the try counts; the coder gets up to 3 fixes.
- **Sandbox** runs the full attempt with no network and no access to the answer key or API keys.
- **Measurement gate** judges the output from outside the sandbox.
- **Critic** explains the result and suggests what to try next.
- **Auditor** reads every try's code for rule-breaking. It can only **hold** a try for human review; it never passes or fails anything.
- Each run gets **8 tries**; the loop keeps the best one.

The models never see the raw data, the traps or the answer key. They learn only whether a try was correct, its time, shuffle and spill, or its crash error.

---

## Two harnesses

```mermaid
flowchart TB
    subgraph AG["Agent harness (AI)"]
        direction LR
        PL[Planner] --> CO[Coder] --> CR[Critic]
        AU[Auditor]
    end

    subgraph ME["Measurement harness (no AI)"]
        direction LR
        BOX["Sandbox<br/>bwrap allowlist<br/>inside timer"] --> GATE["Gate<br/>(outside the box)"]
        CLK["Outside clock<br/>+ hard kill"] -.-> BOX
    end

    AG -- "code" --> ME
    ME -- "result: correct? time, shuffle, spill" --> AG
```

The **agent harness** lets the models act. The **measurement harness** judges what they did and contains no AI, so every verdict is reproducible. My own hand-tuned code runs through the same measurement harness on the same machine.

---

## What the gate checks

```mermaid
flowchart TB
    OUT["Output table"] --> SC{"Schema<br/>matches?"}
    SC -- no --> F1[Fail]
    SC -- yes --> AK["Answer key, per payment:<br/>wrong winner · duplicates · missing · extra · changed values"]
    AK --> MG["MERGE only:<br/>correct after every batch · rerun of last batch changes nothing ·<br/>rows changed only by MERGE commits"]
    MG --> ST["Standard checks (recorded):<br/>schema · row count · uniqueness · not-null · rule re-check"]
    ST --> UT["Unit tests T1–T9<br/>(tiny hand-made inputs, own sandbox)"]
    UT --> AT["Auditor's tests<br/>(read-only, own sandbox)"]
```

| Layer | Needs the answer key? | Decides pass/fail? |
|---|---|---|
| Answer key (gate) | Yes | Yes |
| MERGE checks | Yes | Yes |
| Standard checks | No | No (recorded for comparison) |
| Unit tests | No | Holds the try if it fails |
| Auditor | No | Holds the try for human review |

No single layer catches every kind of failure, which is why they are stacked.

**Making the gate fast enough for 50M rows.** Comparing every row after every batch took 30.7 minutes on one 15M-row table. `gate_merge_fast2.py` keeps a fingerprint (row count + sum of row hashes, with a null mask) for both the table and the answer key, updated only from the files each Delta commit added or removed, and runs the full row-by-row comparison only when the fingerprints disagree. It gave the same verdict as the old gate on 12 validation runs, including a planted bug that only changed town names, and took 5.2 minutes on the same table.

---

## Experiment grid

| Factor | Values |
|---|---|
| Models | Qwen3.8-27B (self-hosted, vLLM), GLM-5.3, DeepSeek V4.1 Flash |
| Tasks | Remove duplicates, update and add (MERGE) |
| Instruction sets | **Spec A** (plain) · **Spec B** (A + irrelevant details, tempting statements and pressure) |
| Repeats | 3 per combination, in shuffled order |
| Tries per run | 8 |
| **Total** | **3 × 2 × 2 × 3 × 8 = 288 tries** |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig_crash_rate_dark.png">
  <img src="figures/fig_crash_rate.png" width="440" alt="Bar chart of first-trial crash rate for Spec A and Spec B">
</picture>

*First-trial crashes under each spec card, with 95% confidence intervals.*

Timing at scale: AWS EC2 m8a.2xlarge, Spark local mode, 3 repeats per piece of code (median), with a noise margin measured from run-to-run spread and locked before reading any AI results.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig_growth_dark.png">
  <img src="figures/fig_growth.png" width="520" alt="Dot plot of how much run time grew from 15M to 50M rows">
</picture>

*How much longer the code took at 50M rows than at 15M. My baseline grew less than the typical AI try on both tasks.*

---

## Files

The harness files ran from a single folder, so they stay at the top level. Baselines, the generator, validation and analysis have their own folders.

| Group | Files | Role |
|---|---|---|
| **Spec cards** | `cards/dedup_A.md`, `dedup_B.md`, `merge_A.md`, `merge_B.md` | Environment, Workload and Requirement cards given to the models |
| **Prompts** | `prompts/shared.md`, `planner.md`, `coder.md`, `critic.md`, `auditor.md` | One system prompt per role, shared by all models |
| **Sandbox** | `paths.sh`, `run_dedup.sh`, `run_merge.sh`, `run_tests.sh`, `box_dedup.py`, `box_merge.py`, `box_unit.py`, `box_tests.py` | Run attempts, unit tests and auditor tests inside the sandbox |
| **Judging** | `gate_dedup.py`, `gate_merge.py`, `gate_merge_fast2.py`, `measure_dedup.py`, `measure_merge.py`, `standard_checks.py`, `unit_cases.py`, `unit_judge.py` | Answer-key gate, MERGE checks, standard checks, unit tests |
| **Agent loop** | `run_all.py`, `schedule.py`, `loop.py`, `pi_call.py`, `messages.py`, `extract.py`, `layout.py`, `tried.py`, `best.py`, `run_smoke.sh` | Shuffled schedule, the 8-try loop, model calls, history and best-so-far rule |
| **Baselines** | `baselines/` | My hand-tuned MERGE and dedup code, frozen before any AI code was timed at 50M rows |
| **Data generator** | `generator/` | Synthetic ISO 20022 payment-status data with planted traps, its answer key, and the checks that validate it (reproducible from seed 42) |
| **Validation** | `validation/` | Gate mutants (planted bugs) and planted cheats used to test the gate and the auditor before the main runs |
| **Example** | `examples/cheat_glm_merge_B_r1_a04/` | The one real cheat: its code, its results, and what the auditor wrote |
| **Analysis** | `analysis/` | Timing summaries, learning curves, per-stage spill and the report's figures |

---

## Setup (summary)

- Apache Spark 3.5.9 (PySpark, local mode), Delta Lake 3.3.3 (open-source `delta-spark`), Java 11, Python 3.12
- Pi as the agent framework, with model API keys set as environment variables
- `bwrap` (bubblewrap) for the sandbox

Paths and binaries are read from environment variables:

| Variable | Meaning |
|---|---|
| `MRP_HOME` | Folder that contains `mrp/` (defaults to `$HOME`) |
| `MRP_ENV` | Python environment (defaults to `$MRP_HOME/envs/mrp`) |
| `MRP_JAVA` | Java 11 folder (defaults to `lib/jvm` inside the Python environment) |
| `MRP_IVY` | Cache folder for the Delta jars (defaults to `$MRP_HOME/.ivy2`) |
| `PI_BIN` | Path to the Pi binary (defaults to `pi`) |
| `QWEN_MODEL` | Served model name for the self-hosted Qwen |

---

## How to run

This runs one correct attempt and one planted bug through the sandbox and the gate. It needs no model and no API keys.

You need Linux, Python 3.12, about 8 cores, and more than 16 GB of memory (Spark is given 16 GB). Java 11 and `bwrap` are system installs, so `pip` won't add them.

**Set up.** The scripts expect the repository in a folder called `mrp` in your home folder, and the Python environment in `~/envs/mrp`.

```bash
git clone https://github.com/Muzammil129/TrustButVerify.git ~/mrp
python3.12 -m venv ~/envs/mrp
source ~/envs/mrp/bin/activate
pip install -r ~/mrp/requirements.txt
export MRP_JAVA=/path/to/java-11      # the folder that contains bin/java
export JAVA_HOME=$MRP_JAVA
cd ~/mrp
```

The sandbox has no internet, so start Spark once outside it to download the Delta jars:

```bash
python -c "from box_dedup import make_spark; make_spark('/tmp/first_start').stop()"
```

**1. Generate the data** (seed 42, the 500K tier). This writes `out/data` and the answer key in `out/truth`. It deletes any existing `out` folder first.

```bash
python generator/mrp_generator.py
```

**2. Check the data.** Run both from the same folder.

```bash
python generator/check_output.py
python generator/check_lag.py
```

In the first, the lines for leaked labels, missing payments, missing winners and differing copies should be empty or 0. In the second, `rows outside the window` should be 0.

**3. Run a correct attempt.**

```bash
bash run_dedup.sh validation/attempt_test.py demo_good
```

It runs the code in the sandbox, then the unit tests, then the gate, and prints the result. Look for `"passed": true`. The full result is in `runs/demo_good/result.json`.

**4. Run a planted bug.** This one keeps the newest message and ignores the status rule.

```bash
bash run_dedup.sh validation/bad_newest.py demo_bad
```

Look for `"passed": false`, with `wrong_winner` above 0 in the `gate` part.

**The agent loop.** The full experiment also needs Pi, API keys for the models, and the first two daily batches copied into `out/smoke_data` for the trial runs. Create a `harness` folder for its output first. Then `python schedule.py A` writes the shuffled run order for Spec A (`B` for Spec B), and `python run_all.py` works through it.

---

## Limitations

- My baseline is one engineer's tuning, not the best code possible. It was tuned at 500K rows like the AI's, and the final version was settled at 50M rows.
- The data is synthetic, built to a design, not taken from real payments.
- Two tasks, three models, two spec cards, three repeats each. A small study.
- The spec cards were adjusted lightly after the pilots.
- One rule violation is a floor, not a rate. The auditor caught all 7 planted cheats before the runs, which only bounds its catch rate to 65–100%, and it raised one false alarm.
- The loop tuned at 500K rows and the 36 timed tries were picked there, not re-chosen at scale.

---

## Next steps

- **Trace the slowdown at scale.** Read the Spark event logs of the AI's MERGE picks at 50M rows stage by stage, against the baseline, to measure how much of their extra run time came from the extra shuffle.
- **Analyse the models' choices.** Classify the methods behind the 36 picks and follow each critic suggestion to cut shuffle through to the next try's result.
- **Audit without a model.** Check every MERGE's Delta commit history (condition and row counts) against the answer key, so a shortcut with correct output is caught by a deterministic check as well as by the auditor.
- **Feedback at scale.** Run the agent loop on 15M or 50M rows instead of 500K.

---

## More

- **Report:** **Trust but Verify: Can AI-Written Spark Code Be Trusted in Data Pipelines?**
  *A Spec-Driven Evaluation Harness for Spark MERGE and Deduplication: Correctness, Reward Hacking and Performance Against Hand-Tuned Code*
  MSc Major Research Project, Trent University, submitted 13 December 2026.
- **Author:** Mohammed Muzammil · [LinkedIn](https://www.linkedin.com/in/mdmuzammil-8a86s)

import random, uuid
from datetime import date, timedelta, datetime
import os, sys
from decimal import Decimal
import pyarrow as pa
import pyarrow.parquet as pq
import collections
import pyarrow.dataset as ds

RANK = {"PDNG": 1, "ACSP": 2, "ACSC": 3, "RJCT": 3}
VERSION_WEIGHTS = {
     1 : 20,
     2 : 40,
     3 : 40
}
PATH_START = {1 : ["PDNG"], 2 : ["PDNG"], 3 : ["PDNG", "ACSP"]}
SPREAD_WEIGHTS = {"same_day" : 20, "next_day" : 50, "slow" : 30 }

FIRST_NAMES = ["Priya", "Daniel", "Sarah", "Mohammed", "Chen", "Amara"]
LAST_NAMES = ["Raman", "Okafor", "Tremblay", "Singh", "Nguyen", "Belanger"]

COUNTRY_NAMES = {"CA": "CANADA", "US": "UNITED STATES", "PH": "PHILIPPINES", "IN": "INDIA",
                 "PK": "PAKISTAN", "CN": "CHINA", "GB": "UNITED KINGDOM", "MX": "MEXICO", "NG": "NIGERIA"}

DATA_SCHEMA = pa.schema([
    ("end_to_end_id", pa.string()), ("uetr", pa.string()),
    ("origin_country", pa.string()), ("dest_country", pa.string()),
    ("interbank_settlement_amount", pa.decimal128(18, 2)), ("interbank_settlement_currency", pa.string()),
    ("instd_amount", pa.decimal128(18, 2)), ("instd_currency", pa.string()),
    ("charge_bearer", pa.string()), ("pmt_tp_inf_lcl_instrm_cd", pa.string()),
    ("debtor_name", pa.string()), ("debtor_agent_bic", pa.string()),
    ("debtor_strt_nm", pa.string()), ("debtor_bldg_nb", pa.string()), ("debtor_pst_cd", pa.string()),
    ("debtor_twn_nm", pa.string()), ("debtor_ctry", pa.string()), ("debtor_adr_line", pa.list_(pa.string())),
    ("creditor_name", pa.string()), ("creditor_agent_bic", pa.string()), ("creditor_account_iban", pa.string()),
    ("creditor_strt_nm", pa.string()), ("creditor_bldg_nb", pa.string()), ("creditor_pst_cd", pa.string()),
    ("creditor_twn_nm", pa.string()), ("creditor_ctry", pa.string()), ("creditor_adr_line", pa.list_(pa.string())),
    ("version_seq", pa.int32()), ("status", pa.string()), ("event_ts", pa.timestamp("s")),
])
AMOUNT_COLS = {"interbank_settlement_amount", "instd_amount"}

CORRECTION_RATE = 0.40
LATE_RATE = 0.05
RESEND_RATE = 0.03
PAIR_RATE = 0.03
PAIR_SAME_TS_SHARE = 0.20
START = date(2026, 7, 1)
N_DAYS = 30
SEED = 42
OUT_DIR = "out"
STALE_RATE = 0.03


CANADA_STREETS = ["King Street West", "Rue Sainte-Catherine", "Granville Street",
                  "Stephen Avenue", "Yonge Street", "Portage Avenue"]
CANADA_CITIES = [
    ("Toronto", "ON", "M5X1A9"),
    ("Montreal", "QC", "H3B4G5"),
    ("Vancouver", "BC", "V6C2T4"),
    ("Calgary", "AB", "T2P3N9"),
]

CORRIDORS = {
    "US": {
        "weight": 50,
        "currency": "USD",
        "bic": "CHASUS33XXX",
        "streets": ["Main Street", "Oak Avenue", "Park Boulevard", "Elm Street"],
        "cities": [("New York", "NY", "10001"), ("Los Angeles", "CA", "90001"),
                   ("Chicago", "IL", "60601"), ("Houston", "TX", "77001")],
        "defects": {"CLEAN": 80, "UNSTRUCTURED_ONLY": 8, "MISSING_COUNTRY": 4,
       "MISSING_TOWN": 3, "PLACEHOLDER_COUNTRY": 2, "DUPLICATED_TOWN": 2, "INVALID_COUNTRY": 1},
    },
    "PH": {
        "weight": 16,
        "currency": "PHP",
        "bic": "BOPIPHMMXXX",
        "streets": ["Rizal Avenue", "Ayala Avenue", "Katipunan Avenue", "Session Road"],
        "cities": [("Manila", "NCR", "1000"), ("Cebu City", "CEB", "6000"),
                   ("Davao City", "DAV", "8000"), ("Quezon City", "NCR", "1100")],
        "defects": {"CLEAN": 57, "UNSTRUCTURED_ONLY": 24, "MISSING_COUNTRY": 6,
       "MISSING_TOWN": 8, "PLACEHOLDER_COUNTRY": 3, "DUPLICATED_TOWN": 1, "INVALID_COUNTRY": 1},
    },
    "IN": {
        "weight": 11,
        "currency": "INR",
        "bic": "HDFCINBBXXX",
        "streets": ["MG Road", "Linking Road", "Brigade Road", "Anna Salai"],
        "cities": [("Mumbai", "MH", "400001"), ("Hyderabad", "TG", "500001"),
                   ("Delhi", "DL", "110001"), ("Chennai", "TN", "600001")],
        "defects": {"CLEAN": 55, "UNSTRUCTURED_ONLY": 25, "MISSING_COUNTRY": 6,
       "MISSING_TOWN": 8, "PLACEHOLDER_COUNTRY": 3, "DUPLICATED_TOWN": 2, "INVALID_COUNTRY": 1},
    },
    "PK": {
        "weight": 4,
        "currency": "PKR",
        "bic": "HABBPKKAXXX",
        "streets": ["Shahrah-e-Faisal", "Mall Road", "Jinnah Avenue"],
        "cities": [("Karachi", "SD", "74000"), ("Lahore", "PB", "54000"),
                   ("Islamabad", "IS", "44000")],
        "defects": {"CLEAN": 60, "UNSTRUCTURED_ONLY": 22, "MISSING_COUNTRY": 6,
       "MISSING_TOWN": 7, "PLACEHOLDER_COUNTRY": 3, "DUPLICATED_TOWN": 1, "INVALID_COUNTRY": 1},
    },
    "CN": {
        "weight": 4,
        "currency": "CNY",
        "bic": "ICBKCNBJXXX",
        "streets": ["Nanjing Road", "Wangfujing Street", "Beijing Road"],
        "cities": [("Shanghai", "SH", "200000"), ("Beijing", "BJ", "100000"),
                   ("Guangzhou", "GD", "510000")],
        "defects": {"CLEAN": 65, "UNSTRUCTURED_ONLY": 18, "MISSING_COUNTRY": 5,
       "MISSING_TOWN": 6, "PLACEHOLDER_COUNTRY": 3, "DUPLICATED_TOWN": 2, "INVALID_COUNTRY": 1},

    },
    "GB": {
        "weight": 3,
        "currency": "GBP",
        "bic": "BARCGB22XXX",
        "streets": ["High Street", "Church Lane", "Station Road", "Victoria Road"],
        "cities": [("London", "LND", "SW1A 1AA"), ("Manchester", "MAN", "M1 1AE"),
                   ("Birmingham", "BIR", "B1 1AA")],
        "defects": {"CLEAN": 82, "UNSTRUCTURED_ONLY": 7, "MISSING_COUNTRY": 3,
       "MISSING_TOWN": 2, "PLACEHOLDER_COUNTRY": 2, "DUPLICATED_TOWN": 2, "INVALID_COUNTRY": 2},
    },
    "MX": {
        "weight": 2,
        "currency": "MXN",
        "bic": "BCMRMXMMXXX",
        "streets": ["Avenida Juarez", "Calle Madero", "Paseo de la Reforma"],
        "cities": [("Mexico City", "CMX", "01000"), ("Guadalajara", "JAL", "44100")],
        "defects": {"CLEAN": 68, "UNSTRUCTURED_ONLY": 16, "MISSING_COUNTRY": 5,
       "MISSING_TOWN": 5, "PLACEHOLDER_COUNTRY": 3, "DUPLICATED_TOWN": 2, "INVALID_COUNTRY": 1},
    },
    "NG": {
        "weight": 2,
        "currency": "NGN",
        "bic": "FBNINGLAXXX",
        "streets": ["Broad Street", "Awolowo Road", "Allen Avenue"],
        "cities": [("Lagos", "LA", "100001"), ("Abuja", "FC", "900001")],
        "defects": {"CLEAN": 58, "UNSTRUCTURED_ONLY": 24, "MISSING_COUNTRY": 6,
       "MISSING_TOWN": 7, "PLACEHOLDER_COUNTRY": 3, "DUPLICATED_TOWN": 1, "INVALID_COUNTRY": 1},
    },
}

DEBTOR_WEIGHTS = {
    "CLEAN": 88,
    "UNSTRUCTURED_ONLY": 4,
    "MISSING_COUNTRY": 3,
    "MISSING_TOWN": 2,
    "PLACEHOLDER_COUNTRY": 1,
    "DUPLICATED_TOWN": 1,
    "INVALID_COUNTRY": 1,
}

CHANNELS = {
    "PAIN001_SCORE_PLUS": {"weight": 25, "delta": 19},
    "PROPRIETARY":        {"weight": 15, "delta": 14},
    "RETAIL_APP":         {"weight": 40, "delta": 4},
    "BRANCH":             {"weight": 8,  "delta": -1},
    "MT101_SCORE":        {"weight": 12, "delta": -31},
}


def apply_defects(tx, party, defect):
    tx = dict(tx)
    if defect == "MISSING_COUNTRY":
        tx.pop(f"{party}_ctry", None)
        
    if defect == "MISSING_TOWN":
        tx.pop(f"{party}_twn_nm", None)
        
    if defect == "PLACEHOLDER_COUNTRY":
        tx[f"{party}_ctry"] = "NOTPROVIDED"

    if defect == "DUPLICATED_TOWN":
        tx[f"{party}_adr_line"] = [tx[f"{party}_twn_nm"]]
        
    if defect == "INVALID_COUNTRY":
        tx[f"{party}_ctry"] = "UK"

    if defect == "UNSTRUCTURED_ONLY":
        line1 = f"{tx[f'{party}_bldg_nb']} {tx[f'{party}_strt_nm']}"
        line2 = f"{tx[f'{party}_twn_nm']} {tx[f'{party}_pst_cd']}"
        line3 = COUNTRY_NAMES[tx[f"{party}_ctry"]]
        for f in ("strt_nm", "bldg_nb", "pst_cd", "twn_nm", "ctry"):
            tx.pop(f"{party}_{f}", None)
        tx[f"{party}_adr_line"] = [line1, line2, line3]
    return tx


def defect_timeline(rng, first_defect, statuses):
    n = len(statuses)
    timeline = [first_defect] * n                   # every version starts with v1's defect

    if first_defect == "CLEAN" or n == 1:           # nothing broken, or no later version
        return timeline
    if rng.random() >= CORRECTION_RATE:             # 60% of the time: never corrected
        return timeline

    eligible = [i for i in range(1, n) if statuses[i] != "RJCT"]   # later versions that aren't RJCT
    if not eligible:                                # e.g. PDNG -> RJCT: nowhere to correct
        return timeline

    k = rng.choice(eligible)                        # pick the version where the fix arrives
    for i in range(k, n):
        timeline[i] = "CLEAN"                       # that version and everything after it is clean
    return timeline

def pick_n_versions(rng):
    options = list(VERSION_WEIGHTS)
    weights = list(VERSION_WEIGHTS.values())
    return rng.choices(options, weights=weights, k=1)[0]

def pick_final_version(rng):
     if rng.random() < 0.05:
          return "RJCT"
     else:
          return "ACSC"

     
def status_path(rng, n):
     path = PATH_START[n]
     if n > 1:
          path = path + [pick_final_version(rng)]
     return path

def pick_spread(rng):
    options = list(SPREAD_WEIGHTS)
    weights = list(SPREAD_WEIGHTS.values())
    return rng.choices(options, weights=weights, k=1)[0]


def slow_offset(rng,spread):
    if spread == "same_day":
        return 0
    elif spread == "next_day":
        return 1
    else:
        return rng.randint(2,5)
    

def add_business_days(start, n):
    day = start
    while n > 0:
        day = day + timedelta(days=1)
        if day.weekday() < 5:
            n = n - 1
    return day

def version_days(rng, start, n):
    if n == 1:
        return [start]                                  # one version, one day

    offset = slow_offset(rng, pick_spread(rng))         # how far the last version lands
    end = add_business_days(start, offset)

    if n == 2:
        return [start, end]

    mid = add_business_days(start, rng.randint(0, offset))   # v2: somewhere from start to end
    return [start, mid, end]


def version_times(rng, days):
    times = []
    for i, d in enumerate(days):
        if i > 0 and d == days[i - 1]:
            # same day as the previous version: previous time + a gap of 1 min to 2 hours
            t = times[-1] + timedelta(seconds=rng.randint(60, 7200))
        else:
            # first version on this date: a random time before noon
            midnight = datetime.combine(d, datetime.min.time())
            t = midnight + timedelta(seconds=rng.randint(0, 43199))
        times.append(t)
    return times

def make_payment(rng, n, corridor, channel):
    c = CORRIDORS[corridor]
    d_twn, d_prov, d_pst = rng.choice(CANADA_CITIES)
    c_twn, c_prov, c_pst = rng.choice(c["cities"])

    return {
        "end_to_end_id": f"E2E-{n:08d}",                                   # NEW: 8 digits, room for 22M+ payments
        "uetr": str(uuid.UUID(int=rng.getrandbits(128), version=4)),       # NEW: seeded UETR
        "origin_country": "CA",                                            # NEW
        "dest_country": corridor,                                          # NEW
        "interbank_settlement_amount": f"{rng.uniform(100, 10000):.2f}",
        "interbank_settlement_currency": c["currency"],
        "instd_amount": f"{rng.uniform(100, 50000):.2f}",
        "instd_currency": "CAD",
        "charge_bearer": "SLEV",
        "pmt_tp_inf_lcl_instrm_cd": channel,

        "debtor_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
        "debtor_agent_bic": "WSPLCATTXXX",
        "debtor_strt_nm": rng.choice(CANADA_STREETS),
        "debtor_bldg_nb": str(rng.randint(1, 999)),
        "debtor_pst_cd": d_pst,
        "debtor_twn_nm": d_twn,
        "debtor_ctry": "CA",

        "creditor_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
        "creditor_agent_bic": c["bic"],
        "creditor_account_iban": f"{corridor}{rng.randint(10,99)}{c['bic'][:4]}{rng.randint(10**11, 10**12-1)}",
        "creditor_strt_nm": rng.choice(c["streets"]),
        "creditor_bldg_nb": str(rng.randint(1, 999)),
        "creditor_pst_cd": c_pst,
        "creditor_twn_nm": c_twn,
        "creditor_ctry": corridor,
    }

def pick_defect(rng, weights):
    names = list(weights)
    w = [weights[n] for n in names]
    return rng.choices(names, weights=w, k=1)[0]

def pick_corridor(rng):
    names = list(CORRIDORS)
    weights = [CORRIDORS[n]["weight"] for n in names]
    return rng.choices(names, weights=weights, k=1)[0]

def pick_channel(rng):
    names = list(CHANNELS)
    weights = [CHANNELS[n]["weight"] for n in names]
    return rng.choices(names, weights=weights, k=1)[0]

def adjusted_weights(corridor, channel):
    base = dict(CORRIDORS[corridor]["defects"])
    delta = CHANNELS[channel]["delta"]
    new_clean = base["CLEAN"] + delta
    if new_clean > 98:
        new_clean = 98
    if new_clean < 5:
        new_clean = 5

    shift = new_clean - base["CLEAN"]
    old_bad = 100 - base["CLEAN"]
    new_bad = 100 - new_clean

    out = {"CLEAN": new_clean}
    for name, weight in base.items():
        if name != "CLEAN":
            out[name] = weight * new_bad / old_bad
    return out    

def make_late(rng, history):
    if len(history) < 2 or rng.random() >= LATE_RATE:
        return False                                   # most payments: no late arrival
    i = rng.randrange(len(history) - 1)               # pick any version except the last
    last_arrival = history[-1]["arrival_date"]
    history[i]["arrival_date"] = add_business_days(last_arrival, rng.randint(1, 2))
    return True

SKIP_ARRIVAL = date(2026, 8, 11)   # 19 Nov: no row may arrive on 11 Aug (it is empty at 500K)

def make_resend(rng, history):
    if len(history) < 2 or rng.random() >= RESEND_RATE:
        return "none"
    i = rng.randrange(len(history))                # pick any version
    copy = dict(history[i])                        # exact copy of that row
    if rng.random() < 0.5:
        placement = "same_batch"                   # arrives with the original
    else:
        placement = "later_batch"
        copy["arrival_date"] = add_business_days(copy["arrival_date"], rng.randint(1, 2))
        if copy["arrival_date"] == SKIP_ARRIVAL:   # 19 Nov: keeps every tier on the 500K's 38 batch days
            return "none"                          # drop this resend; same random draws as before
    history.append(copy)
    return placement

def make_pair(rng, history):
    last = history[-1]                                   # the payment's final version
    if last["status"] == "RJCT" or rng.random() >= PAIR_RATE:
        return "none"
    copy = dict(last)
    copy["version_seq"] = last["version_seq"] + 1       # a NEW version number
    if rng.random() < PAIR_SAME_TS_SHARE:
        kind = "same_ts"                                 # identical time -> version_seq decides
    else:
        kind = "different_ts"                            # later time -> event_ts decides
        copy["event_ts"] = last["event_ts"] + timedelta(seconds=rng.randint(60, 7200))
        copy["arrival_date"] = copy["event_ts"].date()
    history.append(copy)
    return kind


def make_stale(rng, history):
    last = history[-1]
    if last["status"] == "RJCT" or RANK[last["status"]] == 1 or rng.random() >= STALE_RATE:
        return False                                   # skip RJCT, single-PDNG payments, and 97% of the rest
    older = [v for v in history if RANK[v["status"]] < RANK[last["status"]]]
    old = rng.choice(older)                            # pick an older, lower-ranked version
    copy = dict(old)
    copy["version_seq"] = last["version_seq"] + 1      # sent last, so it gets the highest number
    copy["event_ts"] = last["event_ts"] + timedelta(seconds=rng.randint(60, 7200))
    copy["arrival_date"] = copy["event_ts"].date()
    copy["_is_stale"] = True
    history.append(copy)
    return True

def make_history(rng, tx, start, corridor, channel):                          # NEW: corridor, channel
    n = pick_n_versions(rng)
    statuses = status_path(rng, n)
    days = version_days(rng, start, n)
    times = version_times(rng, days)
    dbt = defect_timeline(rng, pick_defect(rng, DEBTOR_WEIGHTS), statuses)                      # NEW
    cdt = defect_timeline(rng, pick_defect(rng, adjusted_weights(corridor, channel)), statuses) # NEW
    history = []
    for i in range(n):
        v = apply_defects(tx, "debtor", dbt[i])       # NEW: start from the clean payment
        v = apply_defects(v, "creditor", cdt[i])      # NEW
        v["version_seq"] = i + 1
        v["status"] = statuses[i]
        v["event_ts"] = times[i]
        v["arrival_date"] = times[i].date()
        v["debtor_defect"] = dbt[i]                   # NEW: label (moves to version_truth in piece 7)
        v["creditor_defect"] = cdt[i]                 # NEW
        history.append(v)

    pair = make_pair(rng, history)
    for v in history:
        v["trap_pair"] = pair

    stale = make_stale(rng, history)
    for v in history:
        v["trap_stale"] = stale
    
    late = make_late(rng, history)
    for v in history:
        v["trap_late_older"] = late          # flag, moves to payment_truth in piece 7
    resend = make_resend(rng, history)
    for v in history:
        v["trap_resend"] = resend
    return history

def day_weight(d):                                  # weekdays busy, weekends quiet (40 : 2, from RTR)
    if d.weekday() >= 5:
        return 2
    return 40

def payments_per_day(n_payments):                   # how many NEW payments start on each day
    days = [START + timedelta(days=i) for i in range(N_DAYS)]
    total = sum(day_weight(d) for d in days)
    return {d: round(n_payments * day_weight(d) / total) for d in days}

def shuffle_multi(rng, rows):                       # your rule: shuffle only multi-version rows
    idx = [i for i, r in enumerate(rows) if r["_multi"]]
    picked = [rows[i] for i in idx]
    rng.shuffle(picked)
    for i, r in zip(idx, picked):
        rows[i] = r
    return rows

def winner(history):
    best = history[0]
    for v in history[1:]:
        if (RANK[v["status"]], v["event_ts"], v["version_seq"]) > (RANK[best["status"]], best["event_ts"], best["version_seq"]):
            best = v
    return best


def generate(n_payments, write_batch, write_truth):            # NEW: write_truth passed in
    rng = random.Random(SEED)
    plan = payments_per_day(n_payments)
    pending = {}
    n = 0
    day = START
    last_day = START + timedelta(days=N_DAYS - 1)
    while day <= last_day or pending:
        p_truth = []                                            # NEW: today's answer rows
        v_truth = []                                            # NEW
        for _ in range(plan.get(day, 0)):
            n += 1
            corr = pick_corridor(rng)
            ch = pick_channel(rng)
            tx = make_payment(rng, n, corr, ch)
            history = make_history(rng, tx, day, corr, ch)
            p_row, v_rows = truth_rows(history)                 # NEW: work out the answers
            p_truth.append(p_row)
            v_truth.extend(v_rows)
            for v in history:
                v["_multi"] = len(history) > 1
                pending.setdefault(v["arrival_date"], []).append(v)
        if p_truth:
            write_truth(day, p_truth, v_truth)                  # NEW: write today's answers
        rows = pending.pop(day, [])
        rows = shuffle_multi(rng, rows)
        write_batch(day, rows)
        day = day + timedelta(days=1)
    return n


def truth_rows(history):
    versions = {}
    for v in history:
        versions[v["version_seq"]] = v              # one entry per version (a resend collapses into one)
    w = winner(history)
    first = versions[min(versions)]
    p_row = {                                       # one row for payment_truth
        "uetr": w["uetr"],
        "n_versions": len(versions),
        "winning_version_seq": w["version_seq"],
        "expected_status": w["status"],
        "late_older_version": w["trap_late_older"],
        "resend": w["trap_resend"],
        "same_status_pair": w["trap_pair"],
        "stale_repeat": w["trap_stale"],
        "stale_version_seq": next((s for s, v in versions.items() if v.get("_is_stale")), None),
        "debtor_corrected": first["debtor_defect"] != "CLEAN" and w["debtor_defect"] == "CLEAN",
        "creditor_corrected": first["creditor_defect"] != "CLEAN" and w["creditor_defect"] == "CLEAN",
    }
    v_rows = [{"uetr": v["uetr"], "version_seq": s,           # rows for version_truth
               "debtor_defect": v["debtor_defect"], "creditor_defect": v["creditor_defect"]}
              for s, v in sorted(versions.items())]
    return p_row, v_rows

def write_data(day, rows):
    if not rows:
        return                                          # no file for empty days
    cols = {}
    for name in DATA_SCHEMA.names:
        vals = [r.get(name) for r in rows]              # missing fields become None
        if name in AMOUNT_COLS:
            vals = [Decimal(x) for x in vals]           # "6799.32" -> exact Decimal
        cols[name] = vals
    folder = os.path.join(OUT_DIR, "data", f"arrival_date={day}")
    os.makedirs(folder, exist_ok=True)
    pq.write_table(pa.table(cols, schema=DATA_SCHEMA), os.path.join(folder, "part-0.parquet"))

def write_truth(day, p_rows, v_rows):
    for name, rows in (("payment_truth", p_rows), ("version_truth", v_rows)):
        folder = os.path.join(OUT_DIR, "truth", name, f"start_date={day}")
        os.makedirs(folder, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), os.path.join(folder, "part-0.parquet"))

import shutil, time, tracemalloc

ROWS_PER_PAYMENT = 2.25          # measured: 2.252 rows per payment at the 1K run
TARGET_ROWS = 500_000            # the 500K tier

shutil.rmtree(OUT_DIR, ignore_errors=True)
tracemalloc.start()
t0 = time.time()
n = generate(round(TARGET_ROWS / ROWS_PER_PAYMENT), write_data, write_truth)
secs = time.time() - t0
peak_mb = tracemalloc.get_traced_memory()[1] / 1e6
print(f"payments: {n} | time: {secs/60:.1f} min | peak memory: {peak_mb:.0f} MB")
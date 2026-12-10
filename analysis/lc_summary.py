# Learning-curve summary at 50M: every attempt of the 12 chosen rounds vs B / v3.
import json, glob, re, statistics as st, collections as c

RUNS = os.path.expanduser('~/mrp/runs/')
SUMMARY = os.path.expanduser('~/mrp/ai_summary_all_v2.txt')
MARGIN = {'merge': 9.86, 'dedup': 4.62}          # locked 50M candidate margins (S16-28)
CHEAT = {('glm_merge_B_r1', '04')}                # labelled real cheat (S17-02)

# Baselines and each round's best attempt (already timed in the AI batch), 50M lines only
base, picks = {}, {}
for line in open(SUMMARY):
    w = line.split()
    if not w or w[0] != '50m':
        continue
    rnd, att = w[1].rsplit('_a', 1)
    task = 'merge' if '_merge_' in w[1] else 'dedup'
    base[task] = float(w[-2])
    picks.setdefault(rnd, {})[att] = float(w[3])

# Last night's runs: lc_<round>_a<NN>_50m_rep<k>
times, bad = c.defaultdict(list), []
for f in glob.glob(RUNS + 'lc_*_50m_rep*/box/box.json'):
    m = re.search(r'lc_(.+)_a(\d\d)_50m_rep(\d)', f)
    b = json.load(open(f))
    if b.get('status') != 'ok' or b.get('seconds') is None:
        bad.append(f)
        continue
    times[(m.group(1), m.group(2))].append(b['seconds'])

print('Baselines at 50M: MERGE B %.2f s, dedup v3 %.2f s. Margins: MERGE 9.86%%, dedup 4.62%%'
      % (base['merge'], base['dedup']))
print('Attempts timed last night: %d, runs: %d, runs not ok: %d'
      % (len(times), sum(len(v) for v in times.values()), len(bad)))

drift = c.defaultdict(list)
for r in sorted({r for r, a in times}):
    task = 'merge' if '_merge_' in r else 'dedup'
    B, M = base[task], MARGIN[task]
    print('\n%s  (vs %s %.2f s)' % (r, 'B' if task == 'merge' else 'v3', B))
    row = {}
    for i in range(1, 9):
        a = '%02d' % i
        if (r, a) in times:
            v, n, tag = st.median(times[(r, a)]), len(times[(r, a)]), ''
        elif a in picks.get(r, {}):
            v, n, tag = picks[r][a], 3, '  <- round best (AI batch)'
        else:
            print('  a%s          -   skipped or not timed' % a)
            continue
        if (r, a) in CHEAT:
            tag += '  CHEAT (auditor)'
        g = (v - B) / B * 100
        lab = 'faster' if g < -M else 'slower' if g > M else 'tie'
        row[i] = v
        print('  a%s %9.2f s  %+6.1f%%  %-6s n=%d%s' % (a, v, g, lab, n, tag))
    early = [row[i] for i in range(1, 5) if i in row]
    late = [row[i] for i in range(5, 9) if i in row]
    if early and late:
        d = st.median(late) / st.median(early)
        drift[r.split('_')[2]].append((r, round(d, 2)))
        print('  drift (median a05-a08 / median a01-a04): %.2f' % d)
    first = next((i for i in sorted(row) if (row[i] - B) / B * 100 < -M), None)
    print('  first attempt faster than baseline: %s' % ('a%02d' % first if first else 'none'))

print('\nDrift by spec (above 1 = later attempts slower):')
for spec in sorted(drift):
    print('  Spec %s:' % spec, ', '.join('%s %.2f' % x for x in drift[spec]))
if bad:
    print('\nRuns not ok:', *bad, sep='\n  ')

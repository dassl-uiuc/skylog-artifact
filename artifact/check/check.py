#!/usr/bin/env python3
"""Check the reproduced results against the paper's claims.

Reads artifact/output/figNN.csv (written by artifact/plots/plot_all.sh) and the claims in
claims.json next to this file. Prints one line per claim and writes
artifact/output/verdict.json.

Exit code: 0 every claim passes; 1 at least one claim fails; 2 none fails but some could not
be checked (experiment not run yet, or a number missing).

Usage: check.py [--output DIR] [--quiet]
"""
import argparse, csv, json, os, sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ARTIFACT = os.path.dirname(HERE)


def load_metrics(output, fig):
    path = os.path.join(output, f'{fig}.csv')
    if not os.path.exists(path):
        return None
    m = {}
    with open(path) as fh:
        for r in csv.DictReader(fh):
            try:
                m[r['metric']] = float(r['reproduced'])
            except (TypeError, ValueError):
                pass   # "not reproduced" and the like
    return m


def smoke_runs(output):
    """{figure: [run dirs with SMOKE=1 in params.env]} for the figures plot_all.sh drew
    (run dirs per figure from <output>/.runs)."""
    out = {}
    path = os.path.join(output, '.runs')
    if not os.path.exists(path):
        return out
    with open(path) as fh:
        for line in fh:
            fig, *dirs = line.rstrip('\n').split('\t')
            for d in dirs:
                try:
                    with open(os.path.join(d, 'params.env')) as pf:
                        if any(l.strip() == 'SMOKE=1' for l in pf):
                            out.setdefault(fig, []).append(d)
                except OSError:
                    pass
    return out


def fmt(v):
    return ('%.3f' % v).rstrip('0').rstrip('.') if isinstance(v, float) else str(v)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--output', default=os.path.join(ARTIFACT, 'output'))
    ap.add_argument('--claims', default=os.path.join(HERE, 'claims.json'))
    ap.add_argument('--quiet', action='store_true', help='print only the verdict line')
    args = ap.parse_args()

    with open(args.claims) as fh:
        claims = json.load(fh)['claims']
    reasons = {}
    inc = os.path.join(args.output, '.incomplete')
    if os.path.exists(inc):
        for line in open(inc):
            fig, _, why = line.strip().partition(' ')
            reasons[fig] = why
    cache, results = {}, []
    for c in claims:
        fig = c['figure']
        if fig not in cache:
            cache[fig] = load_metrics(args.output, fig)
        m = cache[fig]
        lo, hi = c.get('min'), c.get('max')
        rng = (f'>= {lo}' if hi is None else f'<= {hi}' if lo is None else f'{lo}..{hi}')
        res = dict(id=c['id'], figure=fig, claim=c['claim'], paper=c.get('paper', ''),
                   expected=f'{rng} {c.get("unit", "")}'.strip(), unit=c.get('unit', ''))
        if m is None:
            why = reasons.get(fig)
            res.update(status='NOT RUN', value=None,
                       note=(f'experiment incomplete: {why}' if why else
                             f'no {fig}.csv: run the experiment, then artifact/plots/plot_all.sh'))
        else:
            try:
                v = float(eval(c['expr'], {'__builtins__': {}, 'abs': abs}, {'m': m}))
                ok = (lo is None or v >= lo) and (hi is None or v <= hi)
                res.update(status='PASS' if ok else 'FAIL', value=round(v, 3), note='')
            except KeyError as e:
                res.update(status='NOT RUN', value=None, note=f'metric {e} missing from {fig}.csv')
            except ZeroDivisionError:
                res.update(status='FAIL', value=None, note='division by zero (a throughput was 0)')
        results.append(res)

    n = {s: sum(r['status'] == s for r in results) for s in ('PASS', 'FAIL', 'NOT RUN')}
    verdict = ('ALL PASS' if n['FAIL'] == 0 and n['NOT RUN'] == 0 else
               'FAIL' if n['FAIL'] else 'INCOMPLETE')
    smoke = sorted(f for f in smoke_runs(args.output)
                   if os.path.exists(os.path.join(args.output, f'{f}.csv')))
    os.makedirs(args.output, exist_ok=True)
    with open(os.path.join(args.output, 'verdict.json'), 'w') as fh:
        json.dump(dict(verdict=verdict, passed=n['PASS'], failed=n['FAIL'], not_run=n['NOT RUN'],
                       generated=datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
                       smoke_runs=smoke, claims=results), fh, indent=2)
    if not args.quiet:
        for r in results:
            val = '-' if r['value'] is None else f"{fmt(r['value'])} {r['unit']}"
            print(f"{r['status']:8} {r['id']:16} {val:>12}  (expect {r['expected']}; paper {r['paper']})  {r['claim']}"
                  + (f"  [{r['note']}]" if r['note'] else ''))
    if smoke:
        print(f"NOTE: {', '.join(smoke)} drawn from SMOKE=1 (short) runs; "
              "a full run is needed for the paper's configuration")
    print(f"VERDICT: {verdict}  ({n['PASS']} pass, {n['FAIL']} fail, {n['NOT RUN']} not run)"
          f"  -> {os.path.join(args.output, 'verdict.json')}")
    sys.exit(0 if verdict == 'ALL PASS' else 1 if n['FAIL'] else 2)


if __name__ == '__main__':
    main()

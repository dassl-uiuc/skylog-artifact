#!/usr/bin/env python3
"""One-line progress of run_all.sh, from artifact/results/status.json.

Always exits 0 (so routine polls do not look like errors), unless --exit-code is given:
0 finished, every experiment OK and every claim passes; 1 finished with a failed
experiment, or aborted; 3 finished, but a claim failed or could not be checked;
10 still running; 11 no run recorded.
"""
import fcntl, json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
CHECKOUT = os.path.realpath(os.path.join(HERE, '..', '..'))
STATUS = os.path.join(CHECKOUT, 'artifact', 'results', 'status.json')
LOCK = os.environ.get('AE_LOCK', '/tmp/skylog-ae.lock')
OWNER = LOCK[:-len('.lock')] + '.owner' if LOCK.endswith('.lock') else LOCK + '.owner'


def cluster_holder():
    """Owner info of the cluster lock (see lock.sh) if someone holds it, else None."""
    if not os.path.exists(LOCK):
        return None
    try:
        with open(LOCK) as fh:
            try:
                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(fh, fcntl.LOCK_UN)
                return None
            except OSError:
                pass
    except OSError:
        return None
    info = {}
    try:
        for line in open(OWNER):
            k, _, v = line.rstrip('\n').partition('=')
            info[k] = v
    except OSError:
        pass
    return info


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except (OSError, TypeError):
        return False


def main():
    if not os.path.exists(STATUS):
        print('NO RUN: nothing recorded yet; start with: bash artifact/experiments/run_all.sh')
        return 11
    st = json.load(open(STATUS))
    exps = st['experiments']
    done = [e for e in exps if e['status'] in ('OK', 'FAILED', 'ABORTED')]
    failed = [e['name'] for e in exps if e['status'] in ('FAILED', 'ABORTED')]
    smoke = ' (SMOKE)' if str(st.get('smoke')) == '1' else ''
    state = st['state']
    if state == 'running' and not alive(st.get('pid')):
        state = 'aborted'
    if state == 'running':
        cur = st.get('current')
        left = sum(e['expected_s'] for e in exps if e['status'] == 'pending')
        if cur:
            el = int(time.time()) - cur['started_epoch']
            left += max(0, cur['expected_s'] - el)
            where = f"{cur['name']} {el // 60}m{el % 60:02d}s of ~{(cur['expected_s'] + 30) // 60} min"
        else:
            where = 'preflight / plots'
        who = f" [started by {st['who']}]" if st.get('who') else ''
        print(f"RUNNING{smoke}{who}: {where}; {len(done)}/{len(exps)} done"
              f"{'; FAILED: ' + ', '.join(failed) if failed else ''}; ~{(left + 30) // 60} min left"
              f" (then plots + claim check). Check again in a few minutes.")
        return 10
    if state == 'preflight_failed':
        print("PREFLIGHT FAILED: see artifact/results/logs/doctor.log (or run bash artifact/doctor.sh), "
              "apply the fixes, then start run_all.sh again")
        return 1
    summary = ', '.join(f"{e['name']} {e['status']}" for e in exps)
    verdict = st.get('verdict') or 'not checked'
    if state == 'done':
        print(f"DONE{smoke}: all {len(exps)} experiments OK; claims {verdict}. Results: {st['output']}")
        return 0
    if state == 'failed' and not failed:
        print(f"DONE{smoke}: experiments OK; claims {verdict}. Results: {st['output']}"
              " (see artifact/output/verdict.json)")
        return 3
    print(f"{state.upper()}{smoke}: {summary}. Logs: {os.path.dirname(exps[0]['log'])}/. "
          "If the run was interrupted: bash artifact/reset.sh, then run_all.sh --resume")
    return 1


def other_user_line():
    """A line about someone else (another checkout) using the cluster, or None."""
    h = cluster_holder()
    if h is None or os.path.realpath(h.get('checkout', '')) == CHECKOUT:
        return None
    return (f"CLUSTER IN USE by {h.get('who', 'someone')} since {h.get('since', '?')} UTC "
            f"({h.get('what', '?')}, in {h.get('checkout', '?')}); wait for it to finish before "
            f"starting a run (or use run_all.sh --wait).")


if __name__ == '__main__':
    if '--self' not in sys.argv[1:]:
        line = other_user_line()
        if line:
            print(line)
    rc = main()
    sys.exit(rc if '--exit-code' in sys.argv[1:] else 0)

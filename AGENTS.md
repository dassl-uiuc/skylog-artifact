# Instructions for AI agents running this artifact

You are evaluating the SkyLog artifact: reproduce the paper's Figures 7–13 on a CloudLab
cluster and check them against the paper's claims. Everything is scripted; you do not need to
read or change the source code. Human-oriented details are in `README.md`.

## Rules

1. Run every command from the repository root **on the control host** (`CONTROL_NODE` in
   `artifact/config/cluster.env`, Utah node0 by default).
2. **The cluster is shared with other reviewers**, and only one run can use it at a time.
   Before starting, run `bash artifact/status.sh`. If it prints `CLUSTER IN USE`, or
   `run_all.sh` exits saying the cluster is in use, someone else's run is active. Then either
   wait and poll, or start with `run_all.sh --wait`, which waits for the cluster. Tell the
   reviewer. Never use `reset.sh --force` or kill processes to get the cluster.
3. Do not edit source code, experiment parameters, or the claim thresholds in
   `artifact/check/claims.json`. `artifact/config/cluster.env` already lists the evaluation
   cluster; edit it only if the reviewer gives you different nodes.
4. Long commands: start them in the background and poll (see below). Do not wait on a
   foreground call for more than a few minutes.
5. If **your** run is interrupted or looks stuck: `bash artifact/reset.sh`, then
   `bash artifact/doctor.sh`. `reset.sh` refuses while a run holds the cluster; that run may
   be someone else's, so wait instead. Do not kill processes on the nodes by hand.
6. Never `rm` anything outside `artifact/results/` and `artifact/output/`.

## Procedure

| Step | Command | Time | Success looks like |
|---|---|---|---|
| 0. Nodes | nothing on the preconfigured cluster; otherwise edit the three arrays in `artifact/config/cluster.env` | – | 6 IPs per site, node0..node5 in order |
| 1. Setup (once) | `bash artifact/setup/all.sh > setup.log 2>&1` (background) | ~2 min on the provided cluster (~15 min on fresh nodes) | last line `setup complete`; exit 0 |
| 2. Preflight | `bash artifact/doctor.sh` | ~10 s | `DOCTOR: OK`; otherwise run each printed `fix:` command and repeat |
| 3. Functional test | `bash artifact/experiments/basic/run.sh > basic.log 2>&1` | ~2 min | last block starts `FUNCTIONAL TEST: PASS`; exit 0 |
| 4. Full run | `bash artifact/experiments/run_all.sh > run.log 2>&1` (background) | ~55 min | `bash artifact/status.sh` prints `DONE ... claims ALL PASS` |
| 5. Results | read `artifact/output/README.md` and `artifact/output/verdict.json` | – | one figure + numbers table per experiment, and a PASS/FAIL line per claim |

A full run (step 4) replaces the smoke results; report only the full run.

### Polling a run

```bash
bash artifact/status.sh      # one line; poll every 3-5 minutes
```

It always exits 0; read the first word: `RUNNING`, `DONE`, `FAILED`/`ABORTED`,
`PREFLIGHT FAILED` or `NO RUN`. With `--exit-code` it returns `10` running, `0` finished and all
claims pass, `3` finished but a claim failed or could not be checked, `1` an experiment failed
or the run was aborted, `11` no run yet. `artifact/results/status.json` has the same
information in machine-readable form.

`artifact/output/` is cleared when a run starts and filled when it ends; figures come only from
experiments that completed, so a failed experiment shows up as a missing figure and its claims
as `NOT RUN`, never as stale or partial numbers.

### When an experiment fails

`run_all.sh` keeps going with the next experiment and prints the last errors of the failed one.

1. Read the end of `artifact/results/logs/<fig>.log` (lines starting with `!!!` are errors).
2. `bash artifact/reset.sh`, then `bash artifact/doctor.sh` and apply its fixes.
3. Re-run only what is missing: `bash artifact/experiments/run_all.sh --resume > run_resume.log 2>&1`
   (skips experiments that already succeeded with the same `SMOKE` setting; a new log name
   keeps the first run's log).
4. A second failure of the same experiment is worth reporting with its log tail; do not
   change parameters to make it pass.

## What to report

* The functional test result (the `FUNCTIONAL TEST` block, also in
  `artifact/results/basic/functional/functional.txt`).
* The verdict line and the claim table from `artifact/output/README.md` (also in
  `artifact/output/verdict.json`).
* For each figure: `artifact/output/figNN.png` and the numbers in `artifact/output/figNN.csv`
  (reproduced next to the paper's values).
* Anything that failed, with the log excerpt.

Absolute numbers depend on the nodes and network paths the cluster gets; the claims check the
direction and rough size of each effect, with tolerances stated in
`artifact/check/claims.json`. Not reproducible here by design (needs cloud credentials): the
object-store group of Figure 10 and the Inkless panel of Figure 7; the plots label them.

## Command reference

| Command | Purpose |
|---|---|
| `bash artifact/setup/all.sh [step ...]` | install/configure all nodes (idempotent); steps 00–70 |
| `bash artifact/doctor.sh` | read-only preflight check with fixes |
| `bash artifact/experiments/basic/run.sh` | functional test (~2 min): create + dup, every record read on both clouds |
| `bash artifact/experiments/run_all.sh [--resume] [--wait] [figNN ...]` | run experiments, plots and claim check |
| `bash artifact/status.sh` | progress of `run_all.sh` |
| `bash artifact/reset.sh [--wipe-data] [--force]` | stop everything on all nodes after an interruption |
| `bash artifact/plots/plot_all.sh` | redraw figures and `artifact/output/` from existing results |
| `python3 artifact/check/check.py` | re-check claims against `artifact/output/` |

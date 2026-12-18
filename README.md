# SkyLog — Artifact Evaluation

SkyLog is a multi-cloud shared log: producers disseminate records in parallel to logs in
several clouds, a small order-metadata stream keeps the replicas consistent, and a controller
reconfigures (dup / move / collapse) which clouds hold the log without downtime. The plots
label SkyLog **CIEL**.

| Paper figure | What it shows | Reproduced | Runtime |
|---|---|---|---|
| Fig 7  | Static e2e latency CDF, home & mirror (Kafka) | Yes (Kafka panel; not the Inkless panel) | ~13 min |
| Fig 8  | E2E latency of a migrating application, before/after `move` | Yes | ~13 min |
| Fig 9  | Reconfiguration with a failed producer: fuzzy vs. pure client lease | Yes | ~6 min |
| Fig 10 | Mean e2e latency vs. MC-Corfu | Local-disk group (object-store group shown from the paper) | ~4 min |
| Fig 11 | Reconfiguration vs. MC-Corfu seal | Yes | ~5 min |
| Fig 12 | Entire cloud outage | Yes | ~3.5 min |
| Fig 13 | (a) controller failure during `dup`, (b) order-replicator failure | Yes | ~9 min |

Total: about 55 minutes of cluster time, plus a few minutes of setup (~15 min on your own fresh nodes).

## Evaluating with an AI agent

The artifact can be run end to end by a coding agent. Start one in the repository root on the
control host with this prompt:

```text
You are helping me evaluate the artifact of the paper "SkyLog". The repository is checked out
in this directory, on the control host of the CloudLab cluster it is configured for
(artifact/config/cluster.env is already correct). Follow AGENTS.md: run setup, the preflight
check, the functional test and the full run, and report the claim verdict, each figure with its numbers next to
the paper's, and anything that failed (with the log excerpt). Do not change code,
parameters or thresholds.
```
We have verified the end-to-end flow with Claude Code/Opus 5.5 medium, Codex/GPT-6.2-sol medium, and DSH/DeepSeek-V4.1-Flash high

## 1. Testbed

The cluster is provided and already configured: three CloudLab sites act as three clouds,
6 nodes each.

| Cloud | Site | Hardware | Role |
|---|---|---|---|
| cloud1 | Clemson   | c8220  | home log |
| cloud2 | Wisconsin | c220g5 | first mirror |
| cloud3 | Utah      | xl170  | move target / outage survivor |

Round-trip times: Clemson–Wisconsin ≈ 27.5 ms, Wisconsin–Utah ≈ 37 ms, Clemson–Utah ≈ 57 ms.

**Access.** Log in to the control host (Utah node0) with the key from the AE site and go to
the artifact:

```bash
ssh -i id_rsa_ae luoxh@hp019.utah.cloudlab.us
cd /proj/rasl-PG0/luoxh/skylog-artifact
```

Run every command below there.

**Sharing the cluster.** All reviewers share this cluster and this account, and the
experiments need the whole cluster, so only one run can be active at a time.

* Before starting, run `bash artifact/status.sh`. It says whether someone else is using the
  cluster.
* Optionally run `export AE_USER=<your name or reviewer id>`, so the others see who is running.
* If the cluster is busy, `run_all.sh` tells you who is using it and since when, then exits.
  `run_all.sh --wait` waits for the cluster instead and starts when it is free.
* Each run starts by moving the previous run's final results to
  `artifact/results/previous_outputs/`. `artifact/output/` therefore always shows the latest run.

### Using your own cluster

Instead of the provided cluster you can use your own CloudLab nodes:

* three sites, 6 nodes each (we used c8220 at Clemson, c220g5 at Wisconsin, xl170 at Utah),
  Ubuntu 22.04, ideally with a local block store mounted at `/data` (setup creates `/data` from
  spare disk space if it is missing);
* the control host (node0 of the third site) needs passwordless ssh and `sudo` to all 18 nodes;
  CloudLab sets this up with your key.

Clone the repository on the control host and replace the three arrays in
`artifact/config/cluster.env` with your nodes' public IPs, node0..node5 of each site, in order:

```bash
CLEM=(<site 1 node0> ... <node5>)     # home cloud
WISC=(<site 2 node0> ... <node5>)     # first mirror
UTAH=(<site 3 node0> ... <node5>)     # move target; node0 is the control host
```

Nothing else needs to change; then continue with section 2 (setup takes ~15 min on fresh
nodes). With an AI agent, replace "(artifact/config/cluster.env is already correct)" in the
prompt with your node IPs and ask it to put them into `cluster.env`.

## 2. Set up and check

```bash
bash artifact/setup/all.sh     # installs and configures all nodes; safe to re-run
bash artifact/doctor.sh        # read-only check, ~10 s; prints a fix for every problem
```

`doctor.sh` should end with `DOCTOR: OK`.

## 3. Run

**Functional test (~2 min).** This creates a stream in Clemson, dups it to Wisconsin, then
runs a producer and a reader in each cloud. It passes if both readers read exactly the
records the producer appended, in order, with no errors:

```bash
bash artifact/experiments/basic/run.sh               # ends with: FUNCTIONAL TEST: PASS
```

**Full run with the paper's parameters (~55 min):**

```bash
bash artifact/experiments/run_all.sh                 # all experiments, then figures and claim check
bash artifact/experiments/run_all.sh fig09 fig12     # only some experiments
```

* Progress: `bash artifact/status.sh` (one line).
* `SMOKE=1 bash artifact/experiments/run_all.sh` runs shortened versions of all experiments
  (~30 min), as a quicker pass.
* If your run is interrupted or an experiment fails: `bash artifact/reset.sh`, then
  `bash artifact/experiments/run_all.sh --resume` (re-runs only what did not succeed).
  `reset.sh` refuses while a run holds the cluster, because that run may be someone else's.

## 4. Results

**Open `artifact/output/README.md`.** It contains:

* the **claim check**: one PASS/FAIL line per paper claim, with the reproduced value, the
  accepted range and the paper's value;
* for every figure: the paper's claim, the reproduced figure (`figNN.png` / `.pdf`) and its
  numbers next to the paper's (`figNN.csv`). For the latency CDFs (Fig 7, 8, 10), the paper's
  curves are drawn in a panel below, on the same scale, and `figNN_cdf.csv` holds both
  distributions.

Figures whose experiment has not run, or failed, are listed at the top instead.

What the paper claims:

| Fig | Claim | Paper |
|---|---|---|
| 7 | Home latency identical; mirror median lower with SkyLog | mirror p50 30 vs 41 ms (1.37×) |
| 8 | Before move: SkyLog lower. After move: SkyLog reads locally at c3, the baseline remotely from c2 | post-move p50 45 vs 100 ms (2.2×) |
| 9 | Pure client lease: downtime until the failed producer's 10 s session expires; SkyLog: none | ~13 s vs 0 s |
| 10 | Local disks: SkyLog ≈ MC-Corfu | 30.3 vs 28.8 ms mean |
| 11 | MC-Corfu blocks appends while sealing; SkyLog does not | ~2 s reconfiguration |
| 12 | Producers stall after the home outage and resume once a new home is installed | ~10 s stall |
| 13a | A controller crash during `dup` delays local reads at the new cloud; the restarted controller finishes the reconfiguration | catch-up 5 s vs 20 s |
| 13b | Order-replicator failure does not affect producers or home readers; mirror readers slow down until it restarts | mirror slow ~15 s |

Absolute numbers depend on the nodes and network paths; the claim check tests the direction
and rough size of each effect.

## 5. Notes

* **Baseline "MM"** is a MirrorMaker-style replicator (asynchronous batch replication of the
  data to the mirror cloud), read with the same consumer as SkyLog.
* **Warm-up:** latency distributions leave out the first 10 s of every run, for all systems.
* **Fig 9 / Fig 11:** the paper's setup used a second Clemson cluster as the first mirror; this
  cluster uses Wisconsin.
* **Not reproducible here** (need cloud accounts): the object-store group of Fig 10 (AWS S3 and
  Azure Blob Storage) and the Inkless panel of Fig 7. Fig 10 shows the paper's bars for the
  object-store group, labelled "not reproduced".
* **Fig 12:** the controller's outage detection is emulated by triggering recovery a few seconds
  after the home cloud is shut down.

## Repository layout

```
AGENTS.md          instructions for AI agents (CLAUDE.md points to it)
artifact/
  setup/           cluster setup (all.sh)
  experiments/     basic/ (functional test), one directory per figure, run_all.sh
  output/          final figures, numbers and claim check (after a run)
  doctor.sh, status.sh, reset.sh
  plots/, check/   figure and claim-check scripts
  expected/        the paper's latency CDFs (Fig 7, 8, 10)
  results/         raw run data (for debugging)
scripts/           helpers the experiments run on the nodes
src/               SkyLog and the MC-Corfu baseline
```

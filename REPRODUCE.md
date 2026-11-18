# Reproducing the experiments

Written 2026-11-18. How to re-run the four things people ask for: the **dashboard**, the
**3-vs-5 replica** comparison, the **crash suites**, and the **"100 Gbit"** page. Everything
runs on redis0 (the controller) as your own user — the harness calls `sudo` itself. The repo
is root-owned, so edit files with `sudo`.

Deeper background lives elsewhere and is not repeated here:

| | |
|---|---|
| cluster bring-up, fresh-host gotchas | `ansible/lincheck/HOWTO_LINCHECK.md` |
| crash suite internals, every tunable | `ansible/RUNBOOK_CRASH_SUITE.md` |
| what each experiment folder contains | `experiments/README.md` |
| the dashboard | `experiments/tools/panel/README.md` |

---

## 0. Read this first: the testbed is 25 GbE, not 100 G

The cluster has **eight hosts** — redis0-5 and ycsb0-1 — and the RDMA migration runs on
`mlx5_3`, a **25 Gb/s EDR** port on each host (`cat /sys/class/infiniband/mlx5_3/ports/1/rate`).
There is no 100 Gb fabric here.

The page called "AqRaft at 100G" is a **relabelling, not a measurement**. The migration always
ships a fixed **2 MiB block per slot**, whatever the slot actually holds, so
`3 x 2730 slots x 2 MiB = 17.2 GB` moves per run. `page/build_page.sh` passes
`BLOCK_MIB=12.1862` to the plotter, which prints `3 * 2730 * BLOCK_MIB` as the headline, giving
**104.7 GB and 76-92 Gb/s**. The durations and the YCSB curves are real; the GB and Gb/s
annotations are extrapolated to a dataset size that was never loaded. Decide deliberately how
to present that before it goes in a paper.

A corollary, measured 2026-11-18: **migration time does not depend on dataset size.** 9.06 s at
5M keys against 9.04 s at 300k, transfers 503-505 ms in both. Loading more data changes the
merge/index lane and the YCSB load, not the transfer.

---

## 1. The dashboard

A web page on redis0 to launch, queue, stop, watch and replay runs, and to pull their figures.

```bash
cd /users/entall/rd
experiments/tools/panel/install_service.sh    # install + enable + start; prints the URL
```

Run it as the experiment user, **not** with sudo. It listens on `:8765`; the URL and password
are in `~/.experiment_panel/url` and `/var/tmp/startup-2.txt`. It is installed by the CloudLab
startup script, so it is usually already up after a boot. Details and the API in
`experiments/tools/panel/README.md`.

---

## 2. 3 replicas vs 5 replicas

The question: what does widening one shard group (sg4) from 3 to 5 replicas cost?

**Topology.** `ansible/experiments/custom_scaleout_3to6/topology_5replica.yml` widens **only
sg4**, placing its two extra members on redis0 and redis1 and moving it to **port 8003**.
sg5/sg6 stay 3-wide. The 3-replica arm uses the default `topology.yml`.

**Run it** (2 arms x 2 reps, about 25 min):

```bash
cd /users/entall/rd/experiments/2026-11-18_deep_pipeline
NREP=2 ARMS="P3 P5" ./run.sh          # P3 = 3 replicas, P5 = 5 replicas, both --mode pairwise
```

Each arm writes `data/<arm>_r<n>/` with `arm.txt` (lincheck verdict + migration window),
`exp/` (server logs, YCSB, mpstat) and `lincheck/`. The last two are gitignored.

**The preconnect trap.** `env.sh` hardcodes `ycsb_preconnect` to ports 8000/8001/8002 of
redis3-5. Under `topology_5replica.yml` sg4 is on **8003**, so three of those nine endpoints do
not exist and the client warms connections against dead sockets. The run scripts override it
with the correct list (`PRE5`). If you write a new 5-replica runner, carry that override or the
two arms differ in two things, not one.

**Result as of 2026-11-18** (4 runs, lincheck 4/4 PASS): migration **9.04 / 9.08 s** at 3
replicas against **11.07 / 11.14 s** at 5. The cost is isolated to chain replication,
0.51 -> 1.05 s, because the majority goes from leader+F1 to leader+F1+F2 and that second hop is
a full store-and-forward relay. Donor transfer and index update are unchanged.

### Figures

```bash
cd /users/entall/rd/experiments/2026-11-13_client_confound
python3 experiments/tools/scaleout/paper_3vs5.py --out figs \
  "3 replicas=data/A_REP3_400_r1" "3 replicas=data/A_REP3_400_r2" \
  "5 replicas=data/C_REP5_400_fixed_r1" "5 replicas=data/C_REP5_400_fixed_r2"
```

Repeat a label to pool reps; bars then carry min-max error bars. Emits
`fig_{migration_window,timeseries,phase,cpu,whole_run}.{pdf,png}`, print-sized (3.33 in = one
column) and grayscale.

**Phase breakdown** (the per-group Gantt), two steps:

```bash
# 1. extract phases from one run's logs
python3 experiments/tools/scaleout/recovery_breakdown.py HEALTHY \
        data/<arm>/lincheck data/<arm>/exp bd/<arm>.png      # also writes bd/<arm>.json
# 2. render two runs side by side
CMU_DIR=experiments/tools/fonts/cmu \
TITLE_A="3 replicas" TITLE_B="5 replicas" \
python3 experiments/tools/scaleout/paper_3vs5_breakdown.py bd/A.json bd/B.json out.png
```

The breakdown renderer needs two fields the extractor does not write — `recv` (per-replica
batch receipt, from the `CHAIN-FORWARDED` log lines) and `durable` (per-group
`MGN_RECP_DURABLE applied` on the recipient). `experiments/2026-11-18_deep_pipeline/` has the
snippet that adds them. Both matter:

* the json's `repl`/`async` assume *majority = leader + F1*, true only at 3 replicas, so the
  renderer recomputes both from `recv` and the real 2f+1 rule;
* the commit line must be `MGN_RECP_DURABLE` on the **recipient**, not the donor's `DONE`. They
  differ by 0.02 s under pairwise but up to 0.40 s when rounds are pipelined, and the donor's
  `DONE` is when its *poll noticed*, not when the group committed.

Useful env: `PER_BLOCK_X=1` (each block its own x scale, for runs of very different length),
`SHOW_REPLICAS=1` (per-replica receipt rows), `SHOW_YCSB=1` (restore the throughput panel).

---

## 3. Crash suites

Scenario definitions and kill points: `ansible/experiments/custom_scaleout_3to6/scenarios.env`;
full explanation in `ansible/RUNBOOK_CRASH_SUITE.md`.

```bash
cd /users/entall/rd/ansible/experiments/custom_scaleout_3to6
export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500 \
       PROFILE=quick WORKLOAD=workloada_lin_quick_uniform \
       YCSB_THREADS=400 REPS=1 SCALEOUT_MODE=pairwise \
       OUT_ROOT=/tmp/lincheck/mysuite
./run_all.sh HEALTHY S1 S2 S5 S9 S10 S11 S12
cat /tmp/lincheck/mysuite/summary.txt    # one line per run; rc=0 PASS, 1 FAIL, 3 INCONCLUSIVE
```

About 6 min per scenario. `CHUNK_SLOTS=171` is what puts S1's kill in round 2 — see the comment
at the top of `experiments/2026-11-07_crash_suite_commit_point/run.sh` before changing it.

**Only one campaign at a time.** `run_all_lin.sh` takes `/tmp/cluster_in_use`, but it only
refuses when the file does *not* contain the word "lincheck" — so a second lincheck campaign
silently overwrites the first one's lock and both run against the same cluster. Check
`pgrep -af run_all_lin` before starting. (Found the hard way on 2026-11-18; the fix is to have
the lock record a pid and check it is alive.)

---

## 4. The "100 Gbit" page

```bash
cd /users/entall/rd/experiments/2026-11-07_crash_suite_commit_point
./run.sh            # the suite, staggered phases (HEALTHY S1 S2 S5 S8 S9 S10 S11 S12 S13)
./figures.sh        # figures + suite table from data/ -- no cluster needed
page/build_page.sh  # the page, the standalone HTML and the zip
```

`figures.sh` and `build_page.sh` work offline from `data/`, so you can re-cut the figures
without re-running anything. `build_page.sh` is where `BLOCK_MIB=12.1862` is set — see §0.

---

## 5. Things that will bite you

**`--mode deep` is known-unsafe — do not use it for results.** `scaleout_pairs.py` gained a
`deep` mode on 2026-11-18 that dispatches a pair's next round as soon as the previous one has
finished copying. It is ~15% faster (9.04 -> 7.65 s at 3 replicas, 11.07 -> 8.46 s at 5) and
**fails linearizability**: 3 passes in 13 runs, and 0 of 8 crash scenarios. Production mode is
`pairwise`. The default is `sequential`.

**postcheck and big datasets.** `postcheck.py` compares replicas by hashing their keyspace. It
used to pull every key *and value* over one socket with a 60 s timeout, which at 5M keys is
~830 MB per replica and times out — reported as `replicas FAIL error: closed`, with every later
check then finding no live replicas. It now asks the server for per-key digests
(`RAFT.DEBUG EXEC DEBUG DIGEST-VALUE`, ~25x less data). **That change is not yet verified
against a live cluster** — if `DIGEST-VALUE` is rejected through the raft debug path it will
fail loudly, and the fallback is to batch the old GET path instead.

**mpstat and pidstat files are appended across runs.** One had 34 date headers spanning three
days. Parse the date from each `Linux ... MM/DD/YYYY` header and carry it forward; matching on
time-of-day alone silently averages unrelated runs. `experiments/tools/scaleout/paper_3vs5.py`
does this correctly — copy from there.

**YCSB prints every status line twice.** Summing the log without de-duplicating doubles the
throughput. Same script has the de-dup.

**Two clocks.** YCSB logs UTC; mpstat, the redis logs and the migration window log host-local.
`paper_3vs5.py` derives the whole-hour offset per run by maximising sample overlap with the run
window rather than hardcoding it.

**NIC co-location at 5 replicas.** sg4's chain is redis3 -> redis4 -> redis5 -> redis0 ->
redis1, so F3 and F4 sit on hosts that are already donors for sg1 and sg2. redis0 can end up
sending its migration copy and a chain relay at the same time, in the same direction on one
NIC: both measured ~2x their solo time (978/1013 ms against ~505/~524). CPU shows nothing —
the contention is on the link. Figure: `experiments/2026-11-18_deep_pipeline/bd/plot_topology.py`.

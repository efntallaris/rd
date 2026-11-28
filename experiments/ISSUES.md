# Open issues, reruns and fixes

Companion to `RESULTS.md`. Everything here is either a known defect, a result that
needs re-measuring, or a question left open. Ordered by how much it affects a number
someone might publish.

Each item says **what**, **the evidence**, **the fix**, and **how to verify**.

---

## P1 — affects numbers already in RESULTS.md

### 1.1 The crash-scenario results come from a source state that no longer exists

**What.** `RESULTS.md` §2 puts the crash numbers (2026-11-20) next to the 3-vs-5 numbers
(2026-11-27) as if they were one campaign. They are not from the same build.

**Evidence.** Every run logs `Redis version=8.6.2 … commit=a716c361, modified=1`. The
`modified=1` is the point: the working tree was dirty on both dates and the two dirty
trees were different — `redis/src/cluster_rdma.c`, `redisraft/src/{cluster,raft}.c` and
several harness files were uncommitted until `7066ab2a` (2026-11-28). The embedded commit
hash is therefore *not* an identifier of what ran, and the 2026-11-20 source cannot be
reconstructed from git.

**Fix.** Nothing to fix in code — it is already fixed going forward, because everything is
now committed. What is needed is a re-measurement.

**Rerun.**
```bash
cd /users/entall/rd/experiments/2026-11-19_link_disjoint
pgrep -af "run_all_lin|run_lin_scenario"          # must be empty first
ARMS="S1 S2 S5 S9 S10 S11 S12" ./run.sh           # both schedules, ~2 h
```
Do it on the committed build and in a fresh dated directory, not over `crash_deep/` and
`crash_pairwise/`, so the old set stays available for comparison.

**Verify.** The healthy arm should land at 8.51 s (pairwise) and 7.06 s (deep) within
~0.15 s. If it does not, the build changed something and the crash deltas need rereading
before anything in §2 is quoted.

### 1.2 The published throughput figure mixes two run generations

**What.** `RESULTS.md` §5 and the `tput_compare` figure take the 50/50 pair from the
pre-hdr runs (158.4 / 174.2 kops/s) and the 95/5 pair from the hdr re-runs
(192.7 / 212.2). Same configuration, different runs.

**Evidence.** Re-measured on the hdr generation the 50/50 pair is **159.4 / 178.7**, so the
replication gap is +12.1% rather than the +10.0% quoted from the pre-hdr pair. Two runs of
one configuration differ by 2.1 points.

**Why it matters.** The paper's claim that the overhead is "the same on both mixes" rests
on +10.0% vs +10.1%. On one generation it is +12.1% vs +10.1% — still close, but no longer
the near-exact agreement that made the flatness look like a law.

**Fix.** Rebuild the figure from one generation:
```bash
cd /users/entall/rd/experiments/2026-11-24_no_replication
python3 scripts/tput_compare.py figures/other/tput_compare_column.png \
  "3 replicas"     ../2026-11-24_hdr_percentiles/data/R3/exp \
  "No replication" ../2026-11-24_hdr_percentiles/data/NR/exp  3.33
```

**Verify.** The generator prints its bands; `before` must read 159.4 and 178.7.

### 1.3 Two numbers in the draft paragraph match nothing measured

**What.** The draft says 95/5 serves 214.5 kops/s and the even split 176.6.

**Evidence.** The measured before-migration bands are 192.7 / 212.2 (95/5) and
159.4 / 178.7 (50/50). No band, in any run, in any generation, is 214.5 or 176.6.

**Fix.** Find where they came from before they go in the paper. They may be whole-run
`[OVERALL]` throughput rather than a band, or a different workload.

**Also.** "close to one ninth" overstates it: the loss against the no-replication figure
is 9.1% (about one eleventh); read the other way it is 10.0% added to the 3-replica
figure, one tenth.

---

## P2 — known defects in tooling

### 2.1 `tput_compare.py` averages READ and UPDATE latency unweighted

**What.** The mean-latency panel takes the plain mean of the two ops' `AverageLatency`
rather than weighting by the mix.

**Evidence.** Harmless on the published runs (~1.5% off, because quorum reads make read
and write latency nearly equal) but badly wrong on a local-read run: Q95's
`[READ 2096 us, UPDATE 4800 us]` averages to 3447 us when the mix-weighted mean is 2231.

**Fix.** Weight by each client's end-of-run op counts, as
`2026-11-26_overhead_mechanism/scripts/before_after.py` already does.

**Verify.** Throughput x latency must equal the in-flight concurrency, 800 for
2 clients x 400 threads. With the weighting fixed all eleven runs give 799–800; unweighted,
Q95 gives 1495.

### 2.2 `paper_3vs5.py fig_wholerun` sets `xlim` from the last label parsed

**What.** `ax.set_xlim(0, max(xs) * 1.22)` uses `xs` left over from the final loop
iteration rather than the maximum across all groups.

**Evidence.** Not triggered on the current data — the last group happens to be the longer
one — so the published figures are correct. It will clip a bar the first time the last
label is the shorter one.

**Fix.** Track the max across groups before setting the limit.

### 2.3 `paper_3vs5.py fig_wholerun` tick labels are crowded

Six 6-digit labels at 7.5 pt across ~3 in. They do not overlap but they are tight. A
thousands formatter (`250k`) or `MaxNLocator` would fix it. Cosmetic.

---

## P3 — open questions, not yet measured

### 3.1 The cut-through prototype patched a function that never runs

**What.** `c1a86c60` adds chunked relay to `chainWorkerHandleForward`, but the chain worker
dispatches on `item->has_recipe`:

```c
case CHAIN_WORK_FORWARD:
    if (item->has_recipe) chainWorkerHandleRecipeForward(item);   /* the live path */
    else                  chainWorkerHandleForward(item);          /* what was patched */
```

Every real `CHAIN-FORWARDED` carries a RECIPE trailer (the failover list of followers after
this one), so the recipe variant handles every relay.

**Evidence.** In `data/CP1_r1`, `CHAIN recipe:` appears 72 times and the patched function's
log line 0 times. The deployed binary *does* contain the change (`rdma-chain-cut-through-slots`
is in the binary on redis3 and redis4), so this is a wrong-target bug, not a build or deploy
failure.

**Status of the A/B.** CP1/CD1 are **null, not negative** — the code never executed. What the
A/B did establish is that the change is inert when disabled: on the new binary with the flag
off, CP0 ran 15.15 s against A5's 15.16 and CD0 ran 9.18 s against E5's 9.07, all PASS 200/200.

**Fix.** Move the chunk emission into `chainWorkerHandleRecipeForward`
(`cluster_rdma_chain.c:643`), or better, factor the per-slot write loop into a helper both
variants call — they differ only in what the final RPC carries, not in how blocks are written.

**Rerun.** `ARMS="CP0 CP1 CD0 CD1" NREP=1 ./run.sh` in
`experiments/2026-11-27_3vs5_reps`.

**Verify, in order.**
1. `grep -c "CHAIN cut-through: sess" data/CP1_r1/exp/logs/*/tmp/redis_logs/*.log` > 0 —
   otherwise the path still is not running and nothing else means anything.
2. CP0/CD0 still reproduce 15.16 / 9.07 — the flag is still inert when off.
3. Lincheck PASS 200/200 on all four.
4. Only then read the durations.

**Expected.** This stage moves the **async tail only** (1.10 → ~0.68 s at five nodes), not
the majority hop, because F1 still learns of a round from the leader's single notice. Do not
expect a large change in migration duration under pairwise, where the tail is off the
critical path.

### 3.2 Stage 2: leader to F1 chunk notices

**What.** The majority hop is leader→F1 plus F1→F2. Stage 1 cannot shorten it because F1
is told of a round once. Emitting a chunk notice from `rdmaLeaderChainForwardPipelined`
(the boundary is already computed there for the `PERCHUNK CHAIN` log) would take the 5-node
majority hop from 1.01 s to ~0.63 s.

**Why it is held back.** This moves when a write becomes durable. Four things to settle
first, none verified:
- `rdmaMgnReceivedAsync` fires once per `CHAIN-FORWARDED`; with chunk notices it must still
  fire once, at the last chunk, or the leader's majority accounting breaks.
- The RECIPE trailer for failover rides the same RPC, and the retry path is already guarded
  against double-registering slices (`cluster_rdma_chain.c:229`).
- `chainFwdWriteBegin/End` brackets a whole batch against a concurrent promotion-apply.
- The successor's apply is deferred and looks separable — the one piece arguing for
  feasibility.

A blocking TCP round trip per chunk is ~100 us against 126 ms of chunk, so the notice
itself is not the concern; correctness is.

### 3.3 `PROFILE=full` (30M keys) has never been run here

**What.** Every number is `PROFILE=quick` — 300k records, 90 s. The paper-scale profile is
30M keys and a 3-minute run.

**Blocked on.** `/mnt/aqsnap` is not mounted on any host (`df` falls through to the root
disk) and the `ws30m_3to6` snapshot from 2026-10-05 is gone.

**Rerun.** `tasks/dataset/setup_disk.yml` across 10 hosts (mkextrafs; `sda` has ~375 GB
unallocated), rebuild the snapshot with `dataset_create.yml`, then ~17 min per scenario.
Budget 2–3 h. The 5-replica arm at 30M is untested for memory on 62.7 GiB hosts.

### 3.4 The p99.9 stall mechanism is inferred, not instrumented

**What.** The 3-replica p99.9 bump during migration is mix-invariant (+43% at 50/50, +46%
at 95/5) while the no-replication bump collapses (+31% → +3%). The proposed explanation —
3-replica stalls driven by migration machinery, no-replication stalls driven by client
writes on in-flight slots — is inference from timing, not from instrumentation.

**Test.** A 100/0 read-only pair, ~13 min. If the explanation holds, the no-replication
bump should vanish entirely and the 3-replica one should persist.

### 3.5 Deep's correctness record is 22 of 22, which is not a proof

On 2026-11-18 deep passed lincheck in 3 runs of 13. In this campaign it passed 6 of 6 on
the 3-vs-5 arms and 16 of 16 across the depth sweep. That is a real improvement from the
migration-correctness fixes, but 22 clean runs is not grounds for dropping the verdicts
from the reporting. Keep deep reported with its lincheck result attached.

### 3.6 Deep is not proven link-disjoint

`check_disjoint.py` models the pairwise schedule only. `scripts/tx_overlap.py` measures the
deep case from the receipts instead and finds the overlaps are all intra-pair (the same
pair's next round entering a hop the previous has not drained), zero cross-pair. That is a
measurement on the runs we have, not a property of the placement.

### 3.7 `scenarios.env` still addresses S9 at the wrong host

Deliberate: `scenarios_spread.env` overrides it and `scenarios.env` is left untouched so
earlier results stay reproducible. Worth a comment in `scenarios.env` itself, since the
silent-no-op failure mode (S9 stops being a cross-pair double crash and still reports PASS)
is easy to walk into.

---

## Fixed during this campaign, for the record

| | |
|---|---|
| `paper_3vs5_breakdown.py` | in-bar durations drew *under* the "group durable" rule, which landed on a digit of "1.11 s" and made it read "1.1 s". Now above the rules with a stroke in the bar's fill. |
| `depth_table.sh` | the duration regex matched the `1` in `sg1` before reaching the number, reporting every mean as 1.00 s. |
| `collect.py` | dropped the milliseconds of the migration start, shifting a band edge and moving a sample (N50 181.3 → 181.5). |
| `fig_allpairs.py` | bar height divided by the track count *as well as* advancing a row per track, so a 3-track lane drew bars a third as tall as its labels. |
| `fig_allpairs.py` | lane-banding loop never advanced `y`, so every band stacked on the bottom lane. |
| `fig_allpairs.py` | label threshold of 5.5% of the axis left one lane labelled for one pair and bare for the next. |
| column figures | inherited the generator's *wide* default row height, producing a 13.7 in tall block with clipped axis labels. |
| `Measurements.java` | `measurementtype=timeseries+hdrhistogram`, so percentiles are available without changing the status line every existing parser reads. |

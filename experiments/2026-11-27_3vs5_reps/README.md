# 3 vs 5 replicas, repeated on the current build (2026-11-27)

Twelve runs: 3 reps x {S3, S5, D3, D5}, all HEALTHY, **all PASS with 200/200 linearizable
keys, 0 violating, 0 timed-out, 0 lost-write, every postcheck clean**.

`./run.sh` reproduces them (resumable; a finished run drops `.done`). `runs.csv` is the
per-run table. Figures in `figs/pairwise/` and `figs/deep/`.

## Why a new directory

The 3-vs-5 runs in `2026-11-19_link_disjoint/data` predate the `rdmaWriteFlipSync` fix in
`redis/src/cluster_rdma.c` (the node count in `RAFT.SHARDGROUP WRITE_FLIP` was hardcoded to
3, so a group whose width is not 3 got a wrong-arity error). The 5-replica arm had never
been measured against that fix. `paper_3vs5.py` pools same-label runs into a mean with a
min-max range, so mixing old and new reps under one label would have been invisible in the
figure. All twelve runs here are on the build deployed now.

## Configuration, identical to 2026-11-19_link_disjoint/run.sh

ROUNDS=4 (683 slots per round; four rounds move all 2730 slots a donor gives up),
CHUNK_SLOTS=171, election timeout 500 ms, PROFILE=quick (300k keys, 90 s run),
`workloada_lin_quick_uniform`, 400 YCSB threads per client,
`inventory_scale3to6_spread.ini`, HEALTHY only. The single variable between S3/S5 and
between D3/D5 is sg4's width.

| arm | topology | sg4 | schedule |
|---|---|---|---|
| S3 | `topology_spread3.yml` | redis3,4,5 | pairwise |
| S5 | `topology_spread5.yml` | redis3,4,5,8,9 | pairwise |
| D3 | `topology_spread3.yml` | redis3,4,5 | deep, depth 2 |
| D5 | `topology_spread5.yml` | redis3,4,5,8,9 | deep, depth 3 |

DEPTH: `scaleout_pairs.py` caps rounds in flight per pair at `--depth`. At five replicas
the chain is two hops longer, so depth 2 leaves the pipeline waiting on the commit it was
meant to overlap -- the cap binds before the chain does. 3 replicas at 2, 5 at 3.

## Migration duration (COLD-EXCLUDED), seconds

| arm | reps | mean | min | max |
|---|---|---|---|---|
| 3 replicas, pairwise | 8.56 8.53 8.51 | **8.533** | 8.51 | 8.56 |
| 5 replicas, pairwise | 10.62 10.75 10.63 | **10.667** | 10.62 | 10.75 |
| 3 replicas, deep d=2 | 7.07 7.03 7.02 | **7.040** | 7.02 | 7.07 |
| 5 replicas, deep d=3 | 7.75 7.79 7.68 | **7.740** | 7.68 | 7.79 |

    5 vs 3 replicas,  pairwise : +25.0%
    5 vs 3 replicas,  deep     :  +9.9%
    deep vs pairwise, 3 repl.  : -17.5%
    deep vs pairwise, 5 repl.  : -27.4%

Reproducibility is far tighter here than for throughput: the spread over three reps is
0.05 s on the 3-replica arms and 0.13 s on the 5-replica ones, against ~2 points of
run-to-run spread on YCSB throughput (see `2026-11-26_overhead_mechanism/README.md`).

**Pipelining absorbs most of the width penalty.** Two extra replicas cost 25% of the
migration under pairwise and 10% under deep, and deep buys more at five replicas (-27.4%)
than at three (-17.5%) -- which is what it should do if the extra chain hops are exactly
what the pipeline hides, and is the evidence for running the wider chain at depth 3.

**Deep passed 6 of 6.** Against 3 passes in 13 runs on 2026-11-18, before the
migration-correctness fixes. Still reported with its verdicts attached rather than folded
into the baseline: six runs is six runs, and `check_disjoint.py` proves
`topology_spread{3,5}.yml` link-disjoint only for the PAIRWISE schedule -- deep holds up to
`--depth` rounds of the same pair in flight, a wider overlap window than the checker models.

## Figures

Built with `experiments/tools/scaleout/paper_3vs5.py`, reps pooled per label (mean drawn,
min-max annotated). Run TWICE -- pairwise into `figs/pairwise/`, deep into `figs/deep/` --
because `style()` picks its colour by testing whether the label contains "5", so putting
all four arms in one call would render pairwise and deep identically.

    T=/users/entall/rd/experiments/tools/scaleout
    python3 -I "$T/paper_3vs5.py" --out figs/pairwise --width 3.33 \
      "3 replicas=data/S3_r1" "3 replicas=data/S3_r2" "3 replicas=data/S3_r3" \
      "5 replicas=data/S5_r1" "5 replicas=data/S5_r2" "5 replicas=data/S5_r3"

| figure | what |
|---|---|
| `fig_whole_run` | **the whole run**: aggregate throughput and mean READ latency from the YCSB `[OVERALL]` block, i.e. all 90 s, not just the migration |
| `fig_migration_window` | migration duration, 3 against 5, with the min-max bar |
| `fig_timeseries` | throughput and latency per second, both arms' migration windows shaded |
| `fig_phase` | throughput and read latency in the before / during / after bands |
| `fig_cpu` | per-host CPU in those three bands, all 12 hosts |

Each is PDF and PNG. `--width 3.33` is one column, but `fig_whole_run` and `fig_phase` lay
out two panels of that width, so they come out ~6.7 in -- full width in a two-column paper.

Checked by rendering and looking at all ten: no collisions, clipping or overdrawn bars. One
cosmetic nit left alone because the generator is shared with the published figures: the
throughput panel of `fig_whole_run` carries six 6-digit x-tick labels at 7.5 pt, which is
tight (they do not overlap). One latent bug in `fig_wholerun`, not triggered here:
`ax.set_xlim(0, max(xs) * 1.22)` uses `xs` from the LAST label parsed rather than the max
across labels, so a bar could overflow the axis if the last group were the shorter one.

## Phase breakdown

`./build_breakdown.sh` -> `figs/breakdown/{pairwise,deep}_3v5_{column,wide}.{pdf,png,svg}`.

The breakdown reads ONE run's node logs, so unlike `paper_3vs5.py` it cannot pool reps.
Each arm is represented by the rep whose COLD-EXCLUDED duration is nearest that arm's
three-rep mean -- the median run, not the first:

    S3 8.56 8.53 8.51   -> mean  8.533 -> r2      D3 7.07 7.03 7.02 -> mean 7.040 -> r2
    S5 10.62 10.75 10.63 -> mean 10.667 -> r3     D5 7.75 7.79 7.68 -> mean 7.740 -> r1

Lane durations, mean over the four rounds of pair A. "Chain replication" and "Async chain
replication" are rebuilt from the per-replica receipts exactly as
`paper_3vs5_breakdown.py:205-222` does, because the json's own `repl`/`async` assume
majority = leader + F1, which only holds at n=3: a 2f+1 group commits once f followers
hold the batch, so the majority hop runs to F_f and F_f -> ... -> tail is the genuinely
asynchronous part.

| phase | pairwise 3 | pairwise 5 | | deep 3 | deep 5 | |
|---|---|---|---|---|---|---|
| Donor to recipient transfer | 0.50 s | 0.50 s | x1.00 | 0.51 s | 0.50 s | x1.00 |
| Index update on leader | 0.51 s | 0.51 s | x1.00 | 0.51 s | 0.51 s | x1.00 |
| Chain replication | 0.51 s | **1.05 s** | **x2.07** | 0.51 s | **1.13 s** | **x2.21** |
| Async chain replication | 0.55 s | 1.11 s | x2.01 | 0.67 s | 1.11 s | x1.67 |
| round cadence (done to done) | 0.72 s | **0.86 s** | +0.14 s | 0.54 s | **0.56 s** | **+0.02 s** |

**Only one phase changes.** The RDMA copy and the leader's index update are 0.50-0.51 s
whatever the group's width -- they do not touch the chain. Chain replication doubles,
0.51 -> 1.05 s, because a majority of five needs two hops (L -> F1 -> F2) where a majority
of three needs one, and the relay is store and forward: a follower must hold the whole
batch before passing it on, so the second hop costs a full transfer. The leader's own hop
to F1 overlaps the donor's send and is nearly free.

**And the cadence is where pipelining shows up.** The extra hop costs 0.14 s per round of
round-to-round cadence under pairwise but only 0.02 s under deep. Over the twelve rounds
(4 rounds x 3 pairs) that is ~1.7 s against ~0.2 s, which is most of the difference between
the +2.13 s and +0.70 s end-to-end penalties; the remainder is the last round's tail, which
no amount of pipelining can overlap with anything.

### One fix to the shared generator

`experiments/tools/scaleout/paper_3vs5_breakdown.py` drew the in-bar duration at
`zorder=4`, UNDER the "group durable" rule (`zorder=5`) and tying with "handover complete"
(`zorder=4`, drawn later, so it won). On the 5-replica deep run the durable rule landed on
the middle digit of "1.11 s", which then read as "1.1 s" -- a wrong number, not a blemish.
The label now sits at `zorder=8` with a stroke in the bar's own fill, so the rule breaks
cleanly around the glyphs. Backup of the previous file is in the session scratchpad.
This also improves `2026-11-19_link_disjoint/figs9` and the norepl comparison when rebuilt.

The column variants need `ROW_H=0.26 FS=8 FS_SM=6.5 LEG_NCOL=3` (the numbers
`build_figs_norepl.sh` already uses). Without them the generator's wide default row height
makes a 13.7 in tall block at 3.33 in, with both axis labels clipped and the bar labels
overprinting each other.

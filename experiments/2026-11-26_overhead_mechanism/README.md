# Why is the 3-replica overhead ~10% on both workload mixes? (2026-11-26)

Six runs, all HEALTHY, all PASS with 200/200 linearizable keys and every postcheck clean.
`./scripts/matrix.sh` rebuilds every number below from the run directories.

## The question

The published comparison says a 3-replica cluster serves ~10% less than a 1-node-per-group
cluster, and about the same ~10% at 50/50 and at 95/5, although 50/50 issues ~8x more writes
per second. The draft paragraph concluded that the overhead must be the followers' *presence*
-- CPU and NIC stolen from the leaders by co-resident follower processes.

That inference does not follow, for a reason that is in the harness rather than in the data:
every run had `--raft.quorum-reads yes` (`lincheck/run_lin_scenario.sh:39`, default
`QUORUM_READS=${QUORUM_READS:-yes}`, fed to `--raft.quorum-reads` in
`tasks/cluster/start_redisraft_instances.yml:107`). Under quorum reads a READ also takes the
Raft path. So "a cost charged per operation" predicts a mix-invariant overhead exactly as
well as "a static cost of the followers' presence" does. Two arms separate them.

## Arms

| arm | topology | mix | quorum reads | what it isolates |
|---|---|---|---|---|
| L50, L95 | `topology_leaderalone.yml` | 50/50, 95/5 | yes | co-residency: the 6 donor followers move OFF redis0/1/2, so each client-facing host runs 1 instance instead of 3 |
| Q50, Q95 | `topology_spread3.yml` | 50/50, 95/5 | **no** | the read path: reads stop taking the Raft round trip, writes still do |
| N50, N95 | `topology_norepl.yml` | 50/50, 95/5 | **no** | control: what a 1-node group pays for a quorum read, and the local-read baseline |

Held fixed at the 2026-11-24 settings: deep depth 2, ROUNDS=4, CHUNK_SLOTS=171, election
timeout 500 ms, 400 YCSB threads x 2 clients, 300k records,
`inventory_scale3to6_spread.ini`, percentiles on.

`topology_leaderalone.yml` is verified link-disjoint by
`experiments/2026-11-19_link_disjoint/check_disjoint.py`, and keeps the same 3-instance
per-host maximum as `topology_spread3.yml`, so `env.sh`'s RDMA memory guard is unchanged.

## Before-migration throughput, kops/s summed over both clients

|                 | 50/50 quorum | 50/50 local | 95/5 quorum | 95/5 local |
|-----------------|-------------:|------------:|------------:|-----------:|
| no replication  |        178.7 |   **181.3** |       212.2 |  **234.4** |
| 3 replicas      |        159.4 |   **170.8** |       192.7 |  **235.4** |
| leader-alone    |        159.0 |           - |       192.4 |          - |
| overhead        |      -10.8%  |   **-5.8%** |      -9.2%  |  **+0.4%** |

## Three findings

**1. Co-residency costs nothing.** Moving the followers off the client-facing hosts changed
throughput by -0.3% (50/50) and -0.2% (95/5) -- both negative, both far inside the
run-to-run spread (two runs of the same 50/50 config differ by 2.1 points: 158.4 and 159.4).
The intervention did happen: redis0's resource profile became identical to the
no-replication arm's (one instance, 92% of the machine idle) and throughput did not move.
This also rules out last-level cache and memory bandwidth, the one channel pidstat cannot see.

**2. The leader's single thread is the bottleneck in every configuration.** From the pidstat
the harness already records in every run (`<host>_pidstat.txt`,
`tasks/monitor/start_monitoring.yml`): every donor leader sits at 100% CPU -- one saturated
thread -- in all eleven runs, while the 20-core machines are 87-94% idle and the 25 GbE port
carries 8-22 MB/s of 3125 MB/s. The followers' 0.1-1.0 of a core cannot be taking anything
from a thread that is already getting its full 100% with 19 cores free beside it.
So the overhead is extra *instructions on the saturated thread*, charged per operation,
not contention for any machine resource.

**3. The overhead is TWO costs that happen to sum to the same number, not one flat cost.**
Decomposing the published (quorum-read) overhead, in kops/s:

| mix | total | write path | read path |
|---|---|---|---|
| 50/50 | 19.3 (10.8%) | 10.5 (54%) | 8.8 (46%) |
| 95/5  | 19.5 ( 9.2%) | -1.0 (-5%) | 20.5 (105%) |

*write path* = replication measured with local reads; *read path* = the extra cost of a
quorum read across three nodes rather than one. The two deficits are 19.3 and 19.5 kops/s --
near-identical in absolute terms, which is what made the percentages look flat -- but they
are composed completely differently. At 95/5 the write path is unmeasurable and the whole
overhead is read-path; at 50/50 it is roughly half and half.

As leader CPU per operation (each leader at 100% = one core-second/s, three donor groups):

| | quorum reads on a 3-replica group | replication of a write |
|---|---|---|
| 50/50 | 2.51 us per read | 2.03 us per write |
| 95/5  | 2.97 us per read | (unmeasurable, -1.1 +/- 5) |

Those are the invariants: ~2.5-3.0 us of leader CPU per read for a 3-way quorum read, and
~2.0 us per write for replication. They predict the 95/5 write-path cost as
0.05 x 2.03 = 0.10 us/op, 0.8% of the 12.74 us/op budget, i.e. inside the noise -- which is
what was measured. A single-node group pays much less for a quorum read (1.41 us per read at
95/5, 0.48 us at 50/50, the latter within noise of zero), so most of the read-path cost is
the replication, not the barrier itself.

## Caveats

- `QUORUM_READS_LIST=no` changes the consistency model. The Q/N arms are mechanism probes,
  not throughput results to publish for the system. (All six still passed lincheck, because
  the 200 linearizability keys are driven by `LinHistoryClient`, not by YCSB.)
- Run-to-run spread on an identical configuration is ~2 points of throughput. Differences
  smaller than that are not differences.
- `scripts/before_after.py` weights the per-second READ/UPDATE mean latency by each client's
  op mix. `experiments/2026-11-24_no_replication/scripts/tput_compare.py` takes the
  UNWEIGHTED mean: within ~1.5% on the four published runs, where quorum reads make read and
  write latency nearly equal, but badly wrong on a local-read run (Q95's 2096 us / 4800 us
  averages to 3447 us when the mix-weighted mean is 2231 us). With the weighting fixed, all
  eleven runs satisfy the closed-loop identity throughput x latency = 799-800, which is 800
  threads in flight -- a good check on both parsers.
- The migration window is 6.86-7.32 s in all eleven runs and does not separate the arms.

## Figures

`./scripts/collect.py csv/runs.csv && ./scripts/make_csv.py` rebuilds the CSVs;
`CMU_DIR=../tools/fonts/cmu python3 -I scripts/fig_<name>.py figures/fig_<name>_column.png 3.33`
rebuilds a figure (`6.9` for the wide version). Each generator prints the numbers it draws.

| figure | what it shows |
|---|---|
| `fig_matrix` | the whole 2x2x2: throughput for {3 replicas, no replication} x {quorum, local reads}, one panel per mix. The 95/5 local-reads pair is a dead heat. |
| `fig_split` | the published overhead split into write path and read path. Two near-equal totals, completely different composition. |
| `fig_cpu` | CPU on a client-facing host. The leader is one saturated thread at 100% of a core in every configuration, on 20-core hosts. |
| `fig_placement` | the leader-alone arm: followers moved off the client-facing hosts, throughput unchanged, against the no-replication line it was supposed to reach. |

Each is written as PDF, SVG and PNG at 3.33 in (`_column`) and 6.9 in (`_wide`),
Computer Modern, Type 42 fonts.

## CSVs

| file | rows | what |
|---|---|---|
| `csv/runs.csv` | 10 | one per run: before/dip/after throughput, mix-weighted latency, migration length, leader and follower CPU, machine busy, 25 GbE MB/s |
| `csv/decomposition.csv` | 2 | the write-path / read-path split per mix, with the two quorum-read costs |
| `csv/ycsb_per_second.csv` | 1792 | per-second throughput and per-op mean latency, per client, `t_s` measured from each run's own COLD-EXCLUDED migration start |
| `csv/percentiles.csv` | 40 | whole-run p50..p99.99 per client per op, with the operation counts |

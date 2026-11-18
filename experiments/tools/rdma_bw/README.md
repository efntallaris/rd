# Raw RDMA bandwidth

What the fabric gives, measured the way the migration uses it — the ceiling every migration
throughput number is read against. No redis, no playbook, no YCSB: `perftest` between the donor and
recipient hosts, connected with **rdma_cm** (`-R`), the same path `rdma_migration/rdma_server.c`
takes, so the device, GID index and MTU are the migration's and not another interface's.

First measurements, 2026-11-10, 2 MiB messages, 3-5 s each:

| scenario | result | of the ceiling |
|---|---|---|
| `WRITE` | 23.13 Gb/s per pair, the same on all three | 100% |
| `READ` | 23.14 Gb/s | 100% |
| `SEND` | 23.14 Gb/s | 100% |
| `WRITE_QP` (4 QPs) | 23.13 Gb/s — one QP already saturates the link | 100% |
| `WRITE_BIDIR` | 46.24 Gb/s both directions together | 100% of 2 x 23.1 |
| `WRITE_ALL` | 69.40 Gb/s, the three pairs at once | 100% of 3 x 23.1 |

So a 25 Gb/s RoCE link at MTU 1024 carries ~23.1 Gb/s of payload — the figure
`ansible/lincheck/FIXES_LOG.md` reasons with, now measured rather than derived — the link is full
duplex, and the fabric carries all three donor -> recipient pairs at full rate at the same time:
the switch is not what limits a 3 -> 3 migration.

## Run it

From the panel: the **RDMA bandwidth** tab — pick the scenarios, set what you want to change, and
**Run now** (or queue it). The measurements appear as they land, with buttons for the `run.log`,
the `results.csv`, the raw perftest output of every measurement, and every past run.

From the controller:

```bash
experiments/tools/rdma_bw/run_bw.sh                      # WRITE READ WRITE_QP
experiments/tools/rdma_bw/run_bw.sh WRITE WRITE_ALL      # pick scenarios
BW_SIZES="2097152" BW_DURATION=20 experiments/tools/rdma_bw/run_bw.sh WRITE
```

It takes `/tmp/cluster_in_use` while it runs: a measurement is only a ceiling if nothing else is on
the wire, and it must not start in the middle of a migration.

## Scenarios (`scenarios.env`)

| scenario | what it measures |
|---|---|
| `WRITE` | RDMA WRITE, one QP per pair — the verb the slot copy uses |
| `READ` | RDMA READ, one QP per pair — the verb a recovery fetch uses |
| `SEND` | SEND/RECV, one QP per pair — the control path's verb |
| `WRITE_QP` | WRITE over `BW_MULTI_QPS` QPs — the migration's parallel streams |
| `WRITE_BIDIR` | WRITE both ways at once — donor shipping while its recipient chains on |
| `WRITE_ALL` | every pair writing at the same time — what a 3 → 3 migration asks of the fabric |

`WRITE_ALL` compares the sum of the pairs against `pairs × BW_CEILING_GBPS` and `WRITE_BIDIR`
against `2 × BW_CEILING_GBPS` (`BW_CEIL_MULT` in `scenarios.env`, because perftest sums both
directions of a full-duplex link); the others compare the mean of the pairs against one link.

## NICs

Every node has four Mellanox ports and two have a link (2026-11-10, all six redis and both ycsb hosts):

| port | ibdev | link | network | |
|---|---|---|---|---|
| `ens1f1np1` | mlx5_3 | 25 Gb/s | 10.10.1.0/24 | the experiment network: the migration and this test, ceiling 23.1 Gb/s |
| `eno49np0` | mlx5_0 | 10 Gb/s | 128.110.218.x | control and public: ssh, ansible, the panel. Measures 9.26 Gb/s, but a run saturates it |
| `eno50np1` | mlx5_1 | down | – | not cabled by the profile |
| `ens1f0np0` | mlx5_2 | down | – | not cabled (sysfs prints 40 Gb/s for it: that is a default readout, not a link) |

The panel's **NIC** dropdown lists these, offers the two that are up and addressed on every host, and
says why the others are not available. Note that perftest's output header prints
`Device: mlx5_0` whatever `-R` connected through; the port counters are the truth, and they say the
25 Gb/s port carries all of it (8.80 GiB on mlx5_3 vs 0.00 GiB on mlx5_0 during a 3 s run).

## Knobs

| variable | default | |
|---|---|---|
| `BW_IFACE` | *(empty)* | the NIC to measure, e.g. `ens1f1np1`; the panel's **NIC** dropdown sets this. Empty = whichever interface carries `BW_NET` |
| `BW_PAIRS` | `redis0:redis3 redis1:redis4 redis2:redis5` | donor:recipient, the pairs of `topology.yml` |
| `BW_SIZES` | `4096 65536 262144 1048576 2097152` | bytes; 2 MiB is one landing block |
| `BW_DURATION` | `5` | seconds per measurement |
| `BW_MULTI_QPS` | `4` | QPs for `WRITE_QP` |
| `BW_CEILING_GBPS` | `auto` | the 100% mark. `auto` = 92.4% of the chosen NIC's negotiated speed, which is the payload a RoCE link carries at MTU 1024 (measured 23.14 of 25 Gb/s, and 9.26 of 10 Gb/s — so the estimate is good to about ±1%, and a measurement can read 101%) |
| `BW_PASS_PCT` | `80` | PASS when the best size reaches this much of the ceiling |
| `BW_WARMUP` | `0` | perftest `--perform_warm_up`; **leave it off** — in perftest 4.4 it never returns with small messages (4 KiB hangs, 2 MiB is fine), and in duration mode it changes nothing: 2 MiB reads 23.14 Gb/s either way |
| `BW_TIMEOUT_PAD` | `30` | seconds a measurement may take beyond `BW_DURATION` before it is killed and reported as "no result" |
| `BW_PORT` | `18515` | first CM port; one per pair |
| `BW_NET` | `10.10.1.` | the subnet whose interface is used when `BW_IFACE` is empty |

## Output

```
$OUT_ROOT/<SCENARIO>_qna_<ts>/run.log        live log (the dashboard tails it)
$OUT_ROOT/<SCENARIO>_qna_<ts>/results.csv    scenario,verb,mode,pair,size_bytes,gb_s,mb_s,pct_of_ceiling
$OUT_ROOT/<SCENARIO>_qna_<ts>/raw/           the perftest output of every run
$OUT_ROOT/summary.txt                        one line per scenario, the panel's format
```

Every measurement has a deadline on both sides (`BW_DURATION + BW_TIMEOUT_PAD`), so one bad
combination fails its own measurement and the campaign carries on instead of hanging.

A scenario **PASSes** when every measurement produced a number and the best size reaches
`BW_PASS_PCT` of the ceiling; it **FAILs** when a measurement did not run (the raw file then holds
both sides' output) or when the fabric is slower than expected — a link that negotiated the wrong
speed, a host whose RoCE interface is down, or a neighbour using the wire.

`perftest` is not in the CloudLab image; the script installs it with `apt-get` on the hosts it needs
the first time, the way `cloudlab_setup.sh` installs `python3-yaml`.

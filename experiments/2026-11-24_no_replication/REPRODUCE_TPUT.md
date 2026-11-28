# Reproducing the throughput comparison (3 replicas vs no replication)

The figure is `figures/other/tput_compare_{column,wide}.{pdf,svg,png}`; the generator is
`scripts/tput_compare.py`. The generator prints every number it draws, so the figure and the
prose cannot drift apart.


## 1. The one command

```bash
cd /users/entall/rd/experiments/2026-11-24_no_replication
./build_figs_norepl.sh render
```

That rebuilds the whole no-replication figure set, the throughput comparison included, and
echoes the bands. If you only want the throughput figure, call the generator directly:

```bash
cd /users/entall/rd/experiments/2026-11-24_no_replication
export CMU_DIR=/users/entall/rd/experiments/tools/fonts/cmu    # Computer Modern; omit for DejaVu

python3 scripts/tput_compare.py \
    figures/other/tput_compare_column.png \
    "3 replicas"     /users/entall/rd/experiments/2026-11-19_link_disjoint/crash_deep/HEALTHY/exp \
    "No replication" norepl_deep/HEALTHY/exp \
    3.33
```

`tput_compare.py <outfile> <labelA> <runA/exp> <labelB> <runB/exp> [width_in]`

- The extension of `<outfile>` is ignored: it always writes `.pdf`, `.svg` and `.png`.
- `width_in` is the figure width in inches. `3.33` = single column (smaller type, `COMPACT`
  mode); `6.9` = full width. Those are the two the build script ships.
- It takes exactly two runs, in the order they should be coloured: A is `#0072B2` (blue),
  B is `#D55E00` (orange).
- A `UserWarning` about `tight_layout` and a `TeX NOT subset` line on stderr are both
  harmless and appear on every run.


## 2. What each run directory must contain

`<run>/exp` needs only two things:

| path | what the generator takes from it |
|---|---|
| `migration_window.txt` | the `COLD-EXCLUDED` start (`[HH:MM:SS.mmm ->`) and its duration |
| `ycsb/*/tmp/ycsb_output_ycsb*` | the per-second YCSB status lines (files with `load` in the name are skipped) |

Nothing else is read — no lincheck directory, no breakdown JSON. So any two runs with those
two artefacts can be compared, not just these two.

The two used here:

```
3 replicas      /users/entall/rd/experiments/2026-11-19_link_disjoint/crash_deep/HEALTHY/exp
                COLD-EXCLUDED 7.06s  [05:40:19.829 -> 05:40:26.894]   2 YCSB clients
no replication  /users/entall/rd/experiments/2026-11-24_no_replication/norepl_deep/HEALTHY/exp
                COLD-EXCLUDED 6.99s  [13:46:23.264 -> 13:46:30.250]   2 YCSB clients
```

**Clock alignment.** The two runs started at different wall-clock instants, so each one's
series is shifted so **t = 0 is its own COLD-EXCLUDED migration start**. The YCSB stamps are
UTC and the redis logs are local time, so the generator anchors the window's `HH:MM:SS` on the
day of the first YCSB sample, adds the host's UTC offset, and then takes whichever of the
neighbouring days lands within ±12 h. That is the only step in the script that could go wrong
if you move the data to a host in another timezone.


## 3. Knobs

There are no environment knobs except `CMU_DIR`. Everything else is a constant at the top of
the drawing section, and these are the ones worth knowing:

| name | value | what it does |
|---|---|---|
| `X0, X1` | `-9.5, 30.5` | the plotted window, in seconds from the migration start |
| `band(tp, -10, 0)` | | the **before** mean |
| `band(tp, dur+5, dur+20)` | | the **after** mean (5 s of settling skipped) |
| `dip` | `min` over `0 <= t <= dur+1` | the lowest second in the migration |
| y-ticks | `range(0, top*1.14, 100)` | every 100 kops/s — matplotlib's default put ticks only at 0 and 200, which made the before/after gap unreadable |
| `DUR - SHORT >= 0.25` | | the two windows are shaded as one unless they genuinely differ; here they differ by 0.07 s, about a third of a line width, so one band is drawn and the caption carries the 0.07 s |


## 4. The numbers it prints

```
                      before       dip     after     dip %    mig s
3 replicas             158.4     152.5     284.4     -3.7%     7.06
                        5.05      5.27      2.81                     latency ms (peak, not dip)
No replication         174.2     167.3     318.5     -4.0%     6.99
                        4.59      4.79      2.51                     latency ms (peak, not dip)

  before  +10.0%   after  +12.0%   (second run against the first)
```

Throughput is the **sum** over YCSB clients; latency is the mean of the READ and UPDATE
`AverageLatency(us)` on each status line, **weighted by that client's throughput that second**
(an unweighted mean would let an idle client count as much as a busy one).

### There is deliberately no "during" mean

Throughput ramps from the 3-group level to the 6-group level across the window, so a mean over
it measures where the ramp happened to be sampled, not a property of the system. The
no-replication run's own samples, straight out of the CSV:

```
t=19  170.2   t=22  174.3   t=25  273.9
t=20  167.3   t=23  187.7   t=26  320.6
t=21  168.4   t=24  212.8   t=27  321.6
```

The two runs do not even hold the same number of 1-second samples in their windows (8 against
7). An earlier cut of this script did average that band and both runs came out at exactly
193.5 kops/s — a coincidence of a ramp sampled differently, which would have read as a finding.
The before / dip / after bands replaced it.


## 5. Checking the numbers without the script

`csv/ycsb_per_second.csv` (from `scripts/ycsb_csv.py`, which parses the same status lines) has
the no-replication run second by second, with `t_s` measured from the first YCSB sample.
`csv/runs.csv` gives that run's `migration_start_s = 19.00`, so the before band is t = 9..18
and the after band t = 31..46:

```bash
awk -F, 'NR>1 && $2>=9  && $2<=18 {s+=$4;n++} END{printf "before %.1f (n=%d)\n", s/n, n}' csv/ycsb_per_second.csv
awk -F, 'NR>1 && $2>=31 && $2<=46 {s+=$4;n++} END{printf "after  %.1f (n=%d)\n", s/n, n}' csv/ycsb_per_second.csv
```

gives `before 174.2 (n=10)` and `after 318.4 (n=16)`, against the generator's 174.2 and 318.5.
The 0.1 is the band edge: `runs.csv` anchors on the FULL window and the generator on
COLD-EXCLUDED, which here differ by 0.13 s, so one second falls on the other side of the edge.

To get the same CSV for the 3-replica run, point `ycsb_csv.py` at it:

```bash
tmp=$(mktemp -d); mkdir -p "$tmp/HEALTHY"
B=/users/entall/rd/experiments/2026-11-19_link_disjoint/crash_deep/HEALTHY
ln -s "$B/exp" "$tmp/HEALTHY/exp"; ln -s "$B/lincheck" "$tmp/HEALTHY/lincheck"
python3 -I scripts/ycsb_csv.py "$tmp" /tmp/csv_3rep
```


## 6. Regenerating the data itself

Only if you want a fresh run rather than a fresh figure. `./run_norepl.sh` does the
no-replication side: HEALTHY only, `--mode deep --depth 2`, `ROUNDS=4`,
`CHUNK_SLOTS=171`, `ELECTION_TIMEOUT_MS=500`, `WORKLOAD=workloada_lin_quick_uniform`,
`topology_norepl.yml`, `INVENTORY=inventory_scale3to6_spread.ini`, output under
`/tmp/lincheck/norepl_deep`. It waits for `/tmp/cluster_in_use` (240 × 15 s) and clears
`/tmp/experiments/scaleout3to6_lin_healthy` first — without that `rm`, `collect_results.yml`
leaves the previous run's logs beside the new ones and `migration_window.py` reads a stale
`TXN_START` as this run's start.

Before launching anything, and after any run you think died:

```bash
pgrep -af "run_all_lin|run_lin_scenario"
```

The no-replication topology needs the `rdmaWriteFlipSync` fix in `redis/src/cluster_rdma.c`
(the node count in the `RAFT.SHARDGROUP WRITE_FLIP` command was hardcoded to 3, so a 1-node
recipient group got a wrong-arity error and migrated zero bytes). If you rebuild redis from a
tree without it, the run fails with `migration=FAIL bulk=FAIL`.

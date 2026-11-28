# 3 → 6 scale-out: every run, and what they show

Testbed: 12 CloudLab c6620 nodes, 10 running the store (redis0–redis9) and 2 pure YCSB
load generators. 25 GbE (`ens1f1np1`, mlx5_3), 20 cores and 62.7 GiB per host. Unless a
section says otherwise: `PROFILE=quick` (300k records, 90 s run), 400 YCSB threads per
client, `workloada_lin_quick_uniform` (50/50 read/update), `ROUNDS=4` (683 slots per
round; four rounds move all 2730 slots a donor gives up), `CHUNK_SLOTS=171`, election
timeout 500 ms, `inventory_scale3to6_spread.ini`.

**119 runs on disk: 107 PASS, 12 FAIL.** Every failure is in an archived or superseded
directory (§6); no run in a canonical set fails. "PASS" means lincheck (porcupine, per
key) found the history linearizable *and* all six postchecks passed.

The migration duration quoted throughout is **COLD-EXCLUDED** — `sg1 FLIPPING` to the last
donor's `DONE` — not the full window, so the cold-start registration is not counted.

---

## 1. Healthy baseline

| schedule | migration | notes |
|---|---|---|
| pairwise | **8.51 s** | round *i*'s post-majority tail overlaps round *i+1*'s head |
| deep, depth 2 | **7.06 s** | next round dispatched at the previous one's BACKPATCH, not its commit |

Deep is 17.0% faster on a fault-free run. Reproducibility is tight: three reps of the
pairwise healthy arm gave 8.56 / 8.53 / 8.51 s and three of the deep arm 7.07 / 7.03 /
7.02 s, a spread of 0.05 s. That is far tighter than YCSB throughput, which varies by
~2 percentage points run to run.

---

## 2. Crash scenarios

Seven injected faults, each run under both schedules, all on the link-disjoint placement
(`topology_spread3.yml`). Every one PASS, 200/200 linearizable keys, 0 violating.

| scenario | what it injects | pairwise | deep | deep vs pairwise |
|---|---|---|---|---|
| HEALTHY | no fault | 8.51 s | 7.06 s | −17.0% |
| **S1** | recipient **leader** crash, pair A — sg4's leader killed mid-transfer (4th of 12 chunks, round 2) | 10.53 s | 9.14 s | −13.2% |
| **S2** | donor **leader** crash, pair A — sg1's leader killed while transferring | 10.03 s | 9.02 s | −10.1% |
| **S5** | **double crash in one pair** — donor leader (sg1) and recipient leader (sg4) together | 11.21 s | 9.81 s | −12.5% |
| **S9** | **double crash across pairs** — donor leader of A and recipient leader of B; each pair must recover alone and pair C must not notice | 10.38 s | 9.20 s | −11.4% |
| **S10** | **no majority** — the round reached the sg4 leader only (its forward to F1 held 3 s), then the leader is killed 0.6 s in. The new leader finds it missing and retransfers | 11.81 s | 9.35 s | −20.8% |
| **S11** | **majority** — sg4's leader killed right after `MGN_RECP_DURABLE` commits, before the donor sees done. New leader and the other follower must index it; the donor must not resend | 11.25 s | 9.07 s | −19.4% |
| **S12** | **majority of the data, entry not yet logged** — round on leader and F1 but not F2; leader paused before logging `RECP_DURABLE` and killed; F1 holds its forward to F2 up to 6 s | 10.98 s | 10.08 s | −8.2% |

**A crash costs about the same under either schedule: +2.37 s mean under pairwise, +2.32 s
under deep.** Recovery cost is a property of the fault, not of the pipelining — so deep's
advantage survives faults, narrowing only from 17.0% healthy to 13.8% averaged over the
seven crashes.

The two scenarios where deep gains most (S10 −20.8%, S11 −19.4%) are the two that turn on
*where the round had got to* when the leader died. The one where it gains least (S12
−8.2%) is the one with a deliberate 6 s hold on F1's forward, which no amount of
pipelining can overlap.

S9 needed retargeting for this placement: it kills sg5's leader by hostname, and sg5 moved
from redis4 to redis6 under `topology_spread3.yml`. Addressed in `scenarios_spread.env` —
without it the second kill would have hit a pidfile that does not exist and S9 would have
quietly stopped being a cross-pair double crash while still reporting PASS.

---

## 3. 3 vs 5 replicas

24 runs, three reps each, all on one build (the one carrying the `rdmaWriteFlipSync` fix),
all PASS at 200/200.

| width | pairwise | deep | deep buys |
|---|---|---|---|
| every group 3 nodes | 8.533 s | 7.040 s | −17.5% |
| sg4 at 5, sg5/sg6 at 3 | 10.667 s | 7.740 s | −27.4% |
| **every group 5 nodes** | **15.163 s** | **9.107 s** | **−39.9%** |

Reps: S3 8.56/8.53/8.51 · S5 10.62/10.75/10.63 · A5 15.18/15.23/15.08 ·
D3 7.07/7.03/7.02 · D5 7.75/7.79/7.68 · E5 9.09/9.06/9.17.

**Widening costs +25.0% under pairwise and +9.9% under deep for one group.** Widening all
three costs +77.7% / +29.4%.

**The per-group cost is additive.** One widened group costs +2.13 s under pairwise, so
three should cost 3 × 2.13 = +6.40 s → 14.93 s. Measured 15.16 s, off by 0.23. Under deep
the prediction is 3 × 0.70 = +2.10 → 9.14 s against 9.11 s measured, off by 0.03.

**And it is confined to the group that was widened.** With only sg4 at five nodes, elapsed
per pair goes 2.74 → 4.89 s for sg4 (+2.15) while sg5 is 2.73 → 2.72 (−0.01) and sg6 is
2.92 → 2.88 (−0.04). Widening one recipient does not disturb the pairs that follow it.

### 3.1 Pipeline depth

16 runs, `--depth` 1–4 on both widths (ROUNDS=4, so 4 is fully unrolled).

| depth | 3-node chain | all-5 chain |
|---|---|---|
| 1 | 8.44 s | 15.20 s |
| 2 | **7.04 s** | 9.29 s |
| 3 | 7.08 s | **9.07 s** |
| 4 | 7.08 s | 9.13 s |

**The optimum is one more than the number of hops to a majority** — a majority of 3 is one
hop and of 5 is two, giving depth 2 and depth 3 respectively. Both reps agree on the
ordering in each case.

Depth 1 is the control: on the wide chain 15.20 s is indistinguishable from pairwise's
15.16 s, because one round in flight means dispatching at BACKPATCH buys nothing.

---

## 4. Phase breakdown

Lane durations, mean over the four rounds of one pair. `Chain replication` is the leader's
hop up to the **majority** replica, `Async chain replication` is majority → tail. Both are
rebuilt from the per-replica receipts rather than the breakdown JSON's own `repl`/`async`
fields, which assume majority = leader + F1 and so are correct only at n=3.

| phase | pw 3 | pw 5 | | deep 3 | deep 5 | |
|---|---|---|---|---|---|---|
| Donor → recipient transfer | 0.50 s | 0.50 s | ×1.00 | 0.51 s | 0.50 s | ×1.00 |
| Index update on leader | 0.51 s | 0.51 s | ×1.00 | 0.51 s | 0.51 s | ×1.00 |
| **Chain replication** | 0.51 s | **1.05 s** | **×2.07** | 0.51 s | **1.13 s** | **×2.21** |
| Async chain replication | 0.55 s | 1.11 s | ×2.01 | 0.67 s | 1.11 s | ×1.67 |
| round cadence (done→done) | 0.72 s | **0.86 s** | +0.14 s | 0.54 s | **0.56 s** | **+0.02 s** |

**Only one phase changes.** The RDMA copy and the leader's index update are 0.50–0.51 s at
either width — neither touches the chain. Chain replication doubles because a majority of
five needs two hops where three needs one, and the relay is store-and-forward: a follower
must hold the whole batch before passing it on, so the second hop costs a full transfer.
The leader's own hop to F1 overlaps the donor's send and is nearly free.

**The cadence row explains the headline.** The extra hop costs 0.14 s per round of
round-to-round cadence under pairwise but only 0.02 s under deep. Over the twelve rounds
that is ~1.7 s against ~0.2 s, which is most of the gap between the +2.13 s and +0.70 s
end-to-end penalties; the remainder is the last round's tail, which nothing can overlap.

### 4.1 Where the time actually goes

Per round, at the chunk level (`CHUNK_SLOTS=171`, so 16 chunks per pair, 4 per round):

- The copy moves 683 slots × 2 MiB in 0.507 s = **21.6 Gb/s, 86% of the 25 GbE line rate**.
  That 0.51 s is a wire floor, not a software delay.
- Chunks arrive every 0.126 s, so each 0.51 s transfer bar is 4 × 0.127.
- The index update starts at +0.127 s — one chunk in, not one round in — and ends 0.124 s
  after the copy. It trails the copy by exactly one chunk, which is optimal.
- Under deep the donor link is **95–97% busy**; under pairwise 78% (3-node) and 48%
  (5-node). Deep already starts the next transfer on the RDMA completion, leaving 20–50 ms
  of slack per round.

**The one part that is not pipelined is the follower relay.** The leader forwards
cut-through; every follower waits for the whole round:

```
A5_r1 round 1   copy 0.000 → 0.507
  hop 1  redis3 → redis4   start 0.127   dur 0.504   one chunk in      → CUT-THROUGH
  hop 2  redis4 → redis5   start 0.631   dur 0.543   when hop 1 ENDED  → store-and-forward
  hop 3  redis5 → redis6   start 1.174   dur 0.544   store-and-forward
  hop 4  redis6 → redis7   start 1.718   dur 0.536   store-and-forward
```

These are one-sided RDMA writes, so the receiving HCA raises no completion and the TCP
`CHAIN-FORWARDED` RPC — sent only after all 683 slots land — is the successor's sole
signal. If followers relayed per chunk, an n-hop chain would cost
0.507 + (n−1) × 0.126 s instead of n × 0.507: at five nodes, 1.01 → 0.63 s to majority and
1.10 → 0.68 s on the async tail. A prototype is committed behind
`rdma-chain-cut-through-slots` (default 0 = off) and **not yet validated**.

### 4.2 Transfer contention

Reconstructing every hop's real interval from the receipts, rather than trusting the
schedule model (`check_disjoint.py` only models the pairwise schedule):

| | overlapping transfers on one host | of which cross-pair |
|---|---|---|
| every pairwise run, 3-node and 5-node | **0** | 0 |
| deep, depth 2–4 | 4–16 | **0** |

No machine ever carries a donor send and another pair's chain relay at once — the
placement holds. Every deep overlap is the same pair's next round entering a hop the
previous round has not drained, which is what `--depth > 1` is and which no placement can
remove. It is not free: on the narrow chain the async hop slips 0.56 → 0.64 → 0.72 → 0.75 s
across four rounds at depth 2, against a flat 0.55 at depth 1.

---

## 5. Steady-state replication overhead

A separate question: a 3-replica cluster serves ~10% less than one node per group, and
about the same ~10% at 50/50 and 95/5 — although 50/50 issues 8× more writes per second.

Before-migration throughput, kops/s summed over both YCSB clients:

| | 50/50 quorum reads | 50/50 local reads | 95/5 quorum reads | 95/5 local reads |
|---|---|---|---|---|
| no replication | 178.7 | 181.3 | 212.2 | **234.4** |
| 3 replicas | 159.4 | 170.8 | 192.7 | **235.4** |
| overhead | −10.8% | −5.8% | −9.2% | **+0.4%** |

**It is not the followers competing for CPU or NIC.** Every donor leader is one saturated
thread at 100% of a core in all eleven runs while the 20-core hosts stay 87–94% idle and
the 25 GbE port carries 8–22 MB/s of 3125. Moving the followers off the client-facing
hosts entirely changes throughput by −0.2% and −0.3%.

**It is two per-operation costs that happen to sum to the same number.** Every run used
`--raft.quorum-reads yes`, under which a *read* also takes the Raft round trip. Decomposed:
19.3 kops/s lost at 50/50 (54% write path, 46% read path) and 19.5 at 95/5 (−5% / 105%).
Near-identical totals, completely different composition — which is why the percentages
looked flat. With local reads, three-way replication is free at 95/5.

---

## 6. Failed and superseded runs

All 12 failures, for the record. None is in a canonical set; every one lives in a
directory named for why it was abandoned.

| run | verdict | linearizable / violating |
|---|---|---|
| `2026-11-19_link_disjoint/crash_deep_prefix_1744/S9` | FAIL | 191 / 9 |
| `…/crash_deep_prefix_1744/S12` | FAIL | 196 / 4 |
| `…/crash_deep_prefix_1744/HEALTHY` | FAIL | 198 / 2 |
| `…/crash_deep_prefix_1744/S10`, `S11` | FAIL | 199 / 1 |
| `…/crash_deep_prefix_1744/S1` | FAIL | 200 / 0 (postcheck) |
| `…/archive_prefix_clobber/D3_r1`, `D5_r1` | FAIL | 198 / 2 |
| `…/badfix_2026-11-19_reverted/D5_r1_60viol` | FAIL | 140 / 60 |
| `…/prefix_2026-11-19_clientfix/D5_r1` | FAIL | 199 / 1 |
| `…/aborted_2026-11-19T1735/S3_r1_indexed_fail` | FAIL | 200 / 0 (postcheck) |
| `2026-11-24_no_replication/norepl_deep_attempt1_failed/HEALTHY` | FAIL | 200 / 0 (migration) |

The `_prefix_1744` and `badfix…reverted` sets are the ones that motivated the four
migration-correctness fixes; the `norepl_…_attempt1_failed` run is the one that found the
`rdmaWriteFlipSync` bug, where `RAFT.SHARDGROUP WRITE_FLIP` hardcoded a node count of 3 so
a 1-node recipient group got a wrong-arity error and migrated zero bytes.

**Deep's record before and after those fixes is the single most important caveat here.**
On 2026-11-18 deep passed lincheck in 3 runs of 13. In this campaign it passed 6 of 6 on
the 3-vs-5 arms and 16 of 16 across the depth sweep. That is a real improvement but it is
22 runs, not a proof, and deep remains reported with its verdicts attached rather than
folded into the baseline.

---

## 7. Caveats

- **Run-to-run spread.** Migration duration reproduces to 0.05–0.15 s. YCSB throughput does
  not: two runs of an identical 50/50 configuration gave 158.4 and 159.4 kops/s on one arm
  and 174.2 / 178.7 on another. Differences under ~2 percentage points of throughput are
  not differences.
- **Quorum reads.** Every throughput number here used `--raft.quorum-reads yes` except the
  arms explicitly marked local reads. It is the reason the replication penalty is
  per-operation rather than per-write.
- **25 GbE.** Any figure labelled 100G is a `BLOCK_MIB=12.1862` relabelling of the measured
  25 GbE volume, not a measurement.
- **Deep is not link-disjoint by proof.** `check_disjoint.py` models the pairwise schedule
  only. §4.2 measures the deep case instead and finds the overlaps are intra-pair.
- **The breakdown is one run per arm.** It reads a single run's node logs and cannot pool
  reps, so each arm is represented by the rep nearest that arm's mean.

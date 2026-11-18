# Why a 5-replica sg4 failed linearizability, and the three fixes

**Question.** A no-fault 3 -> 6 scale-out with sg4 widened to five replicas failed
lincheck (29-34 of 200 keys VIOLATING, lost=false) while the identical 3-replica
run passed. Why?

**Answer.** The recipient advertises its whole target slot range from cluster
creation but receives it one batch at a time. Three separate defects lived in
that gap. **Replica count never caused any of them** -- five replicas make the
replication chain 4 hops instead of 2, which stretches the migration from ~9.0 s
to ~11.0 s and the per-batch handover from 0.68 s to 1.23 s. That wider window is
what turned latent flaws into reproducible failures. The same flaws exist at 3
replicas; the window is just too short to hit them often.

The server was never internally inconsistent: replicas byte-identical, no lost
writes, every postcheck PASS, in every run including the failing ones.

## Results (HEALTHY)

| | before fixes | after fixes |
|---|---|---|
| 3 replicas | PASS (0 viol) | **PASS 3/3** |
| 5 replicas | **FAIL** 29,30,31,31,34 | **PASS 6/6** |

Throughput ~227k/222k ops at 3 replicas vs ~208k at 5 (~7% lower, structural --
the longer chain, present before the fixes and unchanged by them). The fixes cost
nothing measurable: 5-replica throughput 208,482 before vs 207,357 after, and
migration 11.12 s before vs 10.96 s after.

## The three fixes (all in `redis/src/cluster_rdma.c`)

1. **Tombstone window.** `rdmaTombstoneAdd` records a delete for any slot while a
   migration is in flight on this node, not only slots whose own batch opened a
   session. Previously 201 of 277 deletes landed in the gap and left no tombstone,
   so the recipient's later nil was not authoritative and the client resolved the
   key from the donor's frozen copy -- a deleted key resurrected as a stale read.
   30 -> 5-9 violations.
2. **RMW admission.** `rdmaKeyNeedsDonor` no longer declines just because the
   slot's batch has not opened; a DEL on an unreceived slot replies TRYAGAIN
   instead of answering 0 while the donor still holds the value. 5-9 -> 0-1.
3. **Handover gate.** `rdmaSlotNotHandedOver` -- the recipient refuses EVERY write,
   plain SET included, for a slot the donor has not released. Without it both
   servers accepted writes for the same key for seconds, giving two live copies;
   a client bouncing between them saw two consecutive DELs both reply 1 with no
   write in between. 0-1 -> 0.

4. **Donor classification by endpoint, not hostname** (`RedisClient.java`, test
   harness -- NOT a server bug). `DONOR_HOSTS` held bare hostnames, but
   topology_5replica.yml puts sg4's extra members on redis0/redis1, which are
   also donor hosts. So a recipient endpoint (10.10.1.2:8003) tested as a donor,
   which in readCore skips resolveRecipientMiss and returns the recipient's nil
   as the answer -- a read reporting a key absent that exists. Only reachable
   once a failover moves sg4's leadership onto a donor host, which is why
   HEALTHY was unaffected and only S1 (recipient leader crash) failed, with 7
   violations. At 3 replicas sg4 and the donors are on disjoint hosts, so it
   never fires. This one predates all the server fixes.

Fix 3 needs two supports: a **sticky** `g_mig_recipient` flag (set at the first
`MGN_RECP_TXN_START`, never cleared) because `g_tomb_slots_in_session` drops to 0
between batches -- an earlier attempt keyed on it, went dark in those gaps, let a
write through and made things WORSE (8 violations); and `rdmaSlotLocallyOwned`
(new module hook, `redisraft/src/raft.c`) to bound the gate to slots we advertise
so a misrouted key still gets -MOVED rather than a TRYAGAIN loop.

## What was ruled out (all reverted)

- **Commit point / durability gate** -- `chainFollowersForMajority()` counts
  configured followers: 4 -> need 2 -> leader+2 = 3 of 5. Correct.
- **Leader churn** -- sg4 stayed at term 1 in every run.
- **Slot-map ambiguity** -- both topologies set sg4 `slot_config: "0:2729"`.
- **Per-thread client slot ownership** -- sharing `slotOwner[]` across the 400
  worker threads cut 31,31 -> 25,23 but closed nothing; 100% of the remainder
  still came from the donor, via the deliberate `resolveRecipientMiss` fallback.

## Validation (overnight 2026-11-12, final build, all four fixes)

| arm | result |
|---|---|
| 3-replica crash suite (HEALTHY S1 S2 S5 S9 S10 S11 S12) | **8/8 PASS** |
| 5-replica crash suite (same) | **8/8 PASS** |
| 3-replica HEALTHY x4 | **4/4 PASS** |
| 5-replica HEALTHY x4 | **4/4 PASS** |

**24 runs, 0 violations**, both topologies. Full table in `RESULTS.md`.

Before the fixes the 5-replica HEALTHY case failed every run with 29-34 of 200
keys violating; 3 replicas passed. Both are now clean, and the only remaining
difference is structural: ~7% throughput (~208k vs ~221k ops) and ~2 s migration
time (11.0 s vs 9.0 s), from the 4-hop replication chain. Both predate the fixes
and are unchanged by them.

Debug counters were then removed from `cluster_rdma.c` and both crash suites
re-run on the stripped build -- 8/8 and 8/8 again, identical to the tables above,
confirming the counters changed no decision. **40 runs total, 0 violations.**

## Still outstanding

- **Nothing is committed.** `fixes/` holds `all_fixes.patch` plus copies of all
  nine touched files, in case the working tree is disturbed.
- The `src` / `path` / `tryagain` client instrumentation is deliberately kept --
  it is what made this diagnosis possible and costs nothing.

## Instrumentation worth keeping

`history.jsonl` gains `src` (node that served the value, on reads AND writes) and
`path` (which read-path branch answered). `analyze_src.py` attributes stale reads
by node and branch; `route.py` prints the full routing around each one. The
client's `[AQRAFT-INSTR]` line gains `tryagain=` -- TRYAGAIN is retried silently
and logged nowhere, so without it "no TRYAGAIN in the logs" proves nothing.

Unrelated fix shipped alongside: `CLUSTER SLOTSTATE` now works under redisraft
(`redisraft/src/cluster.c`) -- the module intercepted CLUSTER and whitelisted only
SLOTS/NODES/SHARDS. It does NOT fix these stale reads.

## Method note

Four proposed mechanisms were wrong before the right one, each inferred from
reading code and killed by measurement. What worked was instrumenting first:
`src` on reads named the donor, `path` named the branch, `src` on writes showed
both servers taking writes, and the PROBE counters showed why the gate declined.
Violation counts on unmodified configurations ranged 29-34, so differences
smaller than that are noise, not progress.

## Data

| dir | what |
|---|---|
| `data_before_fix/` | baseline both arms: REP3 PASS, REP5 31/31 |
| `data_after_sharedmap/` | shared client slot map: 25/23 (reverted) |
| `data_pathprobe/` | branch attribution: 67/67 `donorfb:rflags=0` |
| `data_gate_attempt/` | first widened gate: 18/22 (reverted) |
| `data_routing/` | read+write routing: 173/173 DELs to the recipient |
| `data_gateprobe/` | decline counters: `slot_none=201`, `present=88` |
| `data_tombfix/` | fix 1 only: 5, 9 |
| `data_bothfix/` | fixes 1+2: 1, 0 |
| `data_handover_attempt1/` | broken fix 3 (keyed on the transient counter): 8 |
| `data_final_5rep_healthy/` | fixes 1+2+3, 5-replica: 0, 0, 0 |
| `data/` | final 3-vs-5: REP3 PASS/PASS, REP5 PASS/PASS |
| `data_crash_3rep/`, `data_crash/` | crash suites (see NOT verified) |

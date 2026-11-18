# Q1-Q4 on the single-recipient topology — RESULTS INVALID, superseded

Run 2026-11-11 (`/tmp/lincheck/q5rep_20261111_133910`). All four scenarios reported PASS,
**but they did not test what they were written to test. Do not cite these numbers.**

## What went wrong

`run.sh` set `INVENTORY=inventory_5replica.ini` but never passed a shardgroup definition, so
`redisraft_shardgroups` fell back to the 3-node default in `group_vars/all.yml`
(`sg4 = redis3, redis4, redis5`). Group membership comes from `redisraft_shardgroups`, NOT
from the inventory's `redis_migrate_replicas` list — the inventory only says which hosts the
playbook may touch.

The evidence is in the postcheck: with redis3 killed, a 5-member sg4 must leave 4 live
replicas, but every run reports two.

    POSTCHECK replicas PASS  2 live replicas identical (redis4 ..., redis5 ...)

So sg4 had 3 members and a majority was 2. **Q2 ran as "2 of 3", which IS a majority** — the
exact opposite of the state it exists to test. Q1/Q3/Q4 degenerate to rough duplicates of
S10/S12/S11.

The 5-node definition does exist, in `ansible/sg4_5replica.yml` (sg4 = redis3, redis4,
redis5, ycsb1, ycsb0). Nothing in the repo passes it; it is meant for a manual
`-e @sg4_5replica.yml`. Anything claiming to be a 5-replica run — including S6 and S7 in
`crash/scenarios.env` — must pass it explicitly, or it silently runs with three.

## Use this instead

`experiments/2026-11-11_commit_point_5replica_3to6/` — Q1-Q4 with a genuine 5-member sg4
inside the real 3 -> 6 scale-out (`topology_5replica.yml`, sg4 on port 8003 across
redis3/4/5/0/1, sg5+sg6 still 3-wide, ycsb0/ycsb1 left as pure load generators). Those
numbers are comparable to S1-S13; these are not.

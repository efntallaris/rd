# Prompt: re-run the experiments and produce the artifacts

Paste into a fresh Claude Code session in this repo. Steps 1-2 are ~75 min of
cluster time; steps 3-5 need no cluster and run in minutes against existing
`data/`, which is the cheap path if you only want the artifacts rebuilt.

```text
Re-run the scale-out experiments on this cluster and produce the artifacts.
Read /users/entall/rd/REPRODUCE.md first — it has the commands, the testbed
facts and the traps. Everything runs on redis0 as my user; the harness calls
sudo itself and the repo is root-owned, so edit with sudo.

GUARDRAILS (read before starting anything):
- ONE campaign at a time. run_all_lin.sh's lock only refuses when
  /tmp/cluster_in_use lacks the word "lincheck", so a second lincheck campaign
  silently overwrites the first one's lock and both corrupt each other. Always
  `pgrep -af "run_all_lin|run_lin_scenario"` before launching, and after any
  run you think died.
- Long runs die if backgrounded naively here. Launch with setsid, then poll;
  don't assume a job is dead because one pgrep missed it.
- Use --mode pairwise. --mode deep exists, is ~15% faster, and fails
  linearizability (3 passes in 13 runs). Do not use it for results.
- This testbed is 25 GbE. Any "100G" number is BLOCK_MIB=12.1862 relabelling,
  not a measurement. Don't present it as measured without saying so.

TASKS, in order:

1. 3 replicas vs 5 replicas (~25 min)
   cd experiments/2026-11-18_deep_pipeline && NREP=2 ARMS="P3 P5" ./run.sh
   Report per arm: lincheck verdict and migration window. Expect ~9.0 s vs
   ~11.0 s and 4/4 PASS. If any arm fails lincheck, STOP and show me the
   violating keys before continuing.

2. Crash suite (~50 min)
   Follow REPRODUCE.md §3 with SCALEOUT_MODE=pairwise. Report summary.txt.

3. Figures
   - paper_3vs5.py over the four runs from step 1, pooling reps so the bars
     carry min-max error bars
   - the phase breakdown (recovery_breakdown.py then paper_3vs5_breakdown.py);
     it needs the `recv` and `durable` fields added to the json — the snippet
     is in experiments/2026-11-18_deep_pipeline/
   Check every figure by rendering and LOOKING at it before showing me:
   collisions, clipped labels, bars drawn over each other.

4. "100 Gbit" page
   experiments/2026-11-07_crash_suite_commit_point: ./figures.sh then
   page/build_page.sh. These work offline from data/ — only re-run ./run.sh if
   I ask.

5. Artifact
   Publish one page with the results: migration window, throughput and latency
   over time, the phase breakdown, and the 3-vs-5 comparison. Grayscale,
   print-sized (3.33 in = one column of a two-column paper), figures as inline
   SVG so it opens offline. State the lincheck verdicts on the page.

Tell me what the numbers say, including anything that contradicts what
REPRODUCE.md claims — several conclusions in there were overturned by
measurement and may be again.
```

## Why the last paragraph is there

Four conclusions reached during the 2026-11-11..18 work were refuted by the next
measurement: the pre-migration 6% gap (did not reproduce), the client bottleneck
(doubling threads left throughput flat), the preconnect confound (the broken-list
arm matched the baseline), and twice on the mechanism behind deep mode's
linearizability failures. Treat `REPRODUCE.md` as the current best account, not
as settled.

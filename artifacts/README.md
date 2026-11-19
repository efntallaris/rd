# Artifacts

Hand-authored HTML pages (inline SVG, grayscale, print-sized) built from the experiment data.
These are the **sources**; each one is also published on claude.ai at the URL below. The published
copy is what you share; this copy is what you edit.

The figures in these pages were drawn by hand in SVG, not exported from matplotlib. The matplotlib
equivalents of the same figures are `experiments/tools/scaleout/paper_3vs5.py` (throughput/latency
over time, migration window) and `paper_3vs5_breakdown.py` (per-phase breakdown) — see
[REPRODUCE.md](../REPRODUCE.md) §2.

| page | file | published |
|---|---|---|
| Migration Cost at Five Replicas | `migration_cost_at_five_replicas.html` | https://claude.ai/artifact/FbRva7nDWtjLysRHKX4RJ9 |
| Scale-out Figures (figures only) | `scaleout_figures.html` | https://claude.ai/artifact/NNN5QjxRqg7egmvhuUAhip |
| Three Replicas vs Five | `three_replicas_vs_five.html` | https://claude.ai/artifact/PvivZP4Vhq2ECetMyUCnrZ |

Related pages published from earlier runs, sources not kept here:

| page | published |
|---|---|
| AqRaft at 100G (the `BLOCK_MIB=12.1862` relabelling) | https://claude.ai/artifact/ATVGD5Jjr6BCAL5kQVR8FP |
| Crash Recovery at 100G | https://claude.ai/artifact/1WBGKbJtnR7Stpe7sEXvMf |
| Scale-out Topology | https://claude.ai/artifact/6zkShT385LhR9Zcug2Z9mv |
| Commit Before Index | https://claude.ai/artifact/NQx4qtBiSjPD5KyqMRwNcm |

The standalone 100G page is a separate thing, built by
`experiments/2026-11-07_crash_suite_commit_point/page/build_page.sh`. Its last step base64-inlines
the committed figures under `page/all100/figs/`, so it rebuilds with python3 alone — no cluster and
no raw logs needed.

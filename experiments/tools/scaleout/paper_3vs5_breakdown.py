#!/usr/bin/env python3
"""Phase breakdown of one donor->recipient handover, three replicas against five.

usage: paper_3vs5_breakdown.py <3rep.json> <5rep.json> <out.png|pdf> [pair] [width_in]
  the json files are written by recovery_breakdown.py next to its figure
  pair       A|B|C (default A -- the pair whose recipient is widened)

Same lanes in both blocks, one shared time axis, so the rounds line up and the extra
hop is visible as displacement rather than as a number. Set CMU_DIR for Computer Modern.

What the figure argues: the phases are identical in both topologies. What changes is
where the round COMMITS. A batch is durable once a majority of the recipient group holds
it, so three replicas stop at F1 and five stop at F2 -- and the F1->F2 relay, which is
off the critical path at three, is on it at five. Chain replication is store and forward:
a follower must hold the whole batch before relaying, so that second hop costs a full
transfer, while the leader's hop to F1 overlaps the donor's send and is nearly free."""
import sys, os, json, glob
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from matplotlib.lines import Line2D

j3, j5, out = sys.argv[1], sys.argv[2], sys.argv[3]
PAIR  = sys.argv[4] if len(sys.argv) > 4 else "A"
# the two blocks are not always 3-vs-5 replicas (e.g. pairwise vs deep pipelining)
TITLE_A = os.environ.get("TITLE_A", "3 replicas")
TITLE_B = os.environ.get("TITLE_B", "5 replicas")
# when the two runs differ by an order of magnitude, a shared axis squashes the
# faster one into a sliver: give each block its own x scale instead.
PER_BLOCK_X = bool(os.environ.get("PER_BLOCK_X"))
WIDTH = float(sys.argv[5]) if len(sys.argv) > 5 else 13.0

plt.rcParams.update({"font.family": ["Times New Roman", "Times", "STIXGeneral"],
                     "mathtext.fontset": "stix", "axes.linewidth": .8,
                     "savefig.bbox": "tight", "savefig.pad_inches": .02})
_BOLD_FNAME = None
if os.environ.get("CMU_DIR"):
    import matplotlib.font_manager as fm
    for f in glob.glob(os.environ["CMU_DIR"] + "/*.ttf"): fm.fontManager.addfont(f)
    plt.rcParams.update({"font.family": ["CMU Serif"], "mathtext.fontset": "cm"})
    # CMU ships each weight as its own file and findfont will not pick the 700 face by
    # weight= (it returns the 500 roman for "bold", 700 and 800 alike), so name the file.
    _b = glob.glob(os.environ["CMU_DIR"] + "/*700*.ttf")
    if _b:
        _BOLD_FNAME = _b[0]

FS, FS_SM = 15, 12
# fontproperties overrides fontsize, so the size has to go inside it
TITLE_FP = (dict(fontproperties=__import__("matplotlib.font_manager", fromlist=["x"])
                 .FontProperties(fname=_BOLD_FNAME, size=FS + 1))
            if _BOLD_FNAME else dict(fontsize=FS + 1, fontweight="bold"))
SHOW_YCSB = False      # the window is entirely pre-handover, so the curve is flat; set True to restore
SHOW_REPLICAS = False  # per-replica receipt rows (F1..F4); set True to restore
SHADE = ["#1d1f21", "#55585b", "#8b8f93", "#b9bdc0"]     # round 1..4, dark to light
COMMIT = "#111111"

def load(p):
    d = json.load(open(p))
    rs = [r for r in d["rounds"] if r["pair"] == PAIR]
    rs.sort(key=lambda r: r["copy"][0])
    return d, rs

d3, r3 = load(j3)
d5, r5 = load(j5)

def hosts_of(d, rs):
    """Followers in chain order, by when the batch actually REACHES them.

    Deliberately keyed on receipt (CHAIN-FORWARDED), not on the index update the
    breakdown json records: a follower relays the batch before applying its own
    index, so its index timestamp lands a whole hop late and makes the commit look
    as though it waited for one fewer replica than it did."""
    recv = d.get("recv", {})
    return [(h, "F%d" % (i + 1)) for i, h in
            enumerate(sorted(recv, key=lambda h: recv[h][0]))]

H3, H5 = hosts_of(d3, r3), hosts_of(d5, r5)
LANES = ["Donor to recipient\ntransfer", "Index update\non leader", "Chain replication", "Async chain replication"]

def block_rows(hosts):            # lane rows + one sub-row per replica
    return len(LANES) + (len(hosts) if SHOW_REPLICAS else 0)

n3, n5 = block_rows(H3), block_rows(H5)
ROW_H = .40 if SHOW_REPLICAS else .88   # two-line lane labels need the vertical room
HS = .50                                   # breathing room between the two topologies
if SHOW_YCSB:
    fig = plt.figure(figsize=(WIDTH, ROW_H * (n3 + n5) + 4.4))
    gs = fig.add_gridspec(3, 1, height_ratios=[n3, n5, 0.52 * (n3 + n5) / 2.6], hspace=HS)
    axes = [fig.add_subplot(gs[0]), None, None]
    axes[1] = fig.add_subplot(gs[1], sharex=None if PER_BLOCK_X else axes[0])
    axes[2] = fig.add_subplot(gs[2], sharex=None if PER_BLOCK_X else axes[0])
else:
    fig = plt.figure(figsize=(WIDTH, ROW_H * (n3 + n5) + 2.4))
    gs = fig.add_gridspec(2, 1, height_ratios=[n3, n5], hspace=HS, top=.855)
    axes = [fig.add_subplot(gs[0]), None, None]
    axes[1] = fig.add_subplot(gs[1], sharex=None if PER_BLOCK_X else axes[0])

XMAX = max(max((h["t"] for r in r5 for h in (r.get("idx_done") or [])), default=5),
           max(r["done"] for r in r5)) + .35

d_of = {}
def recv_at(d, hosts, k):
    return [d["recv"][h][k] for h, _ in hosts if k < len(d["recv"].get(h, []))]

def draw(ax, rs, hosts, title, note, d, bottom=False):
    d_of[id(rs)] = d
    rows = LANES + (["    %s  %s" % (ro, h) for h, ro in hosts] if SHOW_REPLICAS else [])
    nr = len(rows)
    ypos = {name: nr - 1 - i for i, name in enumerate(rows)}
    lbl_of = {h: "    %s  %s" % (ro, h) for h, ro in hosts}
    chain_spans, lane_spans = [], {}
    for k, r in enumerate(rs):
        c = SHADE[k % len(SHADE)]
        # The breakdown json's repl/async assume majority = leader + F1, which only holds at
        # n=3. Rebuild both from the per-replica receipts: a 2f+1 group commits once f
        # followers hold the batch, so the majority hop runs to F_f and everything after it
        # -- F_f -> ... -> tail -- is the part that is genuinely asynchronous.
        rec = sorted((v[k], h) for h, v in d.get("recv", {}).items() if k < len(v))
        f_need = len(rec) // 2                        # followers in a majority of 2f+1
        maj_end = rec[f_need - 1][0] if f_need and len(rec) >= f_need else None
        tail_end = rec[-1][0] if rec else None
        chain = [r["repl"][0], maj_end] if (r["repl"] and maj_end is not None) else None
        asyn = [maj_end, tail_end] if (maj_end is not None and tail_end is not None
                                       and tail_end > maj_end + .02) else None
        chain_spans.append(chain)
        for lane, span in (("Donor to recipient\ntransfer", r["copy"]), ("Index update\non leader", r["idx"]),
                           ("Chain replication", chain), ("Async chain replication", asyn)):
            if span: lane_spans.setdefault(lane, []).append((k, span))
        if SHOW_REPLICAS:
            need = (len(hosts) + 1) // 2                      # followers needed for a majority of 2f+1
            for host, _ in hosts:                             # when each replica RECEIVED the batch
                ts = d_of[id(rs)].get("recv", {}).get(host, [])
                if k >= len(ts): continue
                y = ypos[lbl_of[host]]
                waited = sorted(recv_at(d_of[id(rs)], hosts, k))[:need]
                on_path = ts[k] <= (waited[-1] + 1e-9) if waited else False
                ax.plot([ts[k]], [y], marker="|", ms=15, mew=3.0 if on_path else 1.6,
                        color=c, alpha=1.0 if on_path else .45, zorder=3)
        # The group commits when MGN_RECP_DURABLE applies on the RECIPIENT. r["done"] is
        # the donor's DONE, i.e. when the donor's poll noticed -- up to 0.4 s later under
        # a deep pipeline, which drew the commit line well right of the bars it follows.
        # Two distinct instants, 0.02 s apart under pairwise but up to 0.40 s under a deep
        # pipeline, so draw both rather than pick one:
        #   durable  - MGN_RECP_DURABLE applies on the RECIPIENT. Local Raft apply, no RPC.
        #              A recipient leader promoted after this has nothing to resume.
        #   handover - the donor's poll notices, MGN_TXN_DONE commits on the DONOR and
        #              NARROW hands the slots over. This is what gates the next round.
        _dur = d.get("durable") or []
        commit = _dur[k] if k < len(_dur) else r["done"]
        ax.axvline(commit, color=COMMIT, lw=1.4, ls=(0, (5, 3)), ymin=.02, ymax=.98, zorder=5)
        ax.plot([commit], [nr - .12], marker="v", ms=7, color=COMMIT, zorder=6, clip_on=False)
        if r["done"] > commit + .015:
            ax.axvline(r["done"], color=COMMIT, lw=1.0, ls=(0, (1.5, 2.5)), alpha=.55,
                       ymin=.02, ymax=.98, zorder=4)
    for lane, items in lane_spans.items():
        items.sort(key=lambda kv: kv[1][0])
        tracks = []                       # greedy interval colouring: end time of each track
        placed = []
        for k, (a, b) in items:
            t = next((i for i, e in enumerate(tracks) if a >= e - 1e-9), len(tracks))
            if t == len(tracks): tracks.append(b)
            else: tracks[t] = b
            placed.append((k, a, b, t))
        n = max(1, len(tracks))
        full, y0 = .68, ypos[lane]
        h = full / n
        for k, a, b, t in placed:
            # one track: unchanged. Several: stacked top-down, so the earliest group is on top
            yy = y0 if n == 1 else y0 + full / 2 - h / 2 - t * h
            ax.barh(yy, b - a, left=a, height=h * (.92 if n > 1 else 1.0),
                    color=SHADE[k % len(SHADE)], zorder=3)
            if b - a > .18 and h > .3:
                ax.text((a + b) / 2, yy, "%.2f s" % (b - a), ha="center", va="center",
                        color="white", fontsize=FS_SM, zorder=4)
            elif b - a > .18:
                ax.text(b + .04, yy, "%.2f" % (b - a), ha="left", va="center",
                        color=SHADE[k % len(SHADE)], fontsize=FS_SM - 2, zorder=4)

    y = ypos["Chain replication"]
    for i in range(len(chain_spans) - 1):
        a, b = chain_spans[i] or (None, None)
        a2, _ = chain_spans[i + 1] or (None, None)
        if a2 is None or b is None or a2 >= b:
            continue
        ax.add_patch(plt.Rectangle((a2, y - .40), b - a2, .80, facecolor="none",
                                   edgecolor=COMMIT, hatch="//", lw=1.3, zorder=6))
        # no label: the per-track staircase already shows which group overlaps which,
        # and a label here lands in the lane above.
    ax.set_yticks(range(nr)); ax.set_yticklabels(rows[::-1], fontsize=FS)
    ax.set_ylim(-.6, nr - .05)
    if PER_BLOCK_X:
        own = max([b for _, _, b, _ in
                   [(0, 0, max(x[1] for x in (r["copy"], r["idx"]) if x), 0) for r in rs]] +
                  [r["done"] for r in rs] +
                  [t for v in d.get("recv", {}).values() for t in v]) * 1.04
        ax.set_xlim(-.15, own)
    else:
        ax.set_xlim(-.15, XMAX)
    ax.set_title(title, loc="center", pad=7, **TITLE_FP)
    for sp in ("top", "right", "left"): ax.spines[sp].set_visible(False)
    ax.tick_params(axis="x", labelbottom=bottom or PER_BLOCK_X, labelsize=FS_SM)
    if bottom or PER_BLOCK_X: ax.set_xlabel("Time of migration (s)", fontsize=FS)
    ax.grid(True, axis="x", color="#c9cdd0", ls=":", lw=.7, zorder=0); ax.set_axisbelow(True)

tot3 = max((d3.get("durable") or [r["done"] for r in r3]))
tot5 = max((d5.get("durable") or [r["done"] for r in r5]))
draw(axes[0], r3, H3, TITLE_A,
     "commit does not wait for this relay", d3)
draw(axes[1], r5, H5, TITLE_B,
     "the commit DOES wait for this relay — this is the whole difference", d5, bottom=not SHOW_YCSB)

if SHOW_YCSB:
    ax = axes[2]                                              # YCSB, both topologies
    for d, lab, st in ((d3, "3 replicas", dict(color="#1d1f21", ls="-")),
                       (d5, "5 replicas", dict(color="#6c7175", ls=(0, (3.5, 2))))):
        pts = [(t, v) for t, v in d.get("ycsb_kops", []) if -.3 <= t <= XMAX]
        if pts: ax.plot([p[0] for p in pts], [p[1] for p in pts], lw=1.6, label=lab, **st)
    ax.axvspan(0, tot3, color="#1d1f21", alpha=.07, lw=0)
    ax.axvspan(tot3, tot5, color="#6c7175", alpha=.13, lw=0)
    ax.set_ylabel("YCSB\nKops/s", fontsize=FS)
    ax.text(.012, .12, "serving is flat through the handover in both", transform=ax.transAxes, fontsize=FS_SM, color="#55585b"); ax.set_xlabel("Time of migration (s)", fontsize=FS)
    ax.tick_params(labelsize=FS_SM); ax.set_ylim(0, None)
    ax.legend(fontsize=FS_SM, frameon=False, loc="lower right", ncol=2)
    for sp in ("top", "right", "left"): ax.spines[sp].set_visible(False)
    ax.grid(True, axis="x", color="#c9cdd0", ls=":", lw=.7); ax.set_axisbelow(True)

HANDLES = ([Patch(fc=SHADE[i], label="group %d" % (i + 1)) for i in range(4)] +
           [Patch(fc="none", ec=COMMIT, hatch="xxx", label="TWO commit sessions open at once"),
            Line2D([], [], color=COMMIT, lw=1.4, ls=(0, (5, 3)), label="group durable (recipient)"),
            Line2D([], [], color=COMMIT, lw=1.0, ls=(0, (1.5, 2.5)), alpha=.55,
                   label="handover complete (donor NARROW)")] +
           ([Line2D([], [], color=SHADE[1], marker="|", ms=15, mew=3.0, ls="none",
                    label="replica has the batch (commit waits for it)"),
             Line2D([], [], color=SHADE[1], marker="|", ms=15, mew=1.6, alpha=.45, ls="none",
                    label="replica has the batch (not waited for)")] if SHOW_REPLICAS else []))
fig.legend(handles=HANDLES, loc="upper center", ncol=4, frameon=False, fontsize=FS_SM,
           bbox_to_anchor=(.5, 1.0))
fig.savefig(out, dpi=300)
print("wrote", out, " 3rep %.2fs  5rep %.2fs  (+%.2f s)" % (tot3, tot5, tot5 - tot3))

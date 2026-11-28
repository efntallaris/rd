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
SHOW_OVERLAP = os.environ.get("SHOW_OVERLAP", "") not in ("", "0", "no")
from matplotlib.patches import Patch
from matplotlib.lines import Line2D
import matplotlib.patheffects as pe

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

# AqRaft 2026-11-20: sized for PRINT. The canvas is 13 in wide and a paper places it at
# ~7 in, so everything on it is scaled by ~0.54 -- at the old FS=15/12 the in-bar durations
# landed near 6.5 pt on the page. Raised so the smallest text survives that reduction at
# about 8.5 pt, and the bars thickened to match. Override per figure with FS/FS_SM/BAR_H.
FS     = float(os.environ.get("FS", 23))
FS_SM  = float(os.environ.get("FS_SM", 20))
BAR_H  = float(os.environ.get("BAR_H", 0.86))   # lane height used by the bars (was 0.68)
MIN_TRACK = float(os.environ.get("MIN_TRACK", 0.34))  # floor for one track of a split lane
INSIDE_MIN_H = float(os.environ.get("INSIDE_MIN_H", 0.26))  # bar height that still holds a centred label
# Vertical room for the legend, titles and axis label. Tuned for the 13 in canvas; a figure
# rendered natively at one paper column (3.33 in) needs far less, so it is overridable.
EXTRA_H = float(os.environ.get("EXTRA_H", 2.4))
# BAR_LABELS=0 drops the per-bar durations. At one column the plot area is ~2 in wide, so
# four groups across the axis leave each bar ~0.2 in -- the numbers then collide with each
# other and with the commit rules. The bar lengths already encode duration against the
# axis, so dropping the numbers is what makes a one-column version readable; quote the
# values in the caption instead.
BAR_LABELS = os.environ.get("BAR_LABELS", "1") not in ("0", "no", "")
# At one column each bar is ~0.2 in wide, and "0.51 s" does not fit where "0.51" does.
# The x-axis is already labelled "Time of migration (s)", so the unit inside every bar is
# redundant there; keep it on the wide canvas where there is room.
BAR_UNIT = os.environ.get("BAR_UNIT", " s" if WIDTH >= 6 else "")
# SHOW_HANDOVER=0 drops the donor-NARROW rules and their legend entry. The triangles and
# the dashed rules already mark where each group commits on the recipient; the handover is
# a second, nearly coincident instant that mostly adds clutter at one column.
SHOW_HANDOVER = os.environ.get("SHOW_HANDOVER", "1") not in ("0", "no", "")
# Line weights and marker sizes were tuned on the 13 in canvas. Rendered at one column they
# are proportionally ~4x heavier: the commit rules then cut straight through the durations
# they sit beside. Scale them with the canvas, with a floor so they stay visible in print.
_LWS = 1.0 if WIDTH >= 6 else max(0.55, WIDTH / 13.0 * 2.2)
LW_MAJ = 1.4 * _LWS          # group durable (recipient)
LW_MIN = 1.0 * _LWS          # handover complete (donor NARROW)
MS_V   = 7.0 * (1.0 if WIDTH >= 6 else max(0.5, WIDTH / 13.0 * 2.0))
# fontproperties overrides fontsize, so the size has to go inside it
TITLE_FP = (dict(fontproperties=__import__("matplotlib.font_manager", fromlist=["x"])
                 .FontProperties(fname=_BOLD_FNAME, size=FS + 1))
            if _BOLD_FNAME else dict(fontsize=FS + 1, fontweight="bold"))
SHOW_YCSB = False      # the window is entirely pre-handover, so the curve is flat; set True to restore
SHOW_REPLICAS = False  # per-replica receipt rows (F1..F4); set True to restore
# AqRaft 2026-11-20: groups 3 and 4 were #8b8f93 and #b9bdc0, light enough that the white
# duration written inside their bars washed out, and a label written OUTSIDE a bar in the
# bar's own shade was barely on the page at all. Darkened the two light steps so every bar
# still reads as its own shade while carrying legible text, and text colour is now chosen
# from the fill's luminance rather than assumed white (see ink_on).
# Group 3 was #767b80, where white text sits at 4.27:1 -- a coin-flip against black and
# under the 4.5:1 usually taken as the floor for body text. #6b7075 puts it at 5.07:1 while
# staying clearly distinct from group 4, which now takes dark ink at 7.42:1.
SHADE = ["#1d1f21", "#4a4e52", "#6b7075", "#a2a7ac"]     # round 1..4, dark to light
COMMIT = "#111111"
LABEL_INK = "#24272a"        # durations written beside a bar: fixed dark, never the shade

_DARK_INK = "#14171a"

def _lum(hexcol):
    r, g, b = (int(hexcol[i:i + 2], 16) / 255 for i in (1, 3, 5))
    f = lambda c: c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4
    return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b)

def ink_on(fill):
    """Whichever of white / near-black has the higher WCAG contrast ratio on `fill`.

    AqRaft 2026-11-20: this used a luminance CUTOFF (white below 0.42), which is the usual
    shortcut and is wrong in the middle of the range. Group 4 (#a2a7ac, luminance 0.38) fell
    just under it and got white text at a 2.4:1 ratio, while black would have given 7.4:1 --
    so the two lanes whose rounds overlap, chain replication and its async tail, carried the
    least readable numbers on the figure. Comparing the ratios directly has no cutoff to
    misplace and holds for any palette.
    """
    L = _lum(fill)
    return "#ffffff" if (1.05 / (L + 0.05)) >= ((L + 0.05) / (_lum(_DARK_INK) + 0.05)) else _DARK_INK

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
# AqRaft 2026-11-20: on a one-column canvas the single-line lane names ("Async chain
# replication" is ~1.3 in at 8 pt) do not fit the left margin and were clipped, so wrap
# them there. The margin itself is a FRACTION of the figure, which is why this only shows
# up when rendering small: 0.125 is 1.6 in at WIDTH=13 but 0.4 in at 3.33.
LANES = (["Donor to recipient\ntransfer", "Index update\non leader", "Chain replication", "Async chain replication"]
         if WIDTH >= 6 else
         ["Donor to recip.\ntransfer", "Index update\non leader", "Chain\nreplication", "Async chain\nreplication"])

def block_rows(hosts):            # lane rows + one sub-row per replica
    return len(LANES) + (len(hosts) if SHOW_REPLICAS else 0)

n3, n5 = block_rows(H3), block_rows(H5)
ROW_H = float(os.environ.get("ROW_H", ".78" if SHOW_REPLICAS else "1.75"))  # inches per row: stretches every bar, split lanes included
HS = .50                                   # breathing room between the two topologies
if SHOW_YCSB:
    fig = plt.figure(figsize=(WIDTH, ROW_H * (n3 + n5) + 4.4))
    gs = fig.add_gridspec(3, 1, height_ratios=[n3, n5, 0.52 * (n3 + n5) / 2.6], hspace=HS)
    axes = [fig.add_subplot(gs[0]), None, None]
    axes[1] = fig.add_subplot(gs[1], sharex=None if PER_BLOCK_X else axes[0])
    axes[2] = fig.add_subplot(gs[2], sharex=None if PER_BLOCK_X else axes[0])
else:
    fig = plt.figure(figsize=(WIDTH, ROW_H * (n3 + n5) + EXTRA_H))
    gs = fig.add_gridspec(2, 1, height_ratios=[n3, n5], hspace=HS, top=.855,
                          left=(.125 if WIDTH >= 6 else float(os.environ.get("LEFT", .30))),
                          right=(.99 if WIDTH < 6 else None))
    axes = [fig.add_subplot(gs[0]), None, None]
    axes[1] = fig.add_subplot(gs[1], sharex=None if PER_BLOCK_X else axes[0])

# FIX 2026-11-19: a round the kill interrupted has done=None (every crash scenario has
# one or two). These used to reach max() and raise TypeError, so no crash-suite figure
# could be rendered at all. A round that never finished contributes no right-hand edge.
# AqRaft 2026-11-24: XMAX used to be taken from the SECOND block alone, and only from its
# commit instants (idx_done / done). Both assumptions hold for 3-vs-5 replicas, where the
# second block is the longer run and nothing is drawn past its last commit. Neither holds
# when the second block is the SHORTER run: comparing 3 replicas against no replication,
# the no-replication panel set the limit at 2.60 s while the 3-replica panel's last async
# bar reaches 2.91 s, so that bar ran off the frame and its "0.65" label was sliced in
# half. Take the furthest right edge actually DRAWN, in either block. Verified a no-op for
# both committed 3-vs-5 figures (50/50 and 95/5: identical XMAX to the line above).
def _right_edges(rs):
    out = []
    for r in rs:
        for x in (r.get("copy"), r.get("idx"), r.get("repl"), r.get("async")):
            if x and x[1] is not None:
                out.append(x[1])
        if r.get("done") is not None:
            out.append(r["done"])
        out += [h["t"] for h in (r.get("idx_done") or [])]
    return out


XMAX = max(_right_edges(r3) + _right_edges(r5), default=5) + .35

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
        # index into LANES rather than repeating the names: they differ between the wide
        # and one-column variants, and a literal here silently KeyErrors on the narrow one.
        for lane, span in zip(LANES, (r["copy"], r["idx"], chain, asyn)):
            # FIX 2026-11-19: a round interrupted by the kill yields a span with a
            # missing endpoint; it cannot be laid out and must not reach the sort.
            if span and span[0] is not None and span[1] is not None:
                lane_spans.setdefault(lane, []).append((k, span))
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
        # FIX 2026-11-19: a round the kill interrupted never committed -- no durable entry
        # and no done -- so there is no instant to mark. Draw the round without a marker
        # rather than failing the whole figure.
        if commit is not None:
            ax.axvline(commit, color=COMMIT, lw=LW_MAJ, ls=(0, (5, 3)), ymin=.02, ymax=.98, zorder=5)
            ax.plot([commit], [nr - .12], marker="v", ms=MS_V, color=COMMIT, zorder=6, clip_on=False)
        if SHOW_HANDOVER and r["done"] is not None and commit is not None and r["done"] > commit + .015:
            ax.axvline(r["done"], color=COMMIT, lw=LW_MIN, ls=(0, (1.5, 2.5)), alpha=.55,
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
        full, y0 = BAR_H, ypos[lane]
        h = full / n
        # AqRaft 2026-11-20: a lane whose rounds overlap is split into n stacked tracks, so
        # each bar is only BAR_H/n tall. Chain replication at five replicas needs three
        # tracks -- 0.27 against the 0.80 of a single-track lane -- which made it the
        # thinnest thing on the page precisely where the five-replica cost is being shown.
        # Row pitch is 1.0 and BAR_H leaves slack, so let a split lane borrow it and keep
        # each track at MIN_TRACK where that fits.
        if n > 1 and h < MIN_TRACK:
            full = min(0.96, MIN_TRACK * n)
            h = full / n
        for k, a, b, t in placed:
            # one track: unchanged. Several: stacked top-down, so the earliest group is on top
            yy = y0 if n == 1 else y0 + full / 2 - h / 2 - t * h
            ax.barh(yy, b - a, left=a, height=h * (.92 if n > 1 else 1.0),
                    color=SHADE[k % len(SHADE)], zorder=3)
            # AqRaft 2026-11-20: INSIDE_MIN_H decides inside-vs-beside. It was a bare
            # `h > .3`, and with MIN_TRACK now holding a split track at exactly 0.30 every
            # chain-replication bar missed it by nothing and took the beside-the-bar path.
            # That left one figure with two label styles -- "0.51 s" centred in most lanes,
            # "g1  1.07 s" hanging off the bar in the two that overlap. A track 0.30 of a
            # row tall is 0.42 in here, ample for the text, so the threshold sits below it
            # and every lane labels the same way.
            if BAR_LABELS and b - a > .18 and h >= INSIDE_MIN_H:
                # inside the bar: the bar itself says which group, so the duration alone
                # zorder 8 + a stroke in the bar's own fill: the in-bar duration used to
                # sit at zorder 4, UNDER the "group durable" line (zorder 5) and tying with
                # the "handover complete" line (zorder 4, drawn later, so it won). On the
                # 5-replica deep run of 2026-11-27 the durable line landed exactly on the
                # middle digit of "1.11 s", which then read as "1.1 s" -- a wrong number,
                # not just a blemish. The stroke breaks the line cleanly around the glyphs
                # instead of letting it touch them.
                ax.text((a + b) / 2, yy, "%.2f%s" % (b - a, BAR_UNIT), ha="center", va="center",
                        color=ink_on(SHADE[k % len(SHADE)]), fontsize=FS_SM, zorder=8,
                        path_effects=[pe.withStroke(linewidth=1.8,
                                                    foreground=SHADE[k % len(SHADE)])])
            elif BAR_LABELS and b - a > .18:
                # AqRaft 2026-11-20: name the group. A lane whose rounds overlap is split
                # into stacked tracks, each too short to hold its label, so every duration
                # is written outside its bar -- and at five replicas the chain-replication
                # row ends up with four loose numbers (1.07, 1.15, 1.22, 1.26) whose owners
                # can only be matched by tracing shades back to the legend. Prefix the
                # group so each number is self-describing.
                # A label written beside a bar often lands on the NEXT group's bar rather
                # than on white (the lanes overlap), so give it a thin light halo: dark ink
                # stays readable on the page and on a mid-grey fill alike.
                ax.text(b + .04, yy, "g%d  %.2f%s" % (k + 1, b - a, BAR_UNIT), ha="left", va="center",
                        color=LABEL_INK, fontsize=FS_SM - 1, zorder=7,
                        path_effects=[pe.withStroke(linewidth=1.8, foreground="#ffffff")])

    # AqRaft 2026-11-20: the commit-overlap marker is OFF by default (SHOW_OVERLAP=1 to
    # restore it). It began as a hatched rectangle over the chain-replication row, which
    # hid the bars and their durations at five replicas; redrawn as a bracket under the
    # row it was legible but still competed with the bars for attention. The overlap is
    # already evident from the bars themselves -- consecutive groups visibly running at
    # the same time -- so the marker earns no space it does not take from the data.
    y = ypos[LANES[2]]
    for i in range(len(chain_spans) - 1 if SHOW_OVERLAP else 0):
        a, b = chain_spans[i] or (None, None)
        a2, _ = chain_spans[i + 1] or (None, None)
        if a2 is None or b is None or a2 >= b:
            continue
        # AqRaft 2026-11-20: draw the overlap as a slim bracket UNDER the row, not as a
        # hatched rectangle over it. The hatch spanned the full row height (y+-0.40), so at
        # five replicas -- where the overlap covers most of the row -- it sat on top of the
        # bars and their durations: 1.07 and 1.15 were drawn through the hatching and 1.22
        # and 1.26 ended up outside their bars, all four unreadable at print size. The
        # overlap is already legible from the bars themselves (consecutive groups visibly
        # running at the same time); the bracket marks its extent without hiding anything.
        yb = y - .52
        ax.plot([a2, b], [yb, yb], color=COMMIT, lw=1.2, solid_capstyle="butt", zorder=6,
                clip_on=False)
        for xe in (a2, b):
            ax.plot([xe, xe], [yb - .055, yb + .055], color=COMMIT, lw=1.2, zorder=6,
                    clip_on=False)
    ax.set_yticks(range(nr)); ax.set_yticklabels(rows[::-1], fontsize=FS)
    ax.set_ylim(-.6, nr - .05)
    if PER_BLOCK_X:
        # FIX 2026-11-19: a round the kill interrupted can carry a span with a missing
        # end (copy/idx) as well as done=None, so collect the ends that exist instead of
        # assuming every round has one. Without this no crash figure renders per-block.
        ends = []
        for r in rs:
            for x in (r["copy"], r["idx"]):
                if x and x[1] is not None:
                    ends.append(x[1])
            if r["done"] is not None:
                ends.append(r["done"])
        ends += [t for v in d.get("recv", {}).values() for t in v]
        # FIX 2026-11-20: derive the LEFT limit too. It was pinned at -0.15, but in a
        # crash figure t=0 is the kill, so a round already in flight starts negative
        # (S1: chain replication begins at -0.99). Its bar was drawn clipped and its
        # in-bar label lost its leading digits -- "0.49 s" rendered as "49 s". Take the
        # earliest start that exists and leave room for the label.
        starts = []
        for r in rs:
            for x in (r.get("copy"), r.get("idx"), r.get("repl"), r.get("async")):
                if x and x[0] is not None:
                    starts.append(x[0])
        lo = min(starts) if starts else 0.0
        ax.set_xlim(min(-.15, lo - .12), (max(ends) if ends else 5) * 1.04)
    else:
        starts = []
        for r in rs:
            for x in (r.get("copy"), r.get("idx"), r.get("repl"), r.get("async")):
                if x and x[0] is not None:
                    starts.append(x[0])
        lo = min(starts) if starts else 0.0
        ax.set_xlim(min(-.15, lo - .12), XMAX)
    ax.set_title(title, loc="center", pad=7, **TITLE_FP)
    for sp in ("top", "right", "left"): ax.spines[sp].set_visible(False)
    ax.tick_params(axis="x", labelbottom=bottom or PER_BLOCK_X, labelsize=FS_SM)
    if bottom or PER_BLOCK_X: ax.set_xlabel("Time of migration (s)", fontsize=FS)
    ax.grid(True, axis="x", color="#c9cdd0", ls=":", lw=.7, zorder=0); ax.set_axisbelow(True)

tot3 = max((d3.get("durable") or [r["done"] for r in r3 if r["done"] is not None]), default=0)
tot5 = max((d5.get("durable") or [r["done"] for r in r5 if r["done"] is not None]), default=0)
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
           ([Line2D([], [], color=COMMIT, lw=1.2, marker="|", ms=7, mew=1.2,
                    label="two groups committing at once")] if SHOW_OVERLAP else []) +
           [
            Line2D([], [], color=COMMIT, lw=LW_MAJ, ls=(0, (5, 3)), label="group durable (recipient)"),
            ] + ([Line2D([], [], color=COMMIT, lw=LW_MIN, ls=(0, (1.5, 2.5)), alpha=.55,
                    label="handover complete (donor NARROW)")] if SHOW_HANDOVER else []) +
           ([Line2D([], [], color=SHADE[1], marker="|", ms=15, mew=3.0, ls="none",
                    label="replica has the batch (commit waits for it)"),
             Line2D([], [], color=SHADE[1], marker="|", ms=15, mew=1.6, alpha=.45, ls="none",
                    label="replica has the batch (not waited for)")] if SHOW_REPLICAS else []))
# AqRaft 2026-11-20: four legend columns are wider than a one-column figure, and with
# savefig.bbox="tight" that silently widens the whole PDF past the requested WIDTH (3.33 in
# came out 5.16 in). Wrap to two columns on a narrow canvas.
LEG_NCOL = int(os.environ.get("LEG_NCOL", 4 if WIDTH >= 6 else 2))
fig.legend(handles=HANDLES, loc="upper center", ncol=LEG_NCOL, frameon=False, fontsize=FS_SM,
           bbox_to_anchor=(.5, 1.0))
# AqRaft 2026-11-20: rcParams sets savefig.bbox="tight", which GROWS the output past the
# requested WIDTH whenever an artist (the lane labels, the legend) sits outside the axes --
# a figure asked for at 3.33 in came out 3.92 in and would be rescaled again by the
# document. For a figure rendered at its final size, save the figsize exactly and let the
# constrained layout fit the labels inside it instead.
# NB bbox_inches=None does NOT disable the tight box -- None means "fall back to
# rcParams", which is "tight" here. The rcParam itself has to be cleared.
if WIDTH < 6:
    plt.rcParams["savefig.bbox"] = None
fig.savefig(out, dpi=300)
print("wrote", out, " 3rep %.2fs  5rep %.2fs  (+%.2f s)" % (tot3, tot5, tot5 - tot3))

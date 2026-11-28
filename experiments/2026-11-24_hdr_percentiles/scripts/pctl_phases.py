#!/usr/bin/env python3
"""Latency percentiles BEFORE / DURING / AFTER the migration, from the .hdr interval logs.

The percentile block YCSB prints in its summary covers the whole run and so cannot say what
the tail did during the migration as opposed to before it. hdrhistogram.fileoutput=true writes
one interval histogram per second, and HdrHistogram's own HistogramLogProcessor can re-reduce
any time range of that log -- which is the only honest way to get a windowed percentile
(percentiles cannot be averaged, so no amount of arithmetic on the whole-run numbers gets
there).

The bands are the same ones tput_compare.py reports, so the two figures describe the same
stretches of the same runs:
    before  [mig_start - 10, mig_start)
    during  [mig_start, mig_end)
    after   [mig_end + 5, mig_end + 20)

PER CLIENT, never averaged across clients: the mean of two p99s is not the p99 of the union.

usage: pctl_phases.py <out.csv> <hdr.jar> <label> <run/exp> [<label> <run/exp> ...]
"""
import sys, os, re, glob, csv, subprocess, datetime

out, JAR, args = sys.argv[1], sys.argv[2], sys.argv[3:]
if not args or len(args) % 2:
    raise SystemExit(__doc__)

WANT = [50.0, 90.0, 95.0, 99.0, 99.9, 99.99]


def hdr_start(path):
    """The log's StartTime, in epoch seconds."""
    for l in open(path, errors="ignore"):
        m = re.search(r"#\[StartTime: ([\d.]+) ", l)
        if m:
            return float(m.group(1))
    raise SystemExit("no StartTime header in %s" % path)


def window(run):
    """(start, end) of the COLD-EXCLUDED migration, as epoch seconds, plus its length."""
    s = open(os.path.join(run, "migration_window.txt"), errors="ignore").read()
    m = re.search(r"COLD-EXCLUDED[^\[]*\[(\d\d):(\d\d):(\d\d)\.(\d+) -> (\d\d):(\d\d):(\d\d)\.(\d+)\]", s)
    if not m:
        raise SystemExit("no COLD-EXCLUDED window in %s" % run)
    g = [int(x) for x in m.groups()]
    return g[:4], g[4:]


def to_epoch(ref, hms):
    """A LOCAL HH:MM:SS.mmm near epoch-second `ref`, as epoch seconds. The redis logs are
    local time and the .hdr header is epoch/UTC, so shift by the host's offset and then pick
    the neighbouring day that lands within +/-12 h of the reference."""
    tz = round((datetime.datetime.utcnow() - datetime.datetime.now()).total_seconds() / 3600)
    d = datetime.datetime.utcfromtimestamp(ref)
    t = d.replace(hour=hms[0], minute=hms[1], second=hms[2], microsecond=0) \
        + datetime.timedelta(hours=tz, milliseconds=hms[3])
    e = (t - datetime.datetime(1970, 1, 1)).total_seconds()
    while e < ref - 43200:
        e += 86400
    while e > ref + 43200:
        e -= 86400
    return e


_CLEAN = {}


def clean(path):
    """A copy of the log with the first interval record dropped and NUL bytes stripped.

    Two of the eight logs this was written for carry a damaged FIRST data record -- one with a
    903-byte NUL hole where the start of the line should be, one that HistogramLogReader
    rejects outright ("line appears to be malformed") although every field of it is
    structurally valid. Both are the first record of a ycsb1 log, both runs. YCSB opens the
    .hdr PrintStream unbuffered-but-not-autoflushed and the status thread writes the first
    interval ~0.1 s into the run, which is the likely race.

    The first record is dropped from EVERY log rather than only the two broken ones, so no
    file gets special handling: it covers the first ~0.1-0.25 s of the run, before the
    workload has ramped, and lies outside every band reported here (the earliest band starts
    10 s before a migration that begins at ~19 s).
    """
    if path in _CLEAN:
        return _CLEAN[path]
    out_dir = os.environ.get("HDR_CLEAN_DIR", "/tmp")
    dst = os.path.join(out_dir, "clean_%d_%s" % (len(_CLEAN), os.path.basename(path)))
    with open(path, "rb") as fh:
        lines = fh.readlines()
    head = [l for l in lines if l.startswith(b"#") or l.startswith(b'"')]
    body = [l for l in lines if not (l.startswith(b"#") or l.startswith(b'"'))]
    with open(dst, "wb") as fh:
        fh.write(b"".join(head))
        fh.write(b"".join(l.replace(b"\x00", b"") for l in body[1:]))
    _CLEAN[path] = dst
    return dst


def reduce_range(path, a, b):
    """{percentile: ms} for the operations recorded in [a, b) seconds of the log."""
    path = clean(path)
    cmd = ["java", "-cp", JAR, "org.HdrHistogram.HistogramLogProcessor", "-i", path,
           "-csv", "-outputValueUnitRatio", "1000"]
    if a is not None:
        cmd += ["-start", "%.3f" % a]
    if b is not None:
        cmd += ["-end", "%.3f" % b]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode or "parsing error" in (r.stdout + r.stderr):
        sys.stderr.write("HistogramLogProcessor failed on %s: %s\n"
                         % (path, (r.stderr + r.stdout).strip().splitlines()[0][:200]))
        return None, 0
    pts, total = [], 0
    for l in r.stdout.splitlines():
        p = l.split(",")
        if len(p) < 3 or p[0].startswith(("#", '"')):
            continue
        try:
            pts.append((float(p[1]) * 100.0, float(p[0])))
            total = max(total, int(float(p[2])))
        except ValueError:
            continue
    if not pts:
        return None, 0
    res = {}
    for w in WANT:
        # the first row whose percentile reaches w -- the processor emits a dense grid, so
        # this is the histogram's own value at w, not an interpolation of ours
        res[w] = next((v for q, v in pts if q >= w - 1e-9), pts[-1][1])
    return res, total


rows = []
print("%-16s %-6s %-7s %-7s %7s %8s %8s %8s %8s %8s %8s" % (
    "run", "client", "op", "phase", "ops", "p50", "p90", "p95", "p99", "p99.9", "p99.99"))
for lab, run in zip(args[0::2], args[1::2]):
    w0, w1 = window(run)
    for path in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_hdr_Hdr*.hdr"))):
        op = re.search(r"hdr_Hdr(\w+)\.hdr$", path).group(1)
        if op == "CLEANUP":
            continue
        cli = os.path.basename(os.path.dirname(os.path.dirname(path)))
        t0 = hdr_start(path)
        m0, m1 = to_epoch(t0, w0) - t0, to_epoch(t0, w1) - t0
        for phase, a, b in (("whole", None, None),
                            ("before", max(0.0, m0 - 10), m0),
                            ("during", m0, m1),
                            ("after", m1 + 5, m1 + 20)):
            res, n = reduce_range(path, a, b)
            if not res:
                print("%-16s %-6s %-7s %-7s   (no operations in the window)" % (lab, cli, op, phase))
                continue
            print("%-16s %-6s %-7s %-7s %7d %8.2f %8.2f %8.2f %8.2f %8.2f %8.2f" % (
                lab, cli, op, phase, n, res[50], res[90], res[95], res[99], res[99.9], res[99.99]))
            rows.append([lab, cli, op, phase, "" if a is None else "%.2f" % a,
                         "" if b is None else "%.2f" % b, n] +
                        ["%.3f" % res[p] for p in WANT])

w = csv.writer(open(out, "w", newline=""))
w.writerow(["run", "client", "op", "phase", "log_start_s", "log_end_s", "operations"] +
           ["p%g_ms" % p for p in WANT])
w.writerows(rows)
print("\nwrote %s (%d rows)" % (out, len(rows)))

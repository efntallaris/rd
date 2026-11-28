/*
 * Dump an HdrHistogram interval log (or several, MERGED) as CSV.
 *
 * YCSB writes one .hdr interval log per operation per client, with one interval per
 * status-thread tick (1 s here). Two things need those logs rather than the percentiles YCSB
 * prints in its summary block:
 *
 *   1. Percentiles from two clients cannot be combined by averaging them. The only correct
 *      way to get the run's p99 across both clients is to ADD their histograms and ask the
 *      sum -- which is what mode "total" does.
 *   2. The summary block has no time dimension at all, so it cannot say what the tail did
 *      during the migration as opposed to before it. Mode "intervals" emits one row per
 *      interval with the percentiles of that interval alone, merged across the files given.
 *
 * usage: java -cp <HdrHistogram.jar>:. HdrDump total     <f.hdr> [f.hdr ...]
 *        java -cp <HdrHistogram.jar>:. HdrDump intervals <f.hdr> [f.hdr ...]
 *
 * Latencies are microseconds, exactly as YCSB recorded them. "total" walks a percentile grid
 * dense in the tail; "intervals" prints epoch-millisecond start/end so the rows can be lined
 * up with the YCSB status lines and the migration window.
 */
import org.HdrHistogram.EncodableHistogram;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.HistogramLogReader;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class HdrDump {

  private HdrDump() {
  }

  private static final double[] GRID = {
      50, 60, 70, 75, 80, 85, 90, 92.5, 95, 97.5, 98, 99, 99.5, 99.9, 99.95, 99.99, 99.999, 100,
  };

  public static void main(String[] args) throws Exception {
    if (args.length < 2) {
      System.err.println("usage: HdrDump total|intervals <file.hdr> [file.hdr ...]");
      System.exit(2);
    }
    String mode = args[0];
    // one bucket per interval START SECOND, so the same second from different clients merges
    TreeMap<Long, Histogram> byInterval = new TreeMap<>();
    Histogram total = null;
    for (int i = 1; i < args.length; i++) {
      HistogramLogReader r = new HistogramLogReader(new File(args[i]));
      while (r.hasNext()) {
        EncodableHistogram e = r.nextIntervalHistogram();
        if (!(e instanceof Histogram)) {
          continue;
        }
        Histogram h = (Histogram) e;
        if (total == null) {
          total = h.copy();
          total.setStartTimeStamp(h.getStartTimeStamp());
          total.setEndTimeStamp(h.getEndTimeStamp());
        } else {
          total.add(h);
          total.setStartTimeStamp(Math.min(total.getStartTimeStamp(), h.getStartTimeStamp()));
          total.setEndTimeStamp(Math.max(total.getEndTimeStamp(), h.getEndTimeStamp()));
        }
        long sec = h.getStartTimeStamp() / 1000L;
        Histogram b = byInterval.get(sec);
        if (b == null) {
          b = h.copy();
          b.setStartTimeStamp(h.getStartTimeStamp());
          b.setEndTimeStamp(h.getEndTimeStamp());
          byInterval.put(sec, b);
        } else {
          b.add(h);
          b.setEndTimeStamp(Math.max(b.getEndTimeStamp(), h.getEndTimeStamp()));
        }
      }
    }
    if (total == null) {
      System.err.println("no interval histograms in " + (args.length - 1) + " file(s)");
      System.exit(1);
    }
    if (mode.equals("total")) {
      System.out.println("percentile,latency_us,count_at_or_below");
      List<Double> ps = new ArrayList<>();
      for (double p : GRID) {
        ps.add(p);
      }
      for (double p : ps) {
        System.out.printf("%s,%d,%d%n", trim(p), total.getValueAtPercentile(p),
            total.getCountBetweenValues(0, total.getValueAtPercentile(p)));
      }
      System.err.printf("count=%d mean=%.1f min=%d max=%d span_ms=%d%n",
          total.getTotalCount(), total.getMean(), total.getMinValue(), total.getMaxValue(),
          total.getEndTimeStamp() - total.getStartTimeStamp());
    } else {
      System.out.println("start_epoch_ms,end_epoch_ms,count,mean_us,p50_us,p90_us,p99_us,p999_us,max_us");
      for (Map.Entry<Long, Histogram> en : byInterval.entrySet()) {
        Histogram h = en.getValue();
        System.out.printf("%d,%d,%d,%.1f,%d,%d,%d,%d,%d%n",
            h.getStartTimeStamp(), h.getEndTimeStamp(), h.getTotalCount(), h.getMean(),
            h.getValueAtPercentile(50), h.getValueAtPercentile(90), h.getValueAtPercentile(99),
            h.getValueAtPercentile(99.9), h.getMaxValue());
      }
    }
  }

  private static String trim(double p) {
    return (p == Math.floor(p)) ? String.valueOf((long) p) : String.valueOf(p);
  }
}

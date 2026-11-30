import org.quartz.CronExpression;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.TimeZone;

/**
 * Reference calendars from Quartz itself.
 *
 * Reads lines of "expression \t zone \t from-epoch-ms \t to-epoch-ms" and
 * answers one line per case: "OK", the instants -- in milliseconds -- that
 * Quartz fires in [from, to), and the instants around the window at which
 * the zone changes its offset; or "ERR" and why Quartz refuses the
 * expression.
 *
 * Run from beside the jars: java -cp <quartz jar>:<slf4j jar> Ref.java < cases.tsv
 *
 * The window is asked about as a scheduler asks: from a day before it,
 * keeping what falls inside it. Asked from an instant just before a fire,
 * Quartz's search for a nearest-weekday day ("15W") can miss that fire.
 *
 * The zone's changes are found with the database of the JVM that runs this,
 * scanned a quarter of an hour at a time from a day before the window to a
 * day after it. An evaluator reads the zone with its own database: where
 * that database places a change elsewhere, the case is not its to judge.
 */
public class Ref {
    /** A guard: an expression that fires every second over a year is nobody's calendar. */
    static final int MOST = 20000;
    /** How far before a window the scheduler is asked: a day. */
    static final long DAY = 86400000L;
    static final long QUARTER = 900000L;

    public static void main(String[] args) throws Exception {
        System.out.println("jdk\t" + System.getProperty("java.vendor") + "\t" + System.getProperty("java.runtime.version")
            + "\t" + System.getProperty("os.arch"));
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = in.readLine()) != null) {
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split("\t", -1);
            String expression = parts[0];
            String zone = parts[1];
            long from = Long.parseLong(parts[2]);
            long to = Long.parseLong(parts[3]);
            String changes = changes(zone, from - DAY, to + DAY);
            try {
                CronExpression cron = new CronExpression(expression);
                cron.setTimeZone(TimeZone.getTimeZone(zone));
                Date after = new Date(from - DAY);
                List<Long> fires = new ArrayList<>();
                Date next;
                while ((next = cron.getNextValidTimeAfter(after)) != null && next.getTime() < to) {
                    if (next.getTime() >= from) {
                        fires.add(next.getTime());
                    }
                    after = next;
                    if (fires.size() >= MOST) {
                        break;
                    }
                }
                System.out.println("OK\t" + expression + "\t" + zone + "\t" + joined(fires) + "\t" + changes);
            } catch (Exception refused) {
                System.out.println("ERR\t" + expression + "\t" + zone + "\t" + refused.getClass().getSimpleName()
                    + ": " + refused.getMessage() + "\t" + changes);
            }
        }
    }

    /** The instants, in seconds, at which the zone changes its offset between two instants. */
    static String changes(String zone, long from, long to) {
        TimeZone there = TimeZone.getTimeZone(zone);
        StringBuilder said = new StringBuilder();
        int was = there.getOffset(from);
        for (long at = from + QUARTER; at <= to; at += QUARTER) {
            int offset = there.getOffset(at);
            if (offset != was) {
                if (said.length() > 0) {
                    said.append(',');
                }
                said.append(at / 1000);
                was = offset;
            }
        }
        return said.toString();
    }

    static String joined(List<Long> instants) {
        StringBuilder said = new StringBuilder();
        for (long instant : instants) {
            if (said.length() > 0) {
                said.append(',');
            }
            said.append(instant);
        }
        return said.toString();
    }
}

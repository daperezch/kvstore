package fr.project;

import fr.project.Messages.OpRecord;

import java.util.*;

/**
 * Brute-force check that a small history of a read/write register is linearizable:
 * try every order that respects real time (an operation that responded before another
 * was invoked must come first) and see if one of them is a legal sequential history.
 * Only meant for small runs (N = 3, M = 3 gives 12 operations).
 */
public final class LinearizabilityChecker {

    private final List<OpRecord> ops;
    private final Set<String> failed = new HashSet<>();
    private final Deque<OpRecord> order = new ArrayDeque<>();

    private LinearizabilityChecker(List<OpRecord> ops) { this.ops = ops; }

    /** Returns a valid linearization (sequential order), or null if none exists. */
    public static List<OpRecord> findLinearization(List<OpRecord> history) {
        if (history.size() > 62) throw new IllegalArgumentException("history too large for brute force");
        LinearizabilityChecker c = new LinearizabilityChecker(new ArrayList<>(history));
        return c.search(0L, null) ? new ArrayList<>(c.order) : null;
    }

    private boolean search(long used, Integer current) {
        if (used == (1L << ops.size()) - 1) return true;
        String key = used + ":" + current;
        if (failed.contains(key)) return false;
        for (int i = 0; i < ops.size(); i++) {
            if ((used & (1L << i)) != 0 || !isMinimal(i, used)) continue;
            OpRecord op = ops.get(i);
            Integer next;
            if (op.isPut) next = op.value;
            else if (Objects.equals(op.value, current)) next = current;
            else continue;                               // a get must return the current value
            order.addLast(op);
            if (search(used | (1L << i), next)) return true;
            order.removeLast();
        }
        failed.add(key);
        return false;
    }

    /** Op i can go next if no other remaining op finished before i started. */
    private boolean isMinimal(int i, long used) {
        for (int j = 0; j < ops.size(); j++) {
            if (j == i || (used & (1L << j)) != 0) continue;
            if (ops.get(j).responseNs < ops.get(i).invokeNs) return false;
        }
        return true;
    }
}

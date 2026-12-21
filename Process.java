package fr.project;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;
import akka.event.Logging;
import akka.event.LoggingAdapter;
import fr.project.Messages.*;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * One process of the key-value store (single key = one MWMR atomic register).
 * Implements Algorithm 1 (ABD variant). Actors must never block, so "wait until a
 * majority answered" is written as a state machine: we count replies/acks as they
 * arrive and move to the next phase when a majority is reached.
 */
public class Process extends AbstractActor {

    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);

    private final int id;          // 1..N
    private final int n;
    private final int m;
    private final ActorRef collector;

    private List<ActorRef> members = List.of();
    private int majority;          // floor(N/2) + 1

    // ---- local copy of the register (lines 2-3) ----
    private Integer localValue = null;   // null = ⊥
    private int localTS = 0;

    // ---- state of the operation in progress (at most one at a time) ----
    private enum Phase { IDLE, QUERY, UPDATE }
    private Phase phase = Phase.IDLE;
    private int r = 0;                   // sequence number of read requests (line 5)
    private boolean isPut;
    private int putValue;
    private int maxTs;                   // highest timestamp received in the query phase
    private Integer maxVal;              // largest value with that timestamp
    private Integer opValue;             // value sent in the update phase
    private int opTs;                    // timestamp sent in the update phase
    // distinct senders, so one process is never counted twice toward the majority
    private final Set<ActorRef> replied = new HashSet<>();
    private final Set<ActorRef> acked = new HashSet<>();
    private long invokeNs;
    private long t0;
    private int opIndex = 0;             // 0..M-1 puts, M..2M-1 gets

    public Process(int id, int n, int m, ActorRef collector) {
        this.id = id; this.n = n; this.m = m; this.collector = collector;
    }

    public static Props props(int id, int n, int m, ActorRef collector) {
        return Props.create(Process.class, () -> new Process(id, n, m, collector));
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Members.class, msg -> {
                    members = msg.refs;
                    majority = members.size() / 2 + 1;
                })
                .match(Crash.class, msg -> {
                    log.info("p{} crashed (silent mode)", id);
                    getContext().become(silent());
                })
                .match(Launch.class, msg -> {
                    t0 = msg.t0;
                    startNextOperation();
                })
                .match(ReadRequest.class, this::onReadRequest)
                .match(ReadReply.class, this::onReadReply)
                .match(WriteRequest.class, this::onWriteRequest)
                .match(Ack.class, this::onAck)
                .build();
    }

    /** After a crash message: never react to anything again. */
    private Receive silent() {
        return receiveBuilder().matchAny(msg -> { }).build();
    }

    // =====================================================================
    // Operations (lines 6-22)
    // =====================================================================

    /** put(k, v): only one key in this project, so k is always 1. */
    private void put(int k, int v) {
        isPut = true;
        putValue = v;
        logInvoke("put(" + k + ", " + v + ")");
        startQueryPhase();
    }

    /** get(k). */
    private void get(int k) {
        isPut = false;
        logInvoke("get(" + k + ")");
        startQueryPhase();
    }

    /** Lines 7-8 / 16-17: r++, send [?, r] to all. */
    private void startQueryPhase() {
        r++;
        phase = Phase.QUERY;
        replied.clear();
        maxTs = -1;
        maxVal = null;
        broadcast(new ReadRequest(r));
    }

    /** Lines 9-12 / 18-20: collect a majority, choose (v, t), send [v, t] to all. */
    private void onReadReply(ReadReply msg) {
        if (phase != Phase.QUERY || msg.seq != r) return;   // reply to an old round: ignore
        if (!replied.add(getSender())) return;
        if (msg.ts > maxTs || (msg.ts == maxTs && greater(msg.value, maxVal))) {
            maxTs = msg.ts;
            maxVal = msg.value;
        }
        if (replied.size() >= majority) {
            if (isPut) {                 // line 11: t = t' + 1
                opTs = maxTs + 1;
                opValue = putValue;
            } else {                     // line 19: largest value with highest timestamp
                opTs = maxTs;
                opValue = maxVal;
            }
            phase = Phase.UPDATE;
            acked.clear();
            broadcast(new WriteRequest(opValue, opTs));
        }
    }

    /** Lines 13 / 21: wait for [ack, v, t] from a majority. */
    private void onAck(Ack msg) {
        if (phase != Phase.UPDATE || msg.ts != opTs || !Objects.equals(msg.value, opValue)) return;
        if (!acked.add(getSender())) return;
        if (acked.size() >= majority) {
            completeOperation();
        }
    }

    /** Lines 14 / 22: return. Log the response, then start the next operation. */
    private void completeOperation() {
        long now = System.nanoTime();
        phase = Phase.IDLE;
        String result = isPut ? "ok" : show(opValue);
        log.info(String.format("p%d RESPONSE %s -> %s at %.3f ms (took %.3f ms)",
                id, isPut ? "put(1, " + putValue + ")" : "get(1)", result,
                ms(now - t0), ms(now - invokeNs)));
        collector.tell(new OpRecord(id, isPut, isPut ? putValue : opValue, invokeNs, now), getSelf());
        opIndex++;
        startNextOperation();
    }

    /** M puts with v = i, N+i, 2N+i, ... then M gets. Strictly one operation at a time. */
    private void startNextOperation() {
        if (opIndex < m) {
            put(1, opIndex * n + id);
        } else if (opIndex < 2 * m) {
            get(1);
        } else {
            collector.tell(new Done(id), getSelf());
        }
    }

    // =====================================================================
    // Server side (lines 23-29)
    // =====================================================================

    /** Lines 28-29: answer with the local copy. */
    private void onReadRequest(ReadRequest msg) {
        getSender().tell(new ReadReply(localValue, localTS, msg.seq), getSelf());
    }

    /** Lines 23-27: keep the newer (timestamp, value) pair, always acknowledge. */
    private void onWriteRequest(WriteRequest msg) {
        if (msg.ts > localTS || (msg.ts == localTS && greater(msg.value, localValue))) {
            localValue = msg.value;
            localTS = msg.ts;
        }
        getSender().tell(new Ack(msg.value, msg.ts), getSelf());
    }

    // =====================================================================
    // Helpers
    // =====================================================================

    private void broadcast(Object msg) {
        for (ActorRef p : members) p.tell(msg, getSelf());
    }

    /** a > b, where null (⊥) is smaller than every value. */
    private static boolean greater(Integer a, Integer b) {
        if (a == null) return false;
        if (b == null) return true;
        return a > b;
    }

    private void logInvoke(String op) {
        invokeNs = System.nanoTime();
        log.info(String.format("p%d INVOKE   %s at %.3f ms", id, op, ms(invokeNs - t0)));
    }

    private static String show(Integer v) { return v == null ? "⊥" : v.toString(); }

    private static double ms(long ns) { return ns / 1_000_000.0; }
}

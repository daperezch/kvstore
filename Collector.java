package fr.project;

import akka.actor.AbstractActor;
import akka.actor.Props;
import fr.project.Messages.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Not part of the algorithm: gathers the history of operations and measures the
 * latency (time from the launch until every correct process finished).
 */
public class Collector extends AbstractActor {

    /** What a run produces. */
    public static final class Result {
        public final long latencyNs;
        public final List<OpRecord> history;
        Result(long latencyNs, List<OpRecord> history) { this.latencyNs = latencyNs; this.history = history; }
    }

    private final int expected;                 // number of correct processes (N - f)
    private final CompletableFuture<Result> result;
    private final List<OpRecord> history = new ArrayList<>();
    private long t0;
    private int done = 0;

    public Collector(int expected, CompletableFuture<Result> result) {
        this.expected = expected; this.result = result;
    }

    public static Props props(int expected, CompletableFuture<Result> result) {
        return Props.create(Collector.class, () -> new Collector(expected, result));
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Start.class, msg -> t0 = msg.t0)
                .match(OpRecord.class, history::add)
                .match(Done.class, msg -> {
                    done++;
                    if (done == expected) {
                        long latency = System.nanoTime() - t0;
                        result.complete(new Result(latency, history));
                        getContext().getSystem().terminate();
                    }
                })
                .build();
    }
}

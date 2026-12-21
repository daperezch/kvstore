package fr.project;

import akka.actor.ActorRef;

import java.util.List;

/** All messages exchanged in the system. Values are Integer: null stands for ⊥ (key not set). */
public final class Messages {
    private Messages() {}

    /** Main -> Process: references of all N processes (all-to-all connectivity). */
    public static final class Members {
        public final List<ActorRef> refs;
        public Members(List<ActorRef> refs) { this.refs = refs; }
    }

    /** Main -> Process: enter silent mode forever. */
    public static final class Crash {}

    /** Main -> Process: start the M puts then M gets. t0 = start time of the run (for logs). */
    public static final class Launch {
        public final long t0;
        public Launch(long t0) { this.t0 = t0; }
    }

    /** Read request [?, r]. */
    public static final class ReadRequest {
        public final int seq;
        public ReadRequest(int seq) { this.seq = seq; }
    }

    /** Reply to a read request [localValue, localTS, r]. */
    public static final class ReadReply {
        public final Integer value;
        public final int ts;
        public final int seq;
        public ReadReply(Integer value, int ts, int seq) { this.value = value; this.ts = ts; this.seq = seq; }
    }

    /** Write request [v, t]. */
    public static final class WriteRequest {
        public final Integer value;
        public final int ts;
        public WriteRequest(Integer value, int ts) { this.value = value; this.ts = ts; }
    }

    /** Acknowledgement [ack, v, t]. */
    public static final class Ack {
        public final Integer value;
        public final int ts;
        public Ack(Integer value, int ts) { this.value = value; this.ts = ts; }
    }

    /** Main -> Collector: the run starts now. */
    public static final class Start {
        public final long t0;
        public Start(long t0) { this.t0 = t0; }
    }

    /** Process -> Collector: one finished operation (used for the linearizability check). */
    public static final class OpRecord {
        public final int process;
        public final boolean isPut;
        public final Integer value;      // value written (put) or returned (get)
        public final long invokeNs;
        public final long responseNs;
        public OpRecord(int process, boolean isPut, Integer value, long invokeNs, long responseNs) {
            this.process = process; this.isPut = isPut; this.value = value;
            this.invokeNs = invokeNs; this.responseNs = responseNs;
        }
    }

    /** Process -> Collector: this process finished all its operations. */
    public static final class Done {
        public final int process;
        public Done(int process) { this.process = process; }
    }
}

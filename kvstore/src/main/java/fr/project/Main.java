package fr.project;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import fr.project.Messages.*;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Usage:
 *   (no arguments)  run the nine instances N = 3, 10, 100 x M = 3, 10, 100
 *   N M             one instance, with f = (N - 1) / 2
 *   N f M           one instance with the given f
 */
public class Main {

    public static void main(String[] args) {
        if (args.length == 0) {
            runAll();
        } else if (args.length == 2) {
            int n = Integer.parseInt(args[0]), m = Integer.parseInt(args[1]);
            run(n, (n - 1) / 2, m);
        } else {
            run(Integer.parseInt(args[0]), Integer.parseInt(args[1]), Integer.parseInt(args[2]));
        }
    }

    /** The nine instances of the project. */
    static void runAll() {
        int[] ns = {3, 10, 100};
        int[] ms = {3, 10, 100};
        List<String> rows = new ArrayList<>();
        for (int n : ns) {
            for (int m : ms) {
                int f = (n - 1) / 2;                       // 1, 4, 49
                Collector.Result res = run(n, f, m);
                rows.add(String.format("| %3d | %2d | %3d | %10.1f |", n, f, m, res.latencyNs / 1e6));
            }
        }
        System.out.println("\n=== Summary ===");
        System.out.println("|   N |  f |   M | latency ms |");
        System.out.println("|-----|----|-----|------------|");
        rows.forEach(System.out::println);
    }

    /** One instance: create N processes, crash f at random, launch the others, wait. */
    static Collector.Result run(int n, int f, int m) {
        if (f < 0 || 2 * f >= n) throw new IllegalArgumentException("need 0 <= f < N/2");
        System.out.printf("%n=== N = %d, f = %d, M = %d ===%n", n, f, m);

        ActorSystem system = ActorSystem.create("kvstore");
        CompletableFuture<Collector.Result> future = new CompletableFuture<>();
        ActorRef collector = system.actorOf(Collector.props(n - f, future), "collector");

        // create N processes and give every process the references of all N
        List<ActorRef> processes = new ArrayList<>();
        for (int i = 1; i <= n; i++) {
            processes.add(system.actorOf(Process.props(i, n, m, collector), "p" + i));
        }
        Members members = new Members(List.copyOf(processes));
        for (ActorRef p : processes) p.tell(members, ActorRef.noSender());

        // choose f processes at random and crash them
        List<ActorRef> shuffled = new ArrayList<>(processes);
        Collections.shuffle(shuffled);
        for (int i = 0; i < f; i++) shuffled.get(i).tell(new Crash(), ActorRef.noSender());

        // launch the others
        long t0 = System.nanoTime();
        collector.tell(new Start(t0), ActorRef.noSender());
        for (int i = f; i < n; i++) shuffled.get(i).tell(new Launch(t0), ActorRef.noSender());

        Collector.Result res = future.join();
        system.getWhenTerminated().toCompletableFuture().join();

        System.out.printf("Latency (N=%d, f=%d, M=%d): %.1f ms, %d operations%n",
                n, f, m, res.latencyNs / 1e6, res.history.size());

        if (res.history.size() <= 24) {
            List<OpRecord> lin = LinearizabilityChecker.findLinearization(res.history);
            if (lin == null) {
                System.out.println("Linearizability check: FAILED - no valid order exists");
            } else {
                System.out.println("Linearizability check: OK. One valid sequential order:");
                for (OpRecord op : lin) {
                    System.out.printf("   p%d %s%n", op.process,
                            op.isPut ? "put(1, " + op.value + ")" : "get(1) -> " + (op.value == null ? "⊥" : op.value));
                }
            }
        }
        return res;
    }
}

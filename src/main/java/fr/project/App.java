package fr.project;

import akka.actor.*;
import akka.event.Logging;
import akka.event.LoggingAdapter;

public class App {
    static class Process extends AbstractActor {
        private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);
        @Override
        public Receive createReceive() {
            return receiveBuilder()
                .match(String.class, m -> log.info("got: {}", m))
                .build();
        }
    }

    public static void main(String[] args) throws Exception {
        ActorSystem system = ActorSystem.create("test");
        ActorRef p = system.actorOf(Props.create(Process.class), "p0");
        p.tell("hello akka", ActorRef.noSender());
        Thread.sleep(500);
        system.terminate();
    }
}

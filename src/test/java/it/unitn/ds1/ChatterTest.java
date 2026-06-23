package it.unitn.ds1;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import akka.testkit.javadsl.TestKit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

public class ChatterTest {

    static ActorSystem system;

    @BeforeAll
    static void setup() {
        system = ActorSystem.create("test-system");
    }

    @AfterAll
    static void teardown() {
        system.terminate();
    }
    
    @Test
    void dummyTest() {
        System.out.println(system.name());
    }

    @Test
    void testKitCreationTest() {
        new TestKit(system) {{
            System.out.println("Probe created");
        }};
    }

    @Test
    void createChatterTest() {
        ActorRef chatter = system.actorOf(Chatter.props(0, "ping"));
        System.out.println(chatter.path().name());
    }

    @Test
    void causalDeliveryTest() throws Exception {

        new TestKit(system) {{
            ActorRef c0 = system.actorOf(Chatter.props(0, "ping"));
            ActorRef c1 = system.actorOf(Chatter.props(1, "ping"));
            ActorRef l2 = system.actorOf(Chatter.props(2, null));
            ActorRef l3 = system.actorOf(Chatter.props(3, null));

            List<ActorRef> group = Arrays.asList(c0, c1, l2, l3);

            for (ActorRef actor : group) {
                actor.tell(new Chatter.JoinGroupMsg(group), getRef());
            }

            c0.tell(new Chatter.StartChatMsg(), getRef());

            Thread.sleep(2000);

            l2.tell(new Chatter.GetHistoryMsg(), getRef());

            Chatter.HistoryMsg history =
                    expectMsgClass(Chatter.HistoryMsg.class);

            System.out.println(history.history);
        }};
    }

}
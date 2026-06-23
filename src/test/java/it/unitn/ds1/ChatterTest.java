package it.unitn.ds1;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import akka.testkit.javadsl.TestKit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

// import static org.junit.jupiter.api.Assertions.assertEquals;
// import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.HashMap;

import it.unitn.ds1.Chatter.JoinGroupMsg;
import it.unitn.ds1.Chatter.StartChatMsg;
import it.unitn.ds1.Chatter.GetHistoryMsg;
import it.unitn.ds1.Chatter.HistoryMsg;
import it.unitn.ds1.Chatter.ChatMsg;;


public class ChatterTest {

    static ActorSystem system;
    final private static int N_LISTENERS = 2; // number of listening actors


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

    @RepeatedTest(10)
    void causalDeliveryTest() throws Exception {
        system = ActorSystem.create("test-system");
        new TestKit(system) {{
            Chatter.DisablePrinting();

            // -----------------------------
            // 1. Build group dynamically
            // -----------------------------
            List<ActorRef> group = new ArrayList<>();
            int id = 0;

            // the first two peers will be participating in a conversation
            group.add(system.actorOf(Chatter.props(id++, "a"), "chatter0")); 
            group.add(system.actorOf(Chatter.props(id++, "a"), "chatter1"));

            // the rest are silent listeners: they have no topics to discuss
            for (int i=0; i<N_LISTENERS; i++) {
                group.add(system.actorOf(Chatter.props(id++, null), "listener" + i));
            }

            // -----------------------------
            // 2. Join group
            // -----------------------------
            for (ActorRef actor : group) {
                actor.tell(new JoinGroupMsg(group), getRef());
            }

            // -----------------------------
            // 3. Start protocol
            // -----------------------------
            group.get(0).tell(new StartChatMsg(), getRef());

            //Wait till it reaches the end
            Thread.sleep(2000);

            // -----------------------------
            // 4. Collect histories
            // -----------------------------
            Map<ActorRef, List<ChatMsg>> histories = new HashMap<>();

            for (ActorRef actor : group) {

                actor.tell(new GetHistoryMsg(), getRef());

                HistoryMsg msg =
                        expectMsgClass(HistoryMsg.class);

                histories.put(actor, msg.history);
            }

            // -----------------------------
            // 5. Flatten all messages
            // -----------------------------
            List<ChatMsg> allMessages = new ArrayList<>();

            for (List<ChatMsg> h : histories.values()) {
                allMessages.addAll(h);
            }

            // -----------------------------
            // 6. Causal order check
            // -----------------------------
            for (int i = 0; i < allMessages.size(); i++) {
                for (int j = 0; j < allMessages.size(); j++) {

                    if (i == j) continue;

                    ChatMsg a = allMessages.get(i);
                    ChatMsg b = allMessages.get(j);

                    if (happensBefore(a.vc, b.vc)) {

                        int posA = indexOf(allMessages, a);
                        int posB = indexOf(allMessages, b);

                        // causal constraint
                        assertTrue(posA < posB,
                                "Causal violation: " + a + " should be before " + b);
                    }
                }
            }
    
            
        }};
        system.terminate();
    }


    private boolean happensBefore(int[] a, int[] b) {

        boolean strictlyLess = false;

        for (int i = 0; i < a.length; i++) {

            if (a[i] > b[i]) {
                return false;
            }

            if (a[i] < b[i]) {
                strictlyLess = true;
            }
        }

        return strictlyLess;
    }


    private int indexOf(List<ChatMsg> list, ChatMsg m) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i) == m) return i;
        }
        return -1;
    }

}
package it.unitn.ds1;
import akka.actor.ActorRef;
import akka.actor.AbstractActor;
import java.util.Random;
import java.io.Serializable;
import akka.actor.Props;
// import it.unitn.ds1.Chatter.ChatMsg;

import java.util.List;
import java.util.ArrayList;
import java.lang.Thread;
import java.lang.InterruptedException;
import java.util.Collections;

class Chatter extends AbstractActor {
  
  // number of chat messages to send
  final static int N_MESSAGES = 5;

  ////// DEBUG ///////
  public static boolean ChatterPrintOnSend = false;
  public static boolean ChatterPrintOnRecv = false;
  public static boolean LinstenerPrintOnRecv = true;

  public static void DisablePrinting(){
    ChatterPrintOnRecv = false;
    ChatterPrintOnSend = false;
    LinstenerPrintOnRecv = false;
  }

  private Random rnd = new Random();
  private List<ActorRef> group; // the list of peers (the multicast group)
  private int sendCount = 0;    // number of sent messages
  private int recvCount = 0;    // number of sent messages
  private String myTopic;       // The topic I am interested in, null if no topic
  private final int id;         // ID of the current actor
  private int[] vc;             // the local vector clock

  // a buffer storing all received chat messages
  private List<ChatMsg> chatHistory = new ArrayList<>();
  // private StringBuffer chatHistory = new StringBuffer();  


  //Provide a buffer for out-of-order messages
  private List<ChatMsg> buffer = new ArrayList<>();

  /* -- Message types ------------------------------------------------------- */
  
  // Start message that informs every chat participant about its peers
  public static class JoinGroupMsg implements Serializable {
    private final List<ActorRef> group; // list of group members
    public JoinGroupMsg(List<ActorRef> group) {
      this.group = Collections.unmodifiableList(new ArrayList<>(group));
    }
  }

  // A message requesting the peer to start a discussion on his topic
  public static class StartChatMsg implements Serializable {}

  // Chat message
  public static class ChatMsg implements Serializable {
    public final String topic;   // "topic" of the conversation
    public final int n;          // the number of the reply in the current topic
    public final int senderId;   // the ID of the message sender
    public final int[] vc;       // vector clock

    public ChatMsg(String topic, int n, int senderId, int[] vc) {
      this.topic = topic;
      this.n = n;
      this.senderId = senderId;
      this.vc = new int[vc.length];
      for (int i=0; i<vc.length; i++) this.vc[i] = vc[i];
    }
    
    @Override
    public String toString(){
      String vcStr = "[";
      for(int i = 0; i < vc.length; ++i){
        vcStr = i != 0 ? vcStr + "," + vc[i] : vcStr + vc[i];
      }
      vcStr += "]";
      return "(" + topic + n + vcStr + ")";
    }
  }

  // A message requesting to print the chat history
  public static class PrintHistoryMsg implements Serializable {}

  // A message for passing the history
  public static class GetHistoryMsg implements Serializable {}

  // History message
  public static class HistoryMsg implements Serializable {
    public final List<ChatMsg> history;

    public HistoryMsg(List<ChatMsg> history) {
        this.history = new ArrayList<>(history);
    }
  }

  /* -- Actor constructor --------------------------------------------------- */

  public Chatter(int id, String topic) {
    this.id = id;
    this.myTopic = topic;
  }

  static public Props props(int id, String topic) {
    return Props.create(Chatter.class, () -> new Chatter(id, topic));
  }

  /* -- Actor behaviour ----------------------------------------------------- */

  private void sendChatMsg(String topic, int n) {
    sendCount++;

    // Update vector clock
    vc[id]++;

    // generate chat message
    ChatMsg m = new ChatMsg(topic, n, this.id, this.vc);
    if(ChatterPrintOnSend){
      System.out.printf("Chatter %02d sended the message %02d on topic %s\n", this.id, n, topic);
    } 

    // send to peers and append to log
    if(myTopic != null){
      multicast(m);
      // buffer.add(m);
      appendToHistory(m);
    }
  }

  private void multicast(Serializable m) {
    // randomly arrange peers
    List<ActorRef> shuffledGroup = new ArrayList<>(group);
    Collections.shuffle(shuffledGroup);
    // multicast to all peers in the group (do not send any message to self)
    for (ActorRef p: shuffledGroup) {
      if (!p.equals(getSelf())) {
        p.tell(m, getSelf());
        // simulate network delays using sleep
        try { Thread.sleep(rnd.nextInt(10)); } 
        catch (InterruptedException e) { e.printStackTrace(); }
      }
    }
  }

  /*
  private void multicast(Serializable m) {
    for (ActorRef p: group) {
      if (!p.equals(getSelf()))
      p.tell(m, getSelf());
    }
  }
  */

  // Here we define the mapping between the received message types
  // and our actor methods
  @Override
  public Receive createReceive() {
    return receiveBuilder()
      .match(JoinGroupMsg.class,    this::onJoinGroupMsg)
      .match(StartChatMsg.class,    this::onStartChatMsg)
      .match(ChatMsg.class,         this::onChatMsg)
      .match(PrintHistoryMsg.class, this::printHistory)
      .match(GetHistoryMsg.class,   this::onGetHistoryMsg)
      .build();
  }

  private void onJoinGroupMsg(JoinGroupMsg msg) {
    this.group = msg.group;
    // create the vector clock
    this.vc = new int[this.group.size()];
    System.out.printf("%s: joining a group of %d peers with ID %02d\n", 
        getSelf().path().name(), this.group.size(), this.id);
  }

  private void onStartChatMsg(StartChatMsg msg) {
    // start topic with message 0
    sendChatMsg(myTopic, 0);
  }

  private void onChatMsg(ChatMsg msg) {
    // 4: deliver only if the message is in-order
    // 4 hint: once a message is delivered, update the vector clock...
    if(myTopic != null && ChatterPrintOnRecv){
      System.out.printf("Chatter %02d recieved from Actor %02d the message %02d on topic %s\n", this.id, msg.senderId, msg.n, msg.topic);
    }else if(myTopic == null && LinstenerPrintOnRecv){
      System.out.printf("Listener %02d recieved from Actor %02d the message %02d on topic %s\n", this.id, msg.senderId, msg.n, msg.topic);
    }
    buffer.add(msg);
    ChatMsg tmp;
    do {
      tmp = getDeliverableMsg();
      if(tmp != null){
        for (int i = 0; i < this.vc.length; ++i){
          vc[i] = msg.vc[i] > vc[i] ? msg.vc[i] : vc[i];
        }
        deliver(tmp);
      }
    }while (tmp != null);
    recvCount++;
    // if(sendCount < N_MESSAGES && this.myTopic != null){
    //   sendChatMsg(msg.topic, msg.n + 1);
    // }
  }

  /**
   * Compares two vector clocks
   * @param v1 first vector
   * @param v2 second vector
   * @return -1 if v1 < v1, 0 if v1 = v2, 1 if v1 > v2, 2 on error
   */
  private int vectorCompare(int[] v1, int[] v2){
    boolean isEqual = true;
    int res = 1;
    if (v1.length != v2.length){
      return 2;
    }
    for (int i = 0; i < v1.length; ++i){
      if(v1 != v2){
        isEqual = false;
      }
      if(v1[i] <= v2[i]){
        res = -1;
      }
    }
    if(isEqual){
      return 0;
    }else {
      return res;
    }
  }

  boolean isDeliverable(ChatMsg msg){
    boolean canDeliver = true;
    for (ChatMsg m : buffer){
      if(vectorCompare(msg.vc, m.vc) <= 0){
        canDeliver = false;
      }
    }
    return canDeliver;
  }

  ChatMsg getDeliverableMsg(){
    for (ChatMsg msg : buffer){
      if (isDeliverable(msg) == true){
        buffer.remove(msg);
        return msg;
      }
    }
    return null;
  }

  private void deliver(ChatMsg m) {

    // our "chat application" appends all the received messages to the
    // chatHistory and replies if the topic of the message is interesting
    appendToHistory(m);

    // if the message is on my topic and I still have something to say...
    if (m.topic.equals(myTopic) && sendCount < N_MESSAGES) {

      // reply to the received message with an incremented value and the same topic
      sendChatMsg(m.topic, m.n+1);  
    }
  }

  private void appendToHistory(ChatMsg m) {
    chatHistory.add(m);
  }

  private void printHistory(PrintHistoryMsg msg) {
    System.out.printf("%02d | Recv: %02d | History: %s | %s\n", this.id, recvCount, chatHistory, buffer);
  }

  private void onGetHistoryMsg(GetHistoryMsg msg) {
    getSender().tell(
        new HistoryMsg(chatHistory),
        getSelf()
    );
  }
}

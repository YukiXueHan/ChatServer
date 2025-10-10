package com.chatflow.client.part2;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.Random;
import java.util.concurrent.BlockingQueue;

/**
 * MessageGenerator
 * ---------------------------
 * A single thread responsible for generating all messages for the client.
 * Features:
 * - Generates random messages (TEXT / JOIN / LEAVE)
 * - Assigns random userId, username, roomId
 * - Pushes JSON strings into a shared BlockingQueue
 * - Records phase start time for duration tracking
 * - Logs progress every 50k messages
 */
public class MessageGenerator implements Runnable {

  private final BlockingQueue<String> queue;
  private final int totalMessages;
  private final int roomCount;
  private final ObjectMapper objectMapper = new ObjectMapper();
  private final Random random = new Random();

  private Instant startTime;

  // Pool of 50 predefined messages
  private static final String[] MESSAGE_POOL = {
      "Hello everyone!", "Good morning!", "How's it going?", "This chat is fast!",
      "Let's test throughput.", "Latency looks good.", "Did anyone deploy on AWS yet?",
      "Great teamwork!", "System seems stable.", "Message delivery confirmed.",
      "Let's scale this up.", "Threading works perfectly.", "Java WebSocket FTW!",
      "Keep the messages flowing!", "What's your latency average?", "I love distributed systems!",
      "Who's monitoring EC2 logs?", "Time for performance charts!", "99th percentile is improving.",
      "Final test run!", "Testing chat rooms", "Ping-pong message", "Simulating user joins",
      "User leaves chat", "Message type TEXT", "Message type JOIN", "Message type LEAVE",
      "Server response OK", "Check server timestamp", "Distributed message test",
      "High concurrency test", "Random user message", "AWS EC2 deployed", "Latency metrics",
      "Throughput calculation", "Performance charts", "Load testing in progress",
      "Simulate chat clients", "Multi-threaded sending", "Persistent connection test",
      "JSON validation", "Error handling test", "Message queue works", "Metrics CSV logging",
      "Warm-up phase done", "Main load phase", "Final run complete", "Success/failure metrics",
      "End-to-end chat simulation"
  };

  public MessageGenerator(BlockingQueue<String> queue, int totalMessages, int roomCount) {
    this.queue = queue;
    this.totalMessages = totalMessages;
    this.roomCount = roomCount;
  }

  @Override
  public void run() {
    startTime = Instant.now();
    System.out.println("MessageGenerator started, generating " + totalMessages + " messages...");

    try {
      for (int i = 0; i < totalMessages; i++) {

        int userId = 1 + random.nextInt(100_000);
        String username = "user" + userId;
        int roomId = 1 + random.nextInt(roomCount);
        String message = MESSAGE_POOL[random.nextInt(MESSAGE_POOL.length)];

        // 90% TEXT, 5% JOIN, 5% LEAVE
        String messageType;
        int r = random.nextInt(100);
        if (r < 90) messageType = "TEXT";
        else if (r < 95) messageType = "JOIN";
        else messageType = "LEAVE";

        // Construct JSON object
        ObjectNode json = objectMapper.createObjectNode();
        json.put("userId", String.valueOf(userId));
        json.put("username", username);
        json.put("message", message);
        json.put("timestamp", Instant.now().toString());
        json.put("messageType", messageType);
        json.put("roomId", roomId);

        // Convert to JSON string and put into queue
        queue.put(objectMapper.writeValueAsString(json));

        // Log progress every 50k messages
        if (i > 0 && i % 50_000 == 0) {
          System.out.printf("Generated %d/%d messages%n", i, totalMessages);
        }
      }

      System.out.println("MessageGenerator finished. Total messages: " + totalMessages);

    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}

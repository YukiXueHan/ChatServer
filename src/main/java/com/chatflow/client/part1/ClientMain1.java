package com.chatflow.client.part1;

import java.io.FileInputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;

/**
 * ClientMain1 (Part 1)
 * ----------------------------------------
 * Basic load-testing client for ChatFlow.
 *
 * Features:
 *  - Warm-up and Main phases
 *  - Thread-safe counters for sent/success/fail
 *  - No latency measurement or CSV analysis
 */
public class ClientMain1 {

  private static String SERVER_URL;
  private static int WARMUP_THREADS;
  private static int WARMUP_MESSAGES_PER_THREAD;
  private static int TOTAL_MESSAGES;
  private static int ROOM_COUNT;
  private static int MAIN_THREADS;
  public static volatile boolean GENERATOR_DONE = false;

  private static final BlockingQueue<String> messageQueue = new LinkedBlockingQueue<>();

  public static void main(String[] args) throws Exception {
    loadConfig();

    System.out.println("ChatFlow Client Starting...");
    System.out.println("Server URL: " + SERVER_URL);

    // Warm-up Phase
    int warmupMessages = WARMUP_THREADS * WARMUP_MESSAGES_PER_THREAD;
    runPhase("Warmup", WARMUP_THREADS, warmupMessages);

    // Main Phase
    int mainMessages = TOTAL_MESSAGES - warmupMessages;
    runPhase("Main", MAIN_THREADS, mainMessages);

    System.out.println("\n✅ All Phases Complete!");
  }

  /** Load parameters from config.properties */
  private static void loadConfig() throws IOException {
    Properties props = new Properties();
    try (FileInputStream fis = new FileInputStream("src/main/resources/config.properties")) {
      props.load(fis);
    }

    SERVER_URL = props.getProperty("server.url");
    WARMUP_THREADS = Integer.parseInt(props.getProperty("warmup.threads"));
    WARMUP_MESSAGES_PER_THREAD = Integer.parseInt(props.getProperty("warmup.messagesPerThread"));
    TOTAL_MESSAGES = Integer.parseInt(props.getProperty("total.messages"));
    ROOM_COUNT = Integer.parseInt(props.getProperty("room.count"));
    MAIN_THREADS = Integer.parseInt(props.getProperty("main.threads"));
  }

  /** Run one load-testing phase */
  private static void runPhase(String label, int threadCount, int totalMessages) throws Exception {
    System.out.printf("%n[%s] Starting Phase (%d threads × messages=%d)%n",
        label, threadCount, totalMessages);

    // Reset counters for the phase
    SenderThread.successCount.set(0);
    SenderThread.failCount.set(0);
    SenderThread.sentCount.set(0);

    // Generate all messages in advance
    MessageGenerator generator = new MessageGenerator(messageQueue, totalMessages, ROOM_COUNT);
    Thread generatorThread = new Thread(generator, "MessageGenerator-" + label);
    ClientMain1.GENERATOR_DONE = false;
    generatorThread.start();

    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    List<Future<?>> futures = new ArrayList<>();

    Instant start = Instant.now();

    for (int i = 0; i < threadCount; i++) {
      int roomId = (i % ROOM_COUNT) + 1;
      futures.add(executor.submit(new SenderThread(messageQueue, SERVER_URL, roomId)));
    }

    // Wait for generator and senders to finish
    generatorThread.join();
    ClientMain1.GENERATOR_DONE = true;
    for (Future<?> f : futures) f.get();
    executor.shutdown();

    Instant end = Instant.now();
    long durationMs = Duration.between(start, end).toMillis();
    double throughput = SenderThread.sentCount.get() / (durationMs / 1000.0);

    System.out.printf("[%s] COMPLETED%n", label);
    System.out.printf("[%s] Duration: %d ms%n", label, durationMs);
    System.out.printf("[%s] Sent: %d%n", label, SenderThread.sentCount.get());
    System.out.printf("[%s] Success: %d%n", label, SenderThread.successCount.get());
    System.out.printf("[%s] Failed: %d%n", label, SenderThread.failCount.get());
    System.out.printf("[%s] Throughput: %.2f msg/s%n", label, throughput);

    if (SenderThread.sentCount.get() != SenderThread.successCount.get() + SenderThread.failCount.get()) {
      System.out.printf("Mismatch detected: Sent=%d, Success=%d, Failed=%d%n",
          SenderThread.sentCount.get(), SenderThread.successCount.get(), SenderThread.failCount.get());
    }
  }
}

package com.chatflow.client.part2;

import java.io.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

/**
 * ClientMain
 * ----------------------------------------
 * Multithreaded ChatFlow client controller.
 * Features:
 *  - Warm-up and Main phases
 *  - Thread-safe counters for sent/success/fail
 *  - Analyzes only successful (OK) messages from CSV
 *  - Prints latency percentiles and throughput summary
 */
public class ClientMain2 {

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

    // Warmup Phase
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

    // reset counters for the phase
    SenderThread.successCount.set(0);
    SenderThread.failCount.set(0);
    SenderThread.sentCount.set(0);

    // generate all messages in advance
    MessageGenerator generator = new MessageGenerator(messageQueue, totalMessages, ROOM_COUNT);
    Thread generatorThread = new Thread(generator, "MessageGenerator-" + label);
    // reset flag BEFORE starting threads
    ClientMain2.GENERATOR_DONE = false;
    generatorThread.start();

    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    List<Future<?>> futures = new ArrayList<>();

    Instant start = Instant.now();

    for (int i = 0; i < threadCount; i++) {
      int roomId = (i % ROOM_COUNT) + 1;
      futures.add(executor.submit(new SenderThread(messageQueue, SERVER_URL, roomId)));
    }

    // wait for all
    generatorThread.join();
    // mark done so senders can exit when queue drained
    ClientMain2.GENERATOR_DONE = true;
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

    analyzeResults(label, durationMs);
  }

  /** Analyze CSVs: latency, throughput per room, and message type distribution */
  private static void analyzeResults(String label, long durationMs) {
    System.out.println("\n[" + label + "] Analyzing Results...");

    List<Long> latencies = new ArrayList<>();
    Map<Integer, Integer> roomCount = new HashMap<>();
    Map<String, Integer> messageTypeCount = new HashMap<>();

    File dir = new File("results");
    File[] csvFiles = dir.listFiles((d, n) -> n.endsWith(".csv"));
    if (csvFiles == null) {
      System.out.println("No CSV files found.");
      return;
    }

    for (File f : csvFiles) {
      try (BufferedReader br = new BufferedReader(new FileReader(f))) {
        String line = br.readLine(); // skip header
        while ((line = br.readLine()) != null) {
          String[] parts = line.split(",");
          if (parts.length < 5) continue;

          try {
            long latency = Long.parseLong(parts[2]);
            String status = parts[3];
            int roomId = Integer.parseInt(parts[4]);
            String type = parts[1];

            // Only count successful ("OK") messages
            if (!"OK".equals(status)) continue;

            latencies.add(latency);
            roomCount.merge(roomId, 1, Integer::sum);
            messageTypeCount.merge(type, 1, Integer::sum);

          } catch (NumberFormatException ignore) {}
        }
      } catch (IOException e) {
        e.printStackTrace();
      }
    }

    if (latencies.isEmpty()) {
      System.out.println("No valid data found.");
      return;
    }

    Collections.sort(latencies);
    long min = latencies.get(0);
    long max = latencies.get(latencies.size() - 1);
    double mean = latencies.stream().mapToLong(Long::longValue).average().orElse(0);
    long median = latencies.get(latencies.size() / 2);
    long p95 = latencies.get((int) (latencies.size() * 0.95));
    long p99 = latencies.get((int) (latencies.size() * 0.99));

    System.out.println("----- Latency Statistics -----");
    System.out.printf("Mean: %.2f ms%n", mean);
    System.out.printf("Median: %d ms%n", median);
    System.out.printf("95th %%: %d ms%n", p95);
    System.out.printf("99th %%: %d ms%n", p99);
    System.out.printf("Min: %d ms%n", min);
    System.out.printf("Max: %d ms%n", max);

    System.out.println("\n----- Throughput per Room -----");
    roomCount.forEach((room, count) -> {
      double perRoomThroughput = count / (durationMs / 1000.0);
      System.out.printf("Room %d: %.2f msg/s%n", room, perRoomThroughput);
    });

    System.out.println("\n----- Message Type Distribution -----");
    messageTypeCount.forEach((type, count) ->
        System.out.printf("%s: %d%n", type, count));
  }
}

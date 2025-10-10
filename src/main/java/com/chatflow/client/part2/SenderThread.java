package com.chatflow.client.part2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * SenderThread - updated (fix race & double-counting)
 * - Uses a per-thread unique msgId (UUID prefixed) and stores send timestamp in `pending`.
 * - onMessage will only count success/fail if it successfully removes the corresponding pending entry.
 * - Periodically removes expired pending entries using an atomic remove(key,value) and counts them as failures.
 * - After sending completes, waits up to TIMEOUT_SECONDS for remaining echoes, then marks leftovers failed (once).
 * - Writes CSV only for successful messages (status=OK).
 */
public class SenderThread implements Runnable {

  private static final int TIMEOUT_SECONDS = 10;           // ack timeout
  private static final int POLL_MS = 200;                 // queue poll timeout
  private static final String CSV_HEADER = "timestamp,messageType,latency,statusCode,roomId";
  private static final Object HEADER_LOCK = new Object();

  private final BlockingQueue<String> queue;
  private final String serverUrl;
  private final int roomId;
  private final String csvFile;
  private final ObjectMapper objectMapper = new ObjectMapper();

  // Shared counters across threads (per-phase reset in ClientMain)
  public static final AtomicInteger sentCount = new AtomicInteger();
  public static final AtomicInteger successCount = new AtomicInteger();
  public static final AtomicInteger failCount = new AtomicInteger();

  // pending map: msgId -> sendTime
  private final ConcurrentHashMap<String, Instant> pending = new ConcurrentHashMap<>();

  public SenderThread(BlockingQueue<String> queue, String serverUrl, int roomId) {
    this.queue = queue;
    this.serverUrl = serverUrl;
    this.roomId = roomId;
    this.csvFile = "results/metrics_room_" + roomId + ".csv";
  }

  @Override
  public void run() {
    try {
      File dir = new File("results");
      if (!dir.exists()) dir.mkdirs();

      File file = new File(csvFile);
      boolean writeHeader = false;
      synchronized (HEADER_LOCK) {
        if (!file.exists()) {
          writeHeader = true;
        }
      }
      try (PrintWriter pw = new PrintWriter(new FileWriter(csvFile, true))) {
        if (writeHeader) {
          pw.println(CSV_HEADER);
          pw.flush();
        }

        final WebSocketClient client = new WebSocketClient(new URI(serverUrl + roomId)) {
          @Override
          public void onOpen(ServerHandshake handshake) {
            System.out.println("Connected to room " + roomId);
          }

          @Override
          public void onMessage(String message) {
            try {
              JsonNode node = objectMapper.readTree(message);
              // status is top-level
              String status = node.has("status") ? node.get("status").asText() : "UNKNOWN";
              JsonNode received = node.get("received");
              if (received == null) return;

              // msgId is inside the echoed 'received' object
              String msgId = received.has("msgId") ? received.get("msgId").asText() : null;
              if (msgId == null) {
                // no msgId → cannot correlate, ignore (do not double count)
                return;
              }

              // Attempt to remove pending entry atomically and get sendTime
              Instant sendTime = pending.remove(msgId);
              if (sendTime == null) {
                // already timed out and removed by cleanup OR unknown id -> ignore (no double-count)
                return;
              }

              if (!"OK".equals(status)) {
                failCount.incrementAndGet();
                return;
              }

              // success path: compute latency from stored sendTime
              long latencyMs = Duration.between(sendTime, Instant.now()).toMillis();
              String type = received.has("messageType") ? received.get("messageType").asText() : "UNKNOWN";

              // write only successful messages to CSV
              pw.printf("%s,%s,%d,%s,%d%n", Instant.now().toString(), type, latencyMs, "OK", roomId);
              pw.flush();

              successCount.incrementAndGet();

            } catch (Exception e) {
              try {
                JsonNode node = objectMapper.readTree(message);
                JsonNode received = node.get("received");
                if (received != null && received.has("msgId")) {
                  String msgId = received.get("msgId").asText();
                  if (pending.remove(msgId) != null) {
                    failCount.incrementAndGet();
                  }
                }
              } catch (Exception ignore) {}
            }
          }

          @Override
          public void onClose(int code, String reason, boolean remote) {
            System.out.printf("Connection closed for room %d (%s)%n", roomId, reason);
          }

          @Override
          public void onError(Exception ex) {
            System.err.printf("Error in room %d: %s%n", roomId, ex.getMessage());
          }
        };

        client.connectBlocking();

        // Local per-thread sequence to build reasonably unique msgId (roomId + uuid)
        // (UUID avoids collisions under heavy concurrency)
        while (true) {
          // poll with timeout so we can exit when generator finished
          String raw = queue.poll(POLL_MS, TimeUnit.MILLISECONDS);

          // If no message received this poll interval:
          if (raw == null) {
            // If generator finished and queue is empty -> exit loop
            if (ClientMain2.GENERATOR_DONE && queue.isEmpty()) break;
            else continue;
          }

          // Build msgId and attach to JSON
          JsonNode json = objectMapper.readTree(raw);
          String msgId = roomId + "-" + UUID.randomUUID().toString();
          if (json.isObject()) {
            ((ObjectNode) json).put("msgId", msgId);
          }
          String updated = objectMapper.writeValueAsString(json);

          // mark pending BEFORE attempting to send
          pending.put(msgId, Instant.now());
          sentCount.incrementAndGet();

          // send with retries
          boolean sent = false;
          int retries = 0;
          while (!sent && retries < 5) {
            try {
              client.send(updated);
              sent = true;
            } catch (Exception e) {
              retries++;
              long backoff = (long) Math.pow(2, retries) * 100L;
              System.err.printf("Retry %d sending msg in room %d%n", retries, roomId);
              Thread.sleep(backoff);
            }
          }

          if (!sent) {
            // remove pending (if still present) and count as failed
            if (pending.remove(msgId) != null) {
              failCount.incrementAndGet();
            }
          }

          // Periodic cleanup: remove expired pending entries (timeout)
          // Remove only when remove(key,value) succeeds to avoid race double-count
          Instant now = Instant.now();
          for (Map.Entry<String, Instant> e : pending.entrySet()) {
            Instant t = e.getValue();
            if (now.minusSeconds(TIMEOUT_SECONDS).isAfter(t)) {
              // atomic remove: remove only if value unchanged
              if (pending.remove(e.getKey(), t)) {
                failCount.incrementAndGet();
              }
            }
          }

          // small throttle
          Thread.sleep(1);
        } // end main sending loop

        // AFTER sending loop: give the server a short grace period for late echoes
        final long graceMs = TIMEOUT_SECONDS * 1000L;
        long waitUntil = System.currentTimeMillis() + graceMs;
        while (!pending.isEmpty() && System.currentTimeMillis() < waitUntil) {
          // attempt to clear expired ones during wait too
          Instant now2 = Instant.now();
          for (Map.Entry<String, Instant> e : pending.entrySet()) {
            Instant t = e.getValue();
            if (now2.minusSeconds(TIMEOUT_SECONDS).isAfter(t)) {
              if (pending.remove(e.getKey(), t)) {
                failCount.incrementAndGet();
              }
            }
          }
          Thread.sleep(100);
        }

        // Final cleanup: any remaining pending entries are considered failed (remove them once)
        if (!pending.isEmpty()) {
          int removed = 0;
          Iterator<Map.Entry<String, Instant>> it = pending.entrySet().iterator();
          while (it.hasNext()) {
            Map.Entry<String, Instant> e = it.next();
            if (pending.remove(e.getKey(), e.getValue())) removed++;
          }
          if (removed > 0) failCount.addAndGet(removed);
          pending.clear();
        }

        client.closeBlocking();
      } // try-with-resources pw

      // room summary (note counters are global across threads; you can print per-room if wanted)
      System.out.printf("Room %d finished. Sent=%d, Success=%d, Failed=%d%n",
          roomId, sentCount.get(), successCount.get(), failCount.get());

    } catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
    } catch (Exception ex) {
      ex.printStackTrace();
    }
  }
}

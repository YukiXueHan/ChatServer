package com.chatflow.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * ChatWebSocketServer
 * ---------------------------
 * Multi-room WebSocket chat server.
 * Validates JSON messages and echoes back with status and server timestamp.
 */
public class ChatWebSocketServer extends WebSocketServer {

  private final ObjectMapper mapper = new ObjectMapper();
  private final ConcurrentMap<String, Set<WebSocket>> rooms = new ConcurrentHashMap<>();

  public ChatWebSocketServer(InetSocketAddress address) {
    super(address);
  }

  @Override
  public void onOpen(WebSocket conn, ClientHandshake handshake) {
    String path = handshake.getResourceDescriptor(); // e.g., /chat/1
    String roomId = parseRoomId(path);

    if (roomId == null) {
      sendError(conn, "Invalid roomId in URL");
      conn.close();
      return;
    }

    rooms.computeIfAbsent(roomId, k -> ConcurrentHashMap.newKeySet()).add(conn);
    conn.setAttachment(roomId);
    System.out.println("New connection joined room " + roomId);
  }

  @Override
  public void onMessage(WebSocket conn, String message) {
    try {
      JsonNode node = mapper.readTree(message);
      List<String> errors = validateMessage(node);

      ObjectNode response = mapper.createObjectNode();
      response.set("received", node);
      response.put("serverTimestamp", Instant.now().toString());

      if (errors.isEmpty()) {
        response.put("status", "OK");
      } else {
        response.put("status", "ERROR");
        response.put("error", String.join("; ", errors));
      }

      conn.send(mapper.writeValueAsString(response));
    } catch (Exception e) {
      sendError(conn, "Invalid JSON: " + e.getMessage());
    }
  }

  @Override
  public void onClose(WebSocket conn, int code, String reason, boolean remote) {
    String roomId = conn.getAttachment();
    if (roomId != null && rooms.containsKey(roomId)) {
      rooms.get(roomId).remove(conn);
    }
    System.out.println("Connection closed from room " + roomId);
  }

  @Override
  public void onError(WebSocket conn, Exception ex) {
    ex.printStackTrace();
  }

  @Override
  public void onStart() {
    System.out.println("ChatWebSocketServer started successfully.");
  }

  // ---------------- Helper Methods ----------------

  private List<String> validateMessage(JsonNode node) {
    List<String> errors = new ArrayList<>();

    // userId
    if (!node.has("userId") || !node.get("userId").isTextual()) {
      errors.add("Missing or invalid userId");
    } else {
      try {
        int userId = Integer.parseInt(node.get("userId").asText());
        if (userId < 1 || userId > 100000) errors.add("userId out of range");
      } catch (NumberFormatException e) {
        errors.add("userId not a number");
      }
    }

    // username
    if (!node.has("username") || !node.get("username").isTextual()) {
      errors.add("Missing or invalid username");
    } else {
      String username = node.get("username").asText();
      if (!username.matches("[a-zA-Z0-9]{3,20}"))
        errors.add("username invalid length or chars");
    }

    // message
    if (!node.has("message") || !node.get("message").isTextual()) {
      errors.add("Missing or invalid message");
    } else {
      String msg = node.get("message").asText();
      if (msg.length() < 1 || msg.length() > 500)
        errors.add("message length invalid");
    }

    // timestamp
    if (!node.has("timestamp") || !node.get("timestamp").isTextual()) {
      errors.add("Missing or invalid timestamp");
    } else {
      try {
        Instant.parse(node.get("timestamp").asText());
      } catch (DateTimeParseException e) {
        errors.add("timestamp not ISO-8601");
      }
    }

    // messageType
    if (!node.has("messageType") || !node.get("messageType").isTextual()) {
      errors.add("Missing or invalid messageType");
    } else {
      String type = node.get("messageType").asText();
      if (!type.equals("TEXT") && !type.equals("JOIN") && !type.equals("LEAVE")) {
        errors.add("Invalid messageType");
      }
    }

    return errors;
  }

  private String parseRoomId(String path) {
    if (path == null || !path.startsWith("/chat/")) return null;
    return path.substring("/chat/".length());
  }

  private void sendError(WebSocket conn, String msg) {
    try {
      ObjectNode err = mapper.createObjectNode();
      err.put("status", "ERROR");
      err.put("error", msg);
      conn.send(mapper.writeValueAsString(err));
    } catch (Exception e) {
      e.printStackTrace();
    }
  }

  // ---------------- Main Method ----------------

  public static void main(String[] args) throws Exception {
    ChatWebSocketServer server = new ChatWebSocketServer(new InetSocketAddress(8080));
    server.start();
    System.out.println("WebSocket Server started on port 8080");

    // Health check HTTP endpoint
    HttpServer health = HttpServer.create(new InetSocketAddress(8081), 0);
    health.createContext("/health", exchange -> {
      byte[] resp = "OK".getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, resp.length);
      exchange.getResponseBody().write(resp);
      exchange.close();
    });
    health.start();
    System.out.println("Health endpoint available at http://localhost:8081/health");
  }
}

# ChatFlow Load Testing Client

## Overview
This project implements the **ChatFlow performance testing assignment**, containing both **Client Part 1 (Basic Load Testing)** and **Client Part 2 (Performance Analysis)**.  
It evaluates a WebSocket-based chat server under concurrent load.

### Key Features
- Multithreaded WebSocket message sending
- Warm-up and main testing phases
- Configurable concurrency and chat room count
- Throughput and success/failure statistics
- (Part 2) CSV latency logging and percentile analysis

### Configuration (`src/main/resources/config.properties`)

This file defines parameters for load testing.

Example:
```
# Target WebSocket server
server.url=ws://localhost:8080/chat
```

### Environment Requirements
- Java 17+
- Maven or Gradle
- Stable Internet connection
- Running ChatFlow server (the target WebSocket backend)

### Running Instructions using IntelliJ IDEA
#### Starting the Server
- Open the server project in IntelliJ.
- Run 'ChatWebSocketServer.main()'.
- You should see:
```
WebSocket Server started on port 8080
ChatWebSocketServer started successfully.
Health endpoint available at http://localhost:8081/health
```

#### Starting Client — Part 1
- Run 'ClientMain1.main()'.
- Output will appear in the console.

#### Starting Client — Part 2
- Run 'ClientMain2.main()'.
- Output will appear in the console.
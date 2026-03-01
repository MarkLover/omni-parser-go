# OmniParser Engine (Crypto-Arbitrage Edition) 🚀

A distributed, high-performance system for real-time crypto market data collection and streaming built with Go. 

Designed for high-availability, precision, and low-lag order book ingestion from centralized exchanges (starting with Binance) to fuel downstream arbitrage strategies.

## 🏗️ Architecture Overview

The system operates across a **Control Plane** (gRPC/Redis) and a **Data Plane** (Kafka/WebSockets):

1. **Master Node (Orchestrator)** 
   - Manages workers by sending `StartScraping` / `StopScraping` gRPC commands.
   - Monitors worker loads and connection states, tracking them globally in Redis.
2. **Worker Node (Ingestor)**
   - Connects to Exchange WebSockets (e.g. `wss://stream.binance.com:9443/ws/@depth5@100ms`).
   - Parses the JSON stream blazing fast using `bytedance/sonic`.
   - Maintains exact price precision using `string` data types rather than floats.
   - Handles auto-reconnects, ping/pong keep-alives, and graceful shutdown.
   - Streams standardized order book slices to the `market.data.raw` Kafka topic.

### 🛠️ Tech Stack
- **Language**: Go 1.22+
- **Control Plane**: gRPC / Protocol Buffers
- **Data Plane (Streaming)**: Apache Kafka (via `segmentio/kafka-go`)
- **Shared State & Rate Limiting**: Redis (via `redis/go-redis/v9`)
- **Websockets**: `gorilla/websocket`
- **JSON Parsing**: `bytedance/sonic`
- **Infrastructure**: Docker Compose (Kafka, Zookeeper, Redis, AKHQ GUI)

---

## 🚀 Getting Started

### Prerequisites
- [Go 1.22+](https://go.dev/dl/)
- [Docker](https://docs.docker.com/get-docker/) & Docker Compose
- `make` utility

### 1. Start the Infrastructure
Bring up Zookeeper, Kafka, Redis, Prometheus, and AKHQ.
```bash
make compose-up
```

### 2. Download Dependencies & Prep
```bash
make tidy
```
*(Optional) If you modify `api/proto/v1/worker.proto`, generate the grpc code:*
```bash
make proto
```

### 3. Run the System
Open two terminal windows:

**Terminal 1:** Run the Worker Node (listens on `127.0.0.1:50051`)
```bash
make run-worker
```

**Terminal 2:** Run the Master Node
```bash
make run-master
```

### 4. Verify the Data Stream
The master will assign the `BTCUSDT` pair to the worker automatically. The worker will connect to Binance and stream data to Kafka.

1. Open the AKHQ Web Interface: [http://localhost:8080](http://localhost:8080)
2. Go to `Topics` -> Select `market.data.raw`.
3. Click the magnifying glass (`Live Tail`) and watch the `@depth5` order streams arrive in real-time in the standardized JSON format!

## 🛑 Graceful Shutdown
The application handles `SIGTERM` / `SIGINT` context cancellations properly. 
When pressing `Ctrl+C` in the worker terminal, it will:
1. Stop reading from the WebSocket.
2. Send standard WebSocket `CloseMessage` to Binance.
3. Flush all remaining buffered items to the Kafka Producer.
4. Stop the gRPC Server gracefully.

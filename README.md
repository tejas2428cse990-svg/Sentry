#Sentry
# Sentry ⚙️  
*A Distributed Message Broker Built from Scratch in Go*

Sentry is a high-performance, Kafka-inspired **distributed message broker** written in Go.  
It’s built from first principles to understand how real systems behave under **failure, latency, and scale** — without relying on frameworks or managed services.

This project is not a production replacement for Kafka.  
It’s a **systems engineering learning project** focused on protocol design, concurrency, persistence, and fault tolerance.

---

## 🚀 Why Sentry?

Most applications live comfortably behind abstractions.  
Sentry deliberately does not.

I built Sentry to answer questions like:

- What actually happens if a broker crashes mid-write?  
- How do you recover offsets safely after a restart?  
- How do you design a binary wire protocol that evolves over time?  
- How do you persist ordering guarantees under concurrency?  
- How do you prevent slow consumers from collapsing the system?

The goal isn’t features.  
The goal is **systems understanding**.

---

## 🧠 Core Concepts

- Custom TCP-based binary wire protocol  
- Append-only log storage  
- Offset-based message replay  
- Failure-first design  
- Backpressure-aware concurrency  
- Disk durability guarantees  
- Replay-safe crash recovery  

---

## 🏗 Architecture Overview

```text
+-----------+       +-----------+       +-------------------+
| Producer  | --->  |   Sentry  | --->  |   Log Segments    |
|           |       |   Broker  |       |  (Append-Only)   |
+-----------+       +-----------+       +-------------------+
                           |
                           v
                    +--------------+
                    |  Offset Index|
                    +--------------+
                           |
                           v
                    +--------------+
                    |  Consumers   |
                    +--------------+
⚙️ Technical Core
1. Binary Wire Protocol
Custom TCP framing (length-prefixed messages)
Correlation IDs for request/response matching
Varint encoding for compact integers
Partial-read reassembly
Protocol versioning for forward compatibility
2. Concurrency Model
Goroutine-per-connection I/O
Bounded worker pools for request processing
Lock-free fast paths where possible
Mutex-guarded critical sections for offsets and partition state
Backpressure-aware queues
3. Persistence Layer
Append-only segment files
Offset → byte-position index tables
Crash-safe recovery via log replay on startup
Explicit fsync boundaries for durability guarantees
4. Failure-First Design
Write-ahead logging (WAL) semantics
Idempotent appends to prevent duplicate delivery
Durable offset commits
Replay-safe consumer resumption after broker restarts
5. Performance Path (in progress)
Zero-copy reads using sendfile / io.Copy
Memory-mapped segment files (mmap) for hot partitions
Batched I/O for reduced syscall overhead
Flow control for slow consumers

---

## 🛠 Getting Started

### Prerequisites
- Go 1.21+
- Linux / macOS / Windows

### Clone the Repo
```bash
git clone https://github.com/shuv0id/strim.git
cd strim
```

### Run the Broker
```bash
go run ./cmd/broker/main.go -addr :9092 -datadir ./data -id broker-1
```

Expected output:
```
[INFO] ⚙️  Sentry Broker Starting...
[INFO] Data directory ready: ./data
[INFO] Loading log segments from disk...
[INFO] Loaded 3 log segments from disk
[INFO] Recovered offsets up to 10432
[INFO] Broker listening on :9092
[INFO] Ready to accept connections
```

### Run a Sample Producer
```bash
go run ./cmd/producer/main.go -broker localhost:9092 -topic orders -messages 5
```

Expected output:
```
[INFO] 📤 Sentry Producer Starting...
[INFO] Connected to broker at localhost:9092
[INFO] Sent message at offset 10433 | key: order-742 | value: product-18-qty-7
[INFO] Sent message at offset 10434 | key: order-105 | value: product-52-qty-3
...
[INFO] Successfully sent 5 messages
```

### Run a Sample Consumer
```bash
go run ./cmd/consumer/main.go -broker localhost:9092 -topic orders -offset 10433 -messages 5
```

Expected output:
```
[INFO] 📥 Sentry Consumer Starting...
[INFO] Connected to broker
[INFO] Fetched message at offset 10433 | key: order-1000 | value: product-42-qty-1
[INFO] Fetched message at offset 10434 | key: order-1001 | value: product-42-qty-2
...
[INFO] Successfully fetched 5 messages
```

---

## 📚 CLI Reference

See [CLI_DEMO.md](CLI_DEMO.md) for detailed flag documentation and demo scenarios.

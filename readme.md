#                                                                                       Hasi

# Sharded Actor-Based Key-Value Store (Rust)

A high-throughput experimental key-value store written in **Rust + Tokio** using a **sharded actor architecture**.
The system demonstrates how a simple event-driven design can reach **~500K QPS** on commodity hardware using asynchronous message passing and shard-level isolation.

This project focuses on **throughput scalability and concurrency architecture**, not feature completeness.

---

## Overview

The system implements a **shard-per-worker model** where each shard owns its state and processes requests through an asynchronous message queue. Requests are routed deterministically to shards using a hash-based key distribution strategy.

The design avoids shared mutable state between workers and leverages **message passing instead of locking** for concurrency control.

Core properties:

* Actor-style concurrency model
* Lock-free request routing
* Sharded in-memory key-value storage
* Asynchronous TCP request ingestion
* Single-owner data model per shard
* Tokio runtime driven event loops

The result is a lightweight distributed-style architecture within a single process.

---

## Architecture

High-level system topology:

```
                TCP Clients
                     │
                     ▼
             Async TCP Listener
                     │
                     ▼
                Request Router
                     │
         ┌───────────┼───────────┐
         ▼           ▼           ▼
      Shard 0     Shard 1     Shard N
     Worker       Worker      Worker
        │            │           │
        ▼            ▼           ▼
      HashMap      HashMap     HashMap
```

Key architectural principles:

* **Shard-per-worker execution model**
* **Single writer per data partition**
* **Channel-based command dispatch**
* **Request/response decoupling via async primitives**
* **Deterministic shard routing**

Each shard runs an independent event loop and owns its local storage.

---

## Concurrency Model

The system follows an **actor-like execution model**:

* Commands are serialized into a request object
* Requests are dispatched via **Tokio `mpsc` channels**
* Each worker processes requests sequentially
* Data locality is preserved within shards
* No cross-shard locking

This design eliminates shared mutable contention and allows the system to scale with CPU cores.

---

## Networking Layer

The project includes a minimal **TCP transport layer** for request ingestion.

Characteristics:

* Async socket handling using **Tokio TCP**
* Lightweight request parsing
* Non-blocking connection handling
* Backpressure naturally enforced via channel buffers

The network layer acts as a thin ingestion layer before requests enter the shard routing pipeline.

---

## Performance

Observed benchmark results on a local machine:

```
Total operations: 2,000,000
Elapsed time: ~4 seconds
Throughput: ~500,000 ops/sec
```

Performance characteristics:

* Linear scaling with shard count up to CPU core count
* Minimal synchronization overhead
* Constant-time shard routing
* Single ownership data access pattern

Throughput is primarily bounded by:

* channel dispatch overhead
* runtime scheduling
* serialization costs

---

## Scaling Strategy

Throughput increases with shard count until CPU saturation.

Typical configuration:

```
shards ≈ logical CPU cores
```

Each shard effectively acts as an **independent event-driven execution unit**.

Scaling characteristics:

| Shards  | Throughput Trend        |
| ------- | ----------------------- |
| 1       | baseline throughput     |
| N cores | near-linear improvement |

> cores | diminishing returns |

---

## Technology Stack

Core components used in this project:

* **Rust**
* **Tokio runtime**
* **Tokio async channels**
* **HashMap (in-memory store)**
* **OnceLock for global shard registry**
* **Async TCP networking**

Design emphasizes **zero shared-state mutation across shards** and **message-driven execution**.

---


## Future Work


---

## License

MIT

# ChatFlow

ChatFlow is a distributed real-time chat system built with Java 17, Spring Boot, RabbitMQ, and PostgreSQL. It separates WebSocket ingestion, message delivery, persistence, and analytics so that each stage can absorb load and fail independently.

The persistence path processed up to **3,960 messages/second** with **100% of published messages persisted** in 500,000 and 1,000,000 message benchmarks. A 30-minute endurance test persisted **3,123,900 messages** without observed loss or throughput degradation.

> **Benchmark scope:** The persistence benchmarks used a direct RabbitMQ publisher to isolate RabbitMQ → consumer → PostgreSQL performance. They do not represent end-to-end WebSocket throughput. The four-node WebSocket producer tier reached a separate bottleneck described in [Known bottlenecks](#known-bottlenecks).

## Architecture

```mermaid
flowchart LR
    C[WebSocket clients] --> ALB[AWS Application Load Balancer]
    ALB --> P[4 × Spring Boot producers]
    P -->|publisher confirms| EX[RabbitMQ topic exchange]
    EX --> Q[20 durable room queues]

    Q --> CW[5–40 consumer workers]
    CW --> WS[Room WebSocket subscribers]
    CW --> B[Bounded write-behind buffer]

    B --> DW[4 database writers]
    DW -->|1,000-row batches| PG[(PostgreSQL)]

    PG --> MV[5 materialized views]
    MV --> API[Cached analytics REST API]

    RMQ[RabbitMQ Management API] -->|queue depth every 5 s| S[Consumer scaler]
    S --> CW
```

### Message flow

1. Clients connect to `ws://<host>/chat/{roomId}` and send `JOIN`, `TEXT`, and `LEAVE` messages.
2. A producer validates the message and session state, assigns a message ID, and publishes it with a room-specific routing key.
3. RabbitMQ routes the persistent message to one of 20 durable room queues. The producer acknowledges the client only after receiving a broker publisher confirm.
4. A consumer worker receives the message with manual acknowledgements and a prefetch limit of 50.
5. The worker checks for duplicate message IDs, enqueues the message in a bounded in-memory persistence buffer, and broadcasts it to connected room subscribers.
6. Four dedicated database writers drain the buffer and persist messages to PostgreSQL in batches of up to 1,000.
7. Scheduled jobs refresh five PostgreSQL materialized views concurrently every 30 seconds; `/api/metrics` serves the resulting analytics with a 30-second response cache.

## Key design decisions

### Partitioned broker topology

Messages are routed through a durable topic exchange into `room.1`–`room.20`. Per-room queues isolate hot rooms, preserve routing boundaries, and allow consumers to share work through RabbitMQ competing-consumer semantics.

Each queue is bounded to 10,000 messages and a five-minute TTL. This prevents an unhealthy consumer from causing unbounded broker growth, at the explicit cost of discarding old messages during prolonged overload.

### Backpressure and adaptive consumption

Each consumer worker uses RabbitMQ prefetch to cap unacknowledged deliveries. A scheduled scaler polls aggregate queue depth every five seconds and adjusts the worker pool from 5 to 40 workers:

- Scale up above 500 queued messages
- Scale down below 50 queued messages
- Keep the current worker count if the management API is unavailable

Every worker subscribes to all 20 queues, allowing RabbitMQ to distribute deliveries without application-level queue reassignment.

### Write-behind persistence

RabbitMQ consumption is decoupled from PostgreSQL writes through a bounded `LinkedBlockingQueue`. Consumer threads perform a non-blocking enqueue while four dedicated writer threads batch database operations.

The selected configuration—1,000 records per batch with a 500 ms flush interval—amortizes PostgreSQL round trips while bounding expected buffer wait time under partial load. `ON CONFLICT (message_id) DO NOTHING` makes retries idempotent at the database boundary.

### Failure isolation

- **RabbitMQ publishing:** pooled AMQP channels, persistent messages, publisher confirms, and a three-state circuit breaker
- **PostgreSQL writes:** exponential retry backoff, a database circuit breaker, and a dead-letter table for exhausted retries
- **Duplicate deliveries:** in-memory message-ID filtering plus a PostgreSQL primary key and idempotent inserts
- **Read availability:** `REFRESH MATERIALIZED VIEW CONCURRENTLY` avoids blocking analytics reads during refresh
- **Overload protection:** bounded RabbitMQ queues, prefetch, a bounded persistence buffer, and queue-depth-driven worker scaling

## Delivery and durability semantics

ChatFlow deliberately favors ingestion throughput over crash-proof database durability:

- A publisher confirm means RabbitMQ accepted the message; it does not mean PostgreSQL committed it.
- The consumer acknowledges RabbitMQ after placing the message in the in-memory buffer and completing the broadcast, but before the database writer commits it.
- A consumer process crash can therefore lose messages that were acknowledged to RabbitMQ but still existed only in memory.
- The persistence benchmarks observed complete database counts, but this is a test result—not an exactly-once guarantee.
- The dead-letter queue is a PostgreSQL table. It handles data-specific or transient write failures when PostgreSQL remains reachable, but cannot provide an independent fallback during a complete database outage.

The effective persistence model is **at-least-once broker delivery with idempotent database writes and an at-most-once crash window between buffer enqueue and database commit**.

## Performance evaluation

### Sustained write throughput

Configuration: 1,000-message batches, 500 ms flush interval, four database writers.

| Test | Published messages | Duration | Throughput | Final database count |
|---|---:|---:|---:|---:|
| Baseline | 500,000 | 127.7 s | 3,914 msg/s | 500,000 (100%) |
| Stress | 1,000,000 | 252.5 s | **3,960 msg/s** | 1,000,000 (100%) |
| Endurance | 3,123,900 | 30 min | 1,735 msg/s | 3,123,900 (100%) |

The endurance rate was limited by sleep overhead in the Python publisher rather than observed consumer or database saturation. Throughput remained stable for the full 30-minute run.

### Resource behavior

| Metric | Observed result |
|---|---|
| RabbitMQ queue depth at peak | 0–7 messages |
| HikariCP peak usage | 11/20 connections in the stress test; 16/20 during endurance |
| PostgreSQL buffer hit rate | 99.88–99.92% in baseline/stress; 99.29% in endurance |
| PostgreSQL deadlocks | 0 |
| Consumer/database memory | Stabilized near 988 MB after 15 minutes |
| Connection pool recovery | Returned to 6–8 idle connections after testing |

The low queue depth shows that the minimum five-worker configuration kept pace with the tested direct-publisher workload. Because depth did not cross the 500-message threshold, these results do not by themselves benchmark the scale-up path.

### Latency interpretation

Application-level persistence latency percentiles were not instrumented. The expected delay consists of time waiting for the 500 ms flush deadline plus batch execution time. Any p50/p95/p99 values derived from that configuration are estimates and are intentionally not presented as measured latency.

## Trade-offs

| Decision | Benefit | Cost / limitation |
|---|---|---|
| Acknowledge after in-memory enqueue | Keeps RabbitMQ consumers and real-time broadcasts independent of database latency | Buffered messages can be lost if the consumer crashes before commit |
| Batch 1,000 records every 500 ms | Reached 3,960 msg/s while amortizing database round trips | Adds persistence delay and increases the amount of data exposed to a process crash |
| Four independent database writers | Parallelizes persistence without exhausting the 20-connection pool | Concurrent batches increase coordination and index-write pressure |
| Synchronous publisher confirms with a 16-channel pool | Detects broker acceptance failures and bounds channel creation | Confirm waits and pool contention constrain producer-tier throughput |
| Bounded queues and persistence buffer | Prevents unbounded memory and broker growth | Overload can drop messages instead of applying end-to-end flow control |
| In-memory plus database deduplication | Fast duplicate filtering with durable idempotency at commit | The in-memory set is process-local, unbounded, and lost on restart |
| Materialized views refreshed every 30 seconds | Keeps analytical queries off the hot write path and avoids blocking reads | Analytics can be up to 30 seconds stale and refreshes still consume database I/O |
| One consumer instance | Simple deployment and no cross-instance coordination | Single point of failure and limited horizontal write scaling |

## Known bottlenecks

### WebSocket producer tier

The full WebSocket path dropped approximately 63% of messages during load testing because the 16-channel AMQP pool became contended and publisher failures tripped the circuit breaker. The persistence benchmarks therefore bypassed this tier with a direct RabbitMQ publisher.

Potential improvements:

- Replace per-message blocking confirms with asynchronous or batched publisher confirms
- Increase the channel pool only after measuring broker and connection limits
- Apply bounded client-side admission control instead of accepting work that cannot reach RabbitMQ
- Tune the circuit breaker from measured failure and recovery behavior rather than only increasing its threshold

### Storage growth

During the endurance test, disk utilization grew from 60% to 83% as PostgreSQL accumulated table data, indexes, and WAL. At the observed growth rate, the 7.6 GB test volume would become the first hard capacity limit.

Potential improvements:

- Move PostgreSQL to a larger, monitored EBS volume
- Partition the messages table by time
- Define retention and archival policies
- Measure WAL generation and checkpoint behavior under sustained writes

### Consumer availability

The current consumer and in-memory buffer are hosted on one EC2 instance. Horizontal consumers would remove this single point of failure, but all instances must preserve idempotency and coordinate room broadcast behavior. Queue partitioning or independent consumer groups would make ownership explicit.

## Analytics API

`GET /api/metrics` exposes:

- Messages for a room and time range
- User message history
- Active-user counts
- Rooms visited by a user
- Messages per second and minute
- Most active users and rooms
- User participation distribution

The API reads from indexed tables and five concurrently refreshed materialized views. Default responses are cached for 30 seconds.

## Observability

| Component | Endpoint / tool | Signals |
|---|---|---|
| Producer | `GET /metrics` | Enqueued messages, publish failures, active connections, average publish rate |
| Consumer | `GET /metrics` | Processed messages, active workers, average processing rate |
| Analytics | `GET /api/metrics` | Persistence counts, core queries, aggregate views |
| RabbitMQ | `monitoring/queue_stats.sh` | Queue depth and publish/consume rates |
| Cluster | `monitoring/server_metrics.sh` | Producer and consumer metrics across instances |

## Project structure

```text
.
├── server-v2/       # WebSocket producer and RabbitMQ publishing path
├── consumer-v3/     # Consumers, room broadcasts, persistence, scaling, and API
├── database/        # PostgreSQL schema, indexes, materialized views, and setup
├── monitoring/      # Queue and application metric collection scripts
├── deployment/      # AWS ALB and EC2 deployment notes
└── ARCHITECTURE.md  # Detailed message-flow and topology documentation
```

## Running locally

Prerequisites:

- Java 17
- Maven
- RabbitMQ with the management plugin enabled
- PostgreSQL 15

1. Create the PostgreSQL database and apply `database/schema.sql`. The provided `database/setup.sh` automates setup on Ubuntu; review its credentials and tuning values before use.
2. Configure RabbitMQ and PostgreSQL connection settings in:
   - `server-v2/src/main/resources/application.properties`
   - `consumer-v3/src/main/resources/application.properties`
3. Start the producer:

   ```bash
   cd server-v2
   mvn spring-boot:run
   ```

4. Start the consumer and persistence service:

   ```bash
   cd consumer-v3
   mvn spring-boot:run
   ```

5. Connect a WebSocket client to `ws://localhost:8081/chat/1` and query analytics at `http://localhost:8082/api/metrics`.

For an AWS deployment with an ALB and multiple producer instances, see `deployment/README-part3.md`.


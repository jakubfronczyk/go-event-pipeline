# go-event-pipeline

A reliable event-driven pipeline in Go, implementing the **Transactional Outbox**, **Inbox**, and **CQRS** patterns end-to-end. Two services (producer + consumer) communicate through a message broker with guaranteed delivery and idempotent processing — no lost events, no duplicated side effects.

Built as a practical study of distributed systems reliability patterns.

---

## The problem

When a service needs to **update its database AND publish an event** to a message broker, there is no native way to make both atomic. Four things can go wrong:

1. DB commits, broker publish fails → **lost event**, inconsistent state
2. Broker publishes, DB commit fails → **ghost event** about data that doesn't exist
3. Both succeed but the process crashes before responding → client retries, **duplicate work**
4. The consumer processes the event twice → **duplicated side effects** (two welcome emails, double charge, etc.)

This is the classic **dual-write problem** in distributed systems. Outbox solves it on the producer side; inbox solves it on the consumer side.

---

## Architecture

```
┌──────────────────────────┐                    ┌──────────────────────────┐
│      Producer service    │                    │      Consumer service    │
│         :8080            │                    │         :8081            │
│                          │                    │                          │
│  POST /users             │                    │  GET /users              │
│  PATCH /users/{id}       │                    │  GET /users/{id}         │
│      │                   │                    │      │                   │
│      ▼                   │                    │      ▼                   │
│  ┌──────────────────┐    │                    │  ┌──────────────────┐    │
│  │ BEGIN TX         │    │                    │  │  Read from       │    │
│  │  INSERT user     │    │   ┌──────────┐     │  │  consumer DB     │    │
│  │  INSERT outbox   │    │   │          │     │  └──────────────────┘    │
│  │ COMMIT           │    │   │  NATS    │     │                          │
│  └──────────────────┘    │   │ JetStream│     │  NATS worker:            │
│      │                   │   │          │     │  ┌──────────────────┐    │
│      ▼                   │   └──────────┘     │  │ BEGIN TX         │    │
│  ┌──────────────────┐    │      ▲     │       │  │ dedup via inbox  │    │
│  │  Dispatcher      │────┼──────┘     └───────┼─►│ upsert projection│   │
│  │  (polls outbox,  │    │                    │  │ COMMIT → ACK     │    │
│  │  publishes,      │    │                    │  └──────────────────┘    │
│  │  retries)        │    │                    │                          │
│  └──────────────────┘    │                    │  Unknown events → DLQ    │
│                          │                    │                          │
│        PostgreSQL        │                    │        PostgreSQL        │
│          :5433           │                    │          :5434           │
└──────────────────────────┘                    └──────────────────────────┘
```

**Guarantee:** at-least-once delivery + idempotent processing → **effectively exactly-once** semantics, using only local database transactions.

---

## Patterns implemented

### Transactional Outbox (producer side)

The producer writes both the business data and the event to its database in one transaction. A background dispatcher reads the outbox table and publishes to NATS JetStream, with retries. The database is the single source of truth — if publishing fails, the event stays and is retried.

### Inbox / Deduplication (consumer side)

The consumer stores every processed event ID in a `processed_events` table inside the same transaction as the business write. Duplicate deliveries are detected by the unique constraint on `event_id` and silently ACK'd.

### CQRS (Command Query Responsibility Segregation)

Writes go to the producer service and its DB. Reads come from the consumer service and its own DB — a projection kept in sync via events. The two DBs share nothing except the NATS event stream.

### Dead Letter Queue (DLQ)

Unknown or unroutable events are persisted to a `dead_letters` table in the consumer DB instead of being dropped. Each entry records the event ID, type, raw payload, and reason for rejection.

### Graceful shutdown

Both services drain in-flight work before exiting. The producer runs a final outbox flush after the dispatcher stops. The consumer waits for all in-flight message handlers to complete before closing the DB pool.

---

## Production considerations

This project uses pragmatic choices suited for learning and local development. Here is how each would evolve in a production system:

| This project | Production alternative | When you'd switch |
| ------------ | ---------------------- | ----------------- |
| NATS JetStream | Apache Kafka | When you need multi-day event retention, consumer group rebalancing, or ecosystem tooling (Kafka Connect, ksqlDB) |
| Polling outbox dispatcher | CDC with Debezium | When polling latency (~5s) is too slow or DB polling load becomes a concern at scale |
| Single dispatcher instance | Multiple dispatcher instances | `SELECT ... FOR UPDATE SKIP LOCKED` already supports horizontal scaling — just run more instances |
| In-process DLQ (Postgres table) | Dedicated dead-letter topic (Kafka/NATS) | When a separate team needs to monitor, alert on, or replay failed events independently |
| Two services (producer + consumer) | Per-domain microservices | When different domains need independent deployments, scaling, or tech stacks |
| Manual `sync.WaitGroup` shutdown | `errgroup` + structured lifecycle | When you have many workers and need unified error propagation and cancellation |

---

## Tech stack

| Concern          | Choice                | Why                                                                                                     |
| ---------------- | --------------------- | ------------------------------------------------------------------------------------------------------- |
| Language         | Go 1.25+              | Simple concurrency primitives, strong stdlib for HTTP/DB                                                |
| Database         | PostgreSQL 16         | Transactional outbox needs a real RDBMS; `SELECT ... FOR UPDATE SKIP LOCKED` for dispatcher concurrency |
| DB driver        | `pgx/v5`              | Native Postgres driver with connection pooling                                                          |
| Message broker   | NATS JetStream        | Lightweight, idiomatic in Go, persistent subscriptions with durable consumers                           |
| Migrations       | `golang-migrate`      | Versioned schema changes                                                                                 |
| Logging          | `log/slog` (stdlib)   | Structured logging without third-party deps                                                             |
| Config           | env vars + `godotenv` | 12-factor style                                                                                         |
| Containerization | Docker Compose        | One-command local setup                                                                                 |

---

## Project layout

```
go-event-pipeline/
├── cmd/
│   ├── producer/            # Write service: HTTP API + outbox dispatcher
│   └── consumer/            # Read service: NATS worker + HTTP read API
├── internal/
│   ├── producer/            # HTTP handler + user service (write side)
│   ├── consumer/            # NATS event handlers (UserRegistered, UserUpdated)
│   │   └── read/            # HTTP handler + store for read API
│   ├── outbox/              # Outbox storage, dispatcher, NATS publisher
│   ├── inbox/               # Inbox deduplication
│   ├── dlq/                 # Dead letter queue store
│   ├── config/              # Config loading from env
│   └── db/                  # Connection pool helpers
├── migrations/
│   ├── producer/            # users + outbox schema
│   └── consumer/            # users projection + processed_events + dead_letters
├── docker-compose.yml
├── justfile
└── README.md
```

---

## Running locally

```bash
# Start infrastructure
just up

# Apply migrations
just migrate-producer-up
just migrate-consumer-up

# Start services (in separate terminals)
just run-producer          # :8080
just run-consumer          # :8081 (read API) + NATS worker

# Create a user
curl -X POST localhost:8080/users \
  -H "Content-Type: application/json" \
  -d '{"email":"jakub@example.com","name":"Jakub"}'

# Update a user
curl -X PATCH localhost:8080/users/1 \
  -H "Content-Type: application/json" \
  -d '{"email":"jakub-new@example.com","name":"Jakub Updated"}'

# Read from consumer (synced via events)
curl localhost:8081/users
curl localhost:8081/users/1
```

---

## Testing

Integration tests run against real Postgres instances (no mocks). Each test cleans up after itself.

```bash
just up               # infrastructure must be running
just migrate-producer-up
just migrate-consumer-up
just test
```

| Package | What is tested |
| ------- | -------------- |
| `internal/inbox` | First-time insert succeeds, duplicate returns `ErrDuplicate` |
| `internal/consumer` | `HandleUserRegistered` writes projection, duplicate event is silently ignored |
| `internal/outbox` | Dispatcher flushes pending events and marks them delivered |

---

## References

- [Pattern: Transactional outbox — microservices.io](https://microservices.io/patterns/data/transactional-outbox.html)
- [Pattern: Idempotent consumer — microservices.io](https://microservices.io/patterns/communication-style/idempotent-consumer.html)
- [Pattern: CQRS — microservices.io](https://microservices.io/patterns/data/cqrs.html)
- [Pattern: Dead Letter Queue — aws.amazon.com](https://aws.amazon.com/what-is/dead-letter-queue/)
- [The Two Generals Problem — why exactly-once delivery is impossible](https://en.wikipedia.org/wiki/Two_Generals%27_Problem)

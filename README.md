# go-event-pipeline

A reliable event-driven pipeline in Go, implementing the **Transactional Outbox** and **Inbox** patterns end-to-end. Two services (producer + consumer) communicate through a message broker with guaranteed delivery and idempotent processing — no lost events, no duplicated side effects.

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
│      (user-service)      │                    │      (email-service)     │
│                          │                    │                          │
│  POST /users             │                    │  subscribes to           │
│      │                   │                    │  UserRegistered events   │
│      ▼                   │                    │      │                   │
│  ┌──────────────────┐    │                    │      ▼                   │
│  │ BEGIN TX         │    │                    │  ┌──────────────────┐    │
│  │  INSERT user     │    │   ┌──────────┐     │  │ BEGIN TX         │    │
│  │  INSERT outbox   │    │   │          │     │  │ dedup via inbox  │    │
│  │ COMMIT           │    │   │  Broker  │     │  │ INSERT inbox     │    │
│  └──────────────────┘    │   │  (NATS)  │     │  │ INSERT outbox    │    │
│      │                   │   │          │     │  │  (SendEmail job) │    │
│      ▼                   │   └──────────┘     │  │ COMMIT           │    │
│  ┌──────────────────┐    │      ▲     │       │  └──────────────────┘    │
│  │  Dispatcher      │────┼──────┘     └───────┼─►     │                  │
│  │  (polls outbox,  │    │                    │       ▼                  │
│  │  publishes,      │    │                    │  ┌──────────────────┐    │
│  │  retries)        │    │                    │  │  SMTP worker     │    │
│  └──────────────────┘    │                    │  │  (reads outbox,  │    │
│                          │                    │  │  sends email)    │    │
│        PostgreSQL        │                    │  └──────────────────┘    │
│                          │                    │        PostgreSQL        │
└──────────────────────────┘                    └──────────────────────────┘
```

**Guarantee:** at-least-once delivery + idempotent processing → **effectively exactly-once** semantics, using only local database transactions.

---

## Patterns implemented

### Transactional Outbox (producer side)

The producer writes both the business data and the event to its database in one transaction. A background dispatcher reads the outbox table and publishes to the broker, with retries and backoff. The database is the single source of truth — if publishing fails, the event stays and is retried.

### Inbox (consumer side)

The consumer stores every processed event ID in an inbox table, deduplicating incoming duplicates. Side effects that can't be part of a DB transaction (SMTP, external APIs) are themselves moved through the consumer's own outbox.

### At-least-once delivery + idempotent consumers

The industry-standard contract for reliable event-driven systems. Exactly-once delivery across systems is mathematically impossible (Two Generals Problem); this pipeline provides the practical equivalent through deduplication.

---

## Tech stack

| Concern          | Choice                | Why                                                                                                     |
| ---------------- | --------------------- | ------------------------------------------------------------------------------------------------------- |
| Language         | Go 1.25+              | Simple concurrency primitives, strong stdlib for HTTP/DB                                                |
| Database         | PostgreSQL 16         | Transactional outbox needs a real RDBMS; `SELECT ... FOR UPDATE SKIP LOCKED` for dispatcher concurrency |
| DB driver        | `pgx/v5`              | Native Postgres driver with connection pooling                                                          |
| Message broker   | NATS JetStream        | Lightweight, idiomatic in Go, persistent subscriptions                                                  |
| Migrations       | `golang-migrate`      | Versioned schema changes                                                                                |
| Logging          | `log/slog` (stdlib)   | Structured logging without third-party deps                                                             |
| Config           | env vars + `godotenv` | 12-factor style                                                                                         |
| Containerization | Docker Compose        | One-command local setup                                                                                 |

---

## Project layout

```
go-event-pipeline/
├── cmd/
│   ├── producer/        # user-service: HTTP API + outbox dispatcher
│   └── consumer/        # email-service: event subscriber + inbox + SMTP worker
├── internal/
│   ├── outbox/          # reusable outbox storage + dispatcher
│   ├── inbox/           # reusable inbox deduplication
│   ├── broker/          # NATS publisher/subscriber abstractions
│   └── db/              # connection pool helpers
├── migrations/
│   ├── producer/        # users + outbox schema
│   └── consumer/        # inbox + outbox (consumer has its own outbox for SMTP)
├── docker-compose.yml
└── README.md
```

---

## Running locally

> Status: in active development. Setup instructions will be finalized as milestones complete.

```bash
just up                    # Postgres + NATS
just migrate-up            # Apply schema to both services
just run-producer          # Start producer on :8080
just run-consumer          # Start consumer (subscribes to events)

curl -X POST localhost:8080/users \
  -H "Content-Type: application/json" \
  -d '{"email":"jakub@example.com","name":"Jakub"}'

# → Row inserted in producer DB
# → Event appears in producer outbox table
# → Dispatcher publishes to NATS within ~1s
# → Consumer receives event, inserts inbox row, queues SMTP job
# → SMTP worker logs "would send welcome email to jakub@example.com"
```

---

## Milestones

- [x] **M1** — Producer: HTTP handler + transactional write to users + outbox tables
- [ ] **M2** — Producer: outbox dispatcher (polling, publish to stdout, mark delivered)
- [ ] **M3** — Swap stdout for NATS; build consumer with inbox deduplication
- [ ] **M4** — Consumer-side outbox for SMTP side effects
- [ ] **M5** — Retry policy with exponential backoff + discarded state
- [ ] **M6** — Retention worker, structured logging, Prometheus metrics
- [ ] **M7** — Multi-instance dispatcher with `SELECT ... FOR UPDATE SKIP LOCKED`
- [ ] **M8** — Integration tests with `testcontainers-go`
- [ ] **M9** — Graceful shutdown via context cancellation across all workers

---

## Design decisions & trade-offs

**Why polling instead of CDC (Debezium)?**
CDC tailing the Postgres WAL is lower-latency and arguably more elegant, but adds significant operational complexity (Debezium + Kafka Connect). Polling with `SELECT ... FOR UPDATE SKIP LOCKED` scales to tens of thousands of events per second and is trivial to run. The right trade-off for services under that throughput.

**Why NATS instead of Kafka?**
Kafka is the more common choice in production, but for a portfolio piece NATS is dramatically simpler to run locally and exercises the same patterns. The `broker` package abstracts the broker interface so swapping to Kafka/RabbitMQ is mechanical.

**Why a consumer-side outbox?**
The inbox alone prevents duplicate _processing_, but external side effects (sending email) still have their own dual-write problem between "mark processed" and "send email." The consumer's outbox captures the side effect as a DB row first, then a separate worker performs it reliably.

---

## References

- [Pattern: Transactional outbox — microservices.io](https://microservices.io/patterns/data/transactional-outbox.html)
- [Pattern: Idempotent consumer — microservices.io](https://microservices.io/patterns/communication-style/idempotent-consumer.html)
- The Two Generals Problem — why exactly-once delivery is impossible

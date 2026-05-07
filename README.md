# Notification Service

**Author:** [Gentalmang](https://github.com/Gentalmang)

A reliable HTTP notification relay service. Internal business systems submit outbound webhook
jobs here; this service handles delivery, retries, and failure tracking.

---

## Problem Understanding

The core problem is a **decoupling problem**, not just a networking problem.

Multiple internal business systems need to notify external vendors (ad networks, CRMs, inventory systems) when key events happen. Each vendor has a different API shape. If we let every business system call vendors directly, we get:
- Vendor API details scattered across every service
- No retry logic — a transient vendor outage causes silent data loss
- No visibility into what was sent, when, and whether it succeeded

The right mental model is a **reliable async relay**: business systems hand off a notification and forget it. This service owns the "get it there eventually" contract.

Key observations that shaped the design:
- **Business systems don't care about the response** — this means fire-and-forget is the right interface, and delivery can be fully async
- **Vendors have different APIs** — but the difference is just URL + headers + body, which the caller already knows; we don't need to abstract it
- **"Reliable" means retrying on transient failures**, not exactly-once — duplicate delivery is acceptable, missed delivery is not
- **The hardest failure case is a vendor that's down for hours** — the system needs to keep state across restarts and retry on a schedule, not just in-memory

---

## Quick Start

```bash
# 1. Copy env file and fill in values if needed
cp .env.example .env

# 2. Start everything
docker compose up --build

# 3. API:       http://localhost:8000/docs
#    Dashboard: http://localhost:8000/dashboard

# 4. Test call
    #Susscess
  curl -X POST http://localhost:8000/notifications -H "Content-Type: application/json" -d '{"target_url": "https://httpbin.org/post", "body": "{\"event\": \"test\"}"}'  
  
    #Network failure (unreachable host):                                                                                                                                                       
  curl -X POST http://localhost:8000/notifications -H "Content-Type: application/json" -d '{"target_url": "https://does-not-exist.example.com/hook", "body": "{}"}'                         
                                                                                                                                                                                            
    #Permanent 4xx (goes straight to dead, no retry):                                                                                                                                          
  curl -X POST http://localhost:8000/notifications -H "Content-Type: application/json" -d '{"target_url": "https://httpbin.org/status/404", "body": "{}"}'                                  
                                                                                                                                                                                            
    #Retryable 5xx (will retry with backoff before dying):                                                                                                                                     
  curl -X POST http://localhost:8000/notifications -H "Content-Type: application/json" -d '{"target_url": "https://httpbin.org/status/503", "body": "{}"}' 
       
  And view it in the dashboard at http://localhost:8000/dashboard.    
  
  please note if you hit retry on failed jobs it will still fail as it's not hitting the real service'
  
```

---

## Architecture

```
Business System
    │
    ▼ POST /notifications
┌──────────────────────────────────────┐
│  FastAPI (port 8000)                 │
│  · Validates request                 │
│  · Persists job to PostgreSQL        │
│  · Enqueues job_id to Redis          │
│  · Returns 202 Accepted + job_id     │
└──────────────────┬───────────────────┘
                   │ LPUSH
              Redis Queue
              + ZSET retry schedule
                   │ BRPOP
                   ▼
┌──────────────────────────────────────┐
│  Async Worker (asyncio + aiohttp)    │
│  · Delivers to vendor APIs           │
│  · Exponential backoff retries       │
│  · Marks DEAD after 10 failures      │
└──────────────────────────────────────┘
                   │
                   ▼
┌──────────────────────────────────────┐
│  Dashboard  /dashboard               │
│  · Live job table with filters       │
│  · Retry button for dead/failed jobs │
│  · Delivery stats                    │
└──────────────────────────────────────┘
```

---

## API

### `POST /notifications` — Submit a job
```json
{
  "target_url": "https://crm.example.com/webhooks/contact",
  "method": "POST",
  "headers": { "Content-Type": "application/json", "X-Api-Key": "<vendor-api-key>" },
  "body": "{\"event\": \"subscription_paid\", \"user_id\": \"u123\"}"
}
```
Returns `202 Accepted` with a job ID immediately. The business system need not wait for delivery.

### `GET /notifications/{id}` — Check job status
### `POST /notifications/{id}/retry` — Manually retry a dead/failed job
### `GET /notifications?status=dead` — List jobs by status
### `GET /stats` — Delivery statistics

Full interactive docs at `http://localhost:8000/docs`.

---

## Design Decisions

### System Boundary

**In scope:**
- Reliable delivery of HTTP notifications to external vendor APIs
- At-least-once delivery semantics with exponential backoff
- Failure tracking and manual retry

**Out of scope (intentionally):**
- Exactly-once delivery — requires vendor idempotency keys, outside our control
- Authentication of inbound callers — internal network trust assumed for v1
- Vendor-specific payload adapters — passthrough headers/body is sufficient; vendors own their schema
- Circuit breaker per vendor — adds complexity not justified at v1 scale

### Delivery Semantics: At-Least-Once

Exactly-once is not achievable without vendor cooperation. The business events described
(ad conversion, CRM update, inventory change) all tolerate duplicate delivery better than
missed delivery. At-least-once is the honest, simpler choice.

### Failure Handling

| Scenario | Behavior |
|---|---|
| 2xx response | Mark DONE |
| 5xx / network error / 429 | Retry with exponential backoff |
| 4xx (except 429) | Mark DEAD immediately — retrying a bad request is pointless |
| Exhausted retries (10) | Mark DEAD, visible in dashboard for manual inspection |

Retry delays: 1s → 2s → 4s → 8s → … → 24h cap.

The retry queue is a Redis sorted set (ZSET) keyed by next-retry timestamp. A scheduler loop
running every 5s pops due jobs back into the main delivery queue — no cron, no sleep loops.

### Why Redis + PostgreSQL, Not a Message Queue

At v1 scale, a DB-backed job record (PostgreSQL) + fast async queue (Redis BRPOP) gives us:
- Durable job state with queryable history
- Zero extra infrastructure beyond what most teams already run
- Simple retry scheduling via Redis ZSET

Kafka/RabbitMQ adds operational complexity (partition management, consumer groups, broker
clusters) not justified until throughput significantly exceeds this design's capacity.

### Evolution Path

| When | What to add |
|---|---|
| Higher throughput | Migrate queue to Kafka; multiple worker replicas |
| Multiple data centers | Distributed job store; worker leader election |
| Many vendors | Vendor adapter plugin registry with per-vendor auth/signing |
| Compliance needs | Full audit log of all delivery attempts and responses |

---

## AI Usage Notes

### Where AI helped
- **Scaffolding** — initial file structure, FastAPI/SQLAlchemy/Redis boilerplate
- **Dashboard HTML/CSS** — dark-mode layout, status badge styling, filter tabs
- **Retry queue pattern** — Redis ZSET approach for scheduling delayed retries

### Suggestions I didn't adopt
- **Kafka as the queue** — AI defaulted to enterprise-grade messaging. Kept Redis because operational simplicity matters more at v1; Kafka adds broker management with no real benefit here.
- **Exactly-once delivery via transactional outbox** — technically correct but adds DB transaction complexity not justified when at-least-once is acceptable to the business.
- **Circuit breaker per vendor** — AI suggested this for resilience. Deferred it: exponential backoff already stops hammering a down vendor without the extra state machine.
- **Vendor adapter plugin system** — AI proposed a class hierarchy for vendor-specific serialization. Passthrough headers/body is simpler and sufficient until real vendor diversity demands it.

### Key decisions I made

1. **At-least-once semantics** — The business cases (ad conversion, CRM update, inventory change) tolerate duplicate delivery better than missed delivery. A deliberate call, not an oversight.
2. **Redis ZSET for retry scheduling** — Sorted sets give O(log n) scheduling with no extra process or cron job. The scheduler polls every 5s.
3. **`cancel_retry` on manual retry** — AI's initial implementation had a race condition where stale ZSET entries could ghost-fire and re-fail a successfully retried job. Fixed by explicitly removing the job from the retry schedule before re-enqueuing.

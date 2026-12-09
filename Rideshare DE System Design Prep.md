# Ride-Share Data Engineering System Design: Prep Notes

Running notes from a prep session for a Data Engineer system design round (60 min, whiteboard in Google Draw, ride-share domain). Example prompt: **"Design a system to determine driver minimum wage."**

---

## 0. What the round is looking for

- Design a **data-oriented system end to end**: ingestion → processing → storage → visualization.
- It's scored on: clarifying questions (3–5, functional + non-functional), a step-by-step design, **an API proposal**, **key database tables**, and **defending your choices** (Flink vs Beam, OLAP, resiliency, scaling, monitoring, schema management).
- The typical flow from the interview instructions: event producers → API gateway → Kafka → stream processing (Spark/Flink) → data stores → visualization.

### Where to spend depth

- Focus mostly on the **data pipeline**, but don't skip the edges: the API and **producer buffering** are explicitly asked for.
- Cover **horizontal vs vertical scaling** for every component (gateway pods, Kafka partitions, Flink parallelism, store nodes).
- Skip SWE-only topics (CDN, load balancer internals, read replicas) unless asked.
- Self-check: if you've talked about a component for 2 minutes without mentioning volume, latency, correctness, or schema, steer back to the pipeline.

### 60-minute plan

| Time | Step |
|---|---|
| 0–3 | Read the prompt aloud, restate it |
| 3–10 | 3–5 clarifying questions (functional + non-functional, including cost) |
| 10–15 | Back-of-envelope numbers + API proposal |
| 15–35 | Build the flow component by component, one justification each |
| 35–42 | Sketch key tables |
| 42–57 | Defend: Flink vs Beam, OLAP, resiliency, scaling, monitoring, schema |
| 57–60 | Recap + v2 ideas |

---

## Step 1: Read aloud and restate (0–3 min)

- Read the prompt word for word, then restate it in 1–2 sentences: **users, output, decision it supports**.
- Restate at the level of the goal. Don't sneak in assumptions (formula, legal vs company policy, payout vs report).
- If a word in the prompt can be read two ways, name it.

**Good restatement:**
> "My understanding is we need to work out, for each driver over some pay period, whether their earnings meet a minimum standard, and if not, how much they're short. The result goes to payouts and to the people who monitor it. One thing to confirm before I go further: are we enforcing a minimum that's already defined, for example by regulation, or helping decide what that minimum should be?"

**Mistakes:** naming technology, repeating the prompt word for word, assuming scope silently, taking more than 3 minutes.

### What "minimum wage" means here

- It's a **per-driver floor**, not an average. The calculation is per driver, per period. Averages only appear in dashboards (average hourly earnings by city, % of drivers topped up, total top-up cost).
- Common models (depends on jurisdiction, so it's a key clarifying question):
  1. **Engaged time only** (accept → drop-off). Idle time doesn't count. Examples: Prop 22, Seattle.
  2. **Engaged time + distance** (per-mile for car costs).
  3. **All logged-in time** (flat hourly; rare for gig work). NYC adds a utilization adjustment.
- If they say "you decide," pick **engaged time + distance**: it's the most common model and the hardest data problem, so the design covers the simpler cases too.

### The core calculation (rates assumed constant)

Per driver, per pay period:

1. **Floor** = engaged_minutes × per_min_rate + engaged_miles × per_mile_rate
2. **Actual earnings** = fares + incentives (tips usually excluded)
3. **Top-up** = max(0, floor − actual)

Example ($0.50/min, $0.35/mile): 600 min, 200 mi → floor $370. Actual $340 → top-up **$30**.

| Input | Source | Hard part |
|---|---|---|
| Engaged minutes | Trip status events | Late or out-of-order events, cancellations, trips crossing a period boundary |
| Engaged miles | GPS pings, or the trip's route distance | Noise, gaps, spoofing, ~250K pings/sec |
| Actual earnings | Fare/payment events | Refunds or adjustments after the period closes |

- Keep rates in a **config table**, even if they're constant (it becomes SCD2 if they start varying by city or over time).
- Miles: **route distance from the trip service** is simpler and cleaner. **Summing GPS pings** is more accurate but noisy and heavy. Ask which source the business trusts.

---

## Step 2: Clarifying questions (3–10 min)

Each question should change the design depending on the answer. Ask related questions together. Write the answers on the board under **Functional** / **Non-functional**. If the interviewer is vague, state an assumption and move on.

**Functional (pick 2–3)**
1. Definition: engaged vs logged-in time? A per-mile component? Tips excluded?
2. Scope: one city or many? Do rates differ by city or change over time?
3. Output and consumers: top-up payout, report, or both? Drivers, payments, compliance?
4. Period: per trip, day, or week?
5. Edge cases: cancellations, pooled rides, fare adjustments after the period closes.

**Non-functional (pick 2)**
1. Volume: drivers, trips/day, ping frequency.
2. Latency: do drivers need live progress, or is end of period enough?
3. Consistency: payouts must be exact and auditable.
4. Cost: is some delay OK if it's much cheaper? Retention limits?

**Example board:**
```
FUNCTIONAL
- Engaged time + miles, tips excluded
- Multi-city, rates constant for now
- Weekly period; output = top-up + dashboards
- Consumers: payouts, drivers (app), ops
NON-FUNCTIONAL
- ~5M drivers, 25M trips/day, GPS every 4s
- Driver view < 1 min fresh; payout exact
- Auditable, replayable
- Cost-aware: raw pings 30–90 days
```

---

## Step 3: Back-of-envelope + API (10–15 min)

### Rough numbers

| Stream | Math | Rate |
|---|---|---|
| GPS pings | ~1M drivers online at peak ÷ 4s | ~250K/sec |
| Trip events | 25M trips × ~6 events ÷ 86,400 | ~2K/sec avg, ~5K/sec peak |
| Fare events | 25M/day | ~300/sec |
| Output | 5M drivers × 1 row/week | tiny |

- Pings: about 50 MB/sec at peak, so ~2–4 TB/day raw. As compressed Parquet that's 5–10× smaller, and 90 days is tens of TB.
- **Insight to say out loud:** pings are about 98% of the volume. If the business accepts route distance, you can skip raw-ping processing for this use case and cut cost dramatically.
- The numbers set Kafka partitions (e.g. 128 for pings), stream processing parallelism, and retention.

### APIs you own (2 HTTP)

**Write: telemetry ingestion (driver phone → gateway)**
```
POST /v1/events
{ "driver_id": "d_123", "device_id": "dev_456",
  "events": [ {"event_id": "uuid-1", "type": "location",
               "ts": "...", "lat": 43.65, "lng": -79.38, "accuracy_m": 8} ] }
→ 202 Accepted (only after the Kafka write is acknowledged, acks=all)
```
- **Batched:** fewer requests, less battery and network.
- **`event_id`:** makes retries safe (duplicates are dropped).
- **Device `ts`:** processing uses the time the event happened. The gateway adds an arrival time.
- **Producer buffering:** a bounded on-disk queue on the phone, with retry and backoff. It's deleted only after the 202.

**Read: driver earnings**
```
GET /v1/drivers/{id}/earnings?period=2026-W49
→ { engaged_minutes, engaged_miles, floor, actual, projected_top_up,
    as_of, status: PROVISIONAL | FINAL }
```
- Served from the key-value store (<10 ms). `PROVISIONAL` until the period closes and is reconciled.

### Correction: trip status does NOT go through `/v1/events`

- GPS pings → telemetry ingestion → `location_pings`.
- Trip actions → **trip service** (the source of truth, which validates each action) → `trip_events`.
- Money calculations should rely on server-confirmed trip events, not raw phone events.

### Full API / interface inventory

| # | Interface | Caller | Owner | Destination |
|---|---|---|---|---|
| 1 | `POST /v1/events` | Driver phone | **You** | Gateway → `location_pings` |
| 2 | `POST /v1/trips/{id}/accept|pickup|dropoff|cancel` | Driver/rider app | Trip team | Trip service → `trip_events` |
| 3 | No API (publishes events) | — | Payments team | `fare_events` |
| 4 | `GET /v1/drivers/{id}/earnings` | Driver app | **You** | Key-value store |
| 5 | Dashboards | Ops/compliance | **You** | SQL on Pinot |
| 6 | Payout handoff | Payments | **You** | Ledger table / `period_closed` event |

> "The trip and payment services already exist; I'll consume their events. I own telemetry ingestion and the earnings read API. Ops uses BI on the OLAP store."

**Kafka topic schemas are the real contract between teams:**
```
trip_events (Avro, key = driver_id)
  event_id string, trip_id string, driver_id string,
  event_type enum {ACCEPTED, PICKED_UP, DROPPED_OFF, CANCELLED},
  event_ts timestamp, city_id string,
  route_miles double (DROPPED_OFF only), schema_version int
```
Schema registry, backward-compatible changes only, producers can't publish breaking changes.

### Service vs API

- **Service** = a running program that does work and owns data (the kitchen).
- **API** = the contract for talking to it (the menu). One service exposes many endpoints, and the code behind them can change while the API stays the same.
- Pipelines mostly talk through **asynchronous interfaces** (Kafka topics, tables), and topic schemas play the role of API contracts.

---

## Architecture

```
Producers: Driver app (GPS) | Trip service | Fare service
        ↓
API gateway (pings only) → Kafka + schema registry (keyed by driver_id)
        ↓                              ↓
Flink streaming (real-time)       Raw lake (Iceberg), replayable truth
   ↓            ↓                        ↓
Pinot OLAP   Redis/Cassandra        Spark batch (weekly top-up)
   ↓            ↓                        ↓
Dashboards   Driver app view        Payout ledger (append-only)
```
- **Real-time path** = freshness (an estimate). **Batch path** = system of record (exact, re-runnable).
- Draw the streaming flow first, then add batch: "for payout correctness I'd add a batch recompute."
- Add during deep dives: the wage rules table, daily streaming-vs-batch reconciliation, a DLQ, monitoring.

### Component inventory

1. **Upstream (not yours):** trip service, payment/fare service, identity/auth.
2. **Ingestion:** API gateway (Envoy/Kong), telemetry ingestion service.
3. **Messaging:** Kafka, schema registry. Topics: `location_pings`, `trip_events`, `fare_events`, `trip_miles` (derived), `late_events`/DLQ, `period_closed`.
4. **Processing:** Flink distance job (optional), Flink engagement job, Spark batch reconciliation, Airflow.
5. **Storage:** lake (S3 + Iceberg), Redis/Cassandra, Pinot, payout ledger (Postgres), wage rules table.
6. **Serving:** earnings service, Superset/Tableau.
7. **Downstream:** payout service.
8. **Monitoring:** Prometheus/Grafana (consumer lag, watermark lag, checkpoint time, API latency); data quality checks (counts, nulls, duplicates, streaming-vs-batch drift).

---

## How engaged minutes are computed (Flink deep dive)

**Job graph**
```
trip_events ─┐
             ├─► keyBy(driver_id) ─► EngagementProcessor ─► Sink: Redis/Cassandra (upsert)
fare_events ─┘                      (keyed state + timers)  └─► side output: late events → DLQ/lake
```
- `keyBy(driver_id)` sends all of a driver's events to one worker, so there are no locks or race conditions.
- `KeyedCoProcessFunction` handles two streams keyed the same way.

**State per driver**
```
openTrips:  MapState<trip_id, startTs>   { t_789 → 17:00 }
weekTotals: MapState<week, Totals>       { 2026-W49 → {minutes, miles, earnings} }
```

**Logic (pseudo-code)**
```
onTripEvent(e):
  ACCEPTED → openTrips.put(trip_id, ts); registerTimer(ts + 3h)
  DROPPED_OFF/CANCELLED →
     start = openTrips.remove(trip_id)
     for (week, mins) in splitByWeek(start, ts, city_tz):
        t.minutes += mins; t.miles += route_miles
        emit(driver_id, week, FULL totals)
onFareEvent(f): t.earnings += amount (excl. tips); emit totals
onTimer: close stale trips, flag for review
```
The sink computes floor and top-up and upserts the row.

**Where the state lives:** RocksDB on each worker's local disk (~200 bytes × 5M drivers ≈ 1 GB in total). Checkpoints (state + Kafka offsets) go to S3/HDFS every 30–60s.

**Failure recovery:** restore the last checkpoint, then re-read Kafka from the saved offsets. Each event affects the totals exactly once.

**Sink trap:** `INCRBY` double-counts on replay. **Emit full totals and upsert** so the sink is idempotent.

**Late events:** a watermark with ~5 min of allowed lateness. Later events go to a side output and are fixed by the batch reconcile (hence PROVISIONAL → FINAL).

**Edge cases:** cancel time rules, a missing drop-off (timer), out-of-order events (event time + watermark), pooled overlaps (merge intervals), trips crossing the week boundary (split in the city's local time zone).

**Scaling:** raise parallelism and redistribute via a savepoint. Trip and fare streams are light (~thousands/sec). The ping-distance job (~250K/sec) is the heavy one and emits `trip_miles`.

**Spark equivalent:** Structured Streaming with `applyInPandasWithState` / `flatMapGroupsWithState`, a RocksDB state store, and Delta `MERGE` as the idempotent upsert. Flink processes each event as it arrives with more control over timers and state. Spark works in micro-batches, which is fine at seconds of latency.

---

## Producers per Kafka topic

| Topic | Starts at | Path | Kafka producer | Trigger |
|---|---|---|---|---|
| `location_pings` | Driver app GPS | Gateway → ingestion | Telemetry ingestion svc | Every ~4s online |
| `trip_events` | Driver/rider app | Trip service (HTTP) | Trip service | User taps |
| `fare_events` | Backend | Consumes trip events | Payment/fare service | Trip completed, tip, refund |
| `trip_miles` | Derived | — | Flink distance job | Trip end + pings |
| `late_events`/DLQ | Derived | — | Flink engagement job | Past the watermark / malformed |
| `period_closed` | Derived | — | Airflow → Spark job | Week reconciled |

**Why phones never write to Kafka directly:** security (Kafka exposed to the internet, credentials on millions of devices), connection handling (brokers aren't built for millions of short-lived mobile connections), and control (validation and enrichment happen first).

**Trip events triggers:** REQUESTED (rider app), ASSIGNED (dispatch, internal), ACCEPTED/PICKED_UP/DROPPED_OFF (driver app), CANCELLED (rider, driver, or system).

**Fare events:** the driver app does NOT call the fare service. The payment service **consumes** `trip_events` (DROPPED_OFF, CANCELLED) and publishes `FARE_FINAL`. Tips (rider app → payment), refunds/adjustments (support/disputes, possibly days later), and incentives (incentives service) are separate events.

> "Clients never write to Kafka directly. Each topic has exactly one owning service as its producer."

### Event-driven (publish/subscribe)

- The trip service publishes once and doesn't know who's listening. Consumers filter for the events they care about.
- **Loose coupling** (many independent consumers) and **resilience** (if a consumer is down, events wait in Kafka).
- The alternative is a direct synchronous call to fare calculation. Both exist; event-driven is easier to defend in a DE round.

### Money flow

| | When | What |
|---|---|---|
| Rider | At drop-off | Card held at request time, charged the final amount at drop-off |
| Driver | Weekly (or instant cash-out) | Share **recorded** on their earnings balance, paid in the weekly batch |

`FARE_FINAL: trip t_789, rider_charge 18.40, driver_earnings 14.20, platform_fee 4.20`. The minimum-wage top-up joins the **weekly payout** through the ledger.

### How both apps show the final fare

The payment service doesn't write back to the trip service. Several consumers of `fare_events` each react independently:
- **Notification service:** pushes to both apps via WebSocket or APNs/FCM.
- **Trip service (as a consumer):** saves the final fare on the trip record for history.
- **Your Flink job:** updates the weekly totals.
- **Apps can also fetch:** rider `GET /v1/trips/{id}/receipt`, driver `GET /v1/drivers/{id}/earnings`. Push gives the instant update; fetching covers a missed push.

The rider sees the total charged. The driver sees their share, with tips added later.

---

## Dual-write problem and transactional outbox

**Problem:** the trip service has to (1) update its DB and (2) publish to Kafka. These are two separate systems, so a crash between them leaves them out of sync:
- DB ✅ Kafka ❌: the trip ended but nobody hears about it (no charge, no minutes counted).
- DB ❌ Kafka ✅: everyone thinks the trip ended, but the DB says it's in progress.

Analogy: a cashier who has to put cash in the till **and** write it in the notebook.

**Fix: transactional outbox.** Write the trip update **and** the message to an `outbox` table in **one DB transaction** (all-or-nothing):
```sql
BEGIN;
  UPDATE trips SET status='DROPPED_OFF' WHERE trip_id='t_789';
  INSERT INTO outbox (event_id, topic, payload, sent)
    VALUES ('uuid-1','trip_events','{...}', false);
COMMIT;
```
A **relay** publishes unsent rows to Kafka and marks them sent. Analogy: an office outbox tray emptied by a mail clerk.

**Catch:** if the relay crashes after publishing but before marking the row sent, it publishes again → **at-least-once** delivery. Consumers deduplicate on `event_id`, which gives an exactly-once **effect**.

**CDC version:** Debezium reads the DB change log (Postgres WAL / MySQL binlog) instead of polling. It's faster, puts no polling load on the DB, and is the most common implementation.

> "The trip service uses a transactional outbox with Debezium CDC so the DB and events can't diverge. Delivery is at-least-once, so Flink dedupes on `event_id`."

---

## Pricing: from quote to final fare

**Phase 1: quote (before booking).** Rider app → `GET /v1/quotes` → pricing service, which asks maps/routing (distance, ETA), surge (multiplier), and the rates config. The quote is stored in Redis and returned as `{quote_id, price, expires_in: 2 min}`. Trip and payment services aren't involved; many quotes are never booked.

**Phase 2: booking.** Rider app → `POST /v1/trips {quote_id}` → trip service, which validates the quote (prevents fake prices), asks payment to **hold** the amount on the card (declined → no trip), creates the trip with the locked price, and publishes `REQUESTED` via the outbox.

**Phase 3: driver offer.** Dispatch picks a driver. The offer shows an **estimated payout** derived from the quote.

**Phase 4: settle.** DROPPED_OFF → payment consumes it → the final price equals the upfront price unless the route changed a lot, there were tolls, or a long wait → charge the card → `FARE_FINAL`.

| Step | Style | Why |
|---|---|---|
| Quote, quote check, card hold | **Synchronous** HTTP/gRPC | The user is waiting for a yes/no |
| Charging, notifications, history, Flink | **Asynchronous** Kafka | Nobody is waiting; reactions can happen later and retry safely |

> Principle: use **synchronous calls when a user is waiting on the answer, and events for everything that reacts afterwards.**

DE angle: a `pricing_quotes` topic feeds analytics on quote → trip conversion, surge abandonment, and the gap between upfront and final price.

---

## Full system map

### Communication styles

| Style | How | Used for |
|---|---|---|
| REST/HTTPS | Request → response | The app needs something now |
| gRPC | Internal, fast, typed | Service-to-service calls |
| WebSocket | Persistent two-way connection; server pushes | Live updates while the app is open |
| Mobile push (APNs/FCM) | Apple/Google delivers it | App backgrounded or closed |
| Polling | Ask every N seconds | Simple, non-critical refreshes |
| Kafka events | Publish → many consumers | Reactions afterwards, analytics |
| Webhook | An external system calls you back | PSP confirming a charge |

### Service tree

```
CLIENTS: Rider app, Driver app
EDGE: API gateway (REST, auth, rate limit) | WebSocket gateway | Push service (APNs/FCM)
IDENTITY: Auth | Rider svc | Driver svc
LOCATION & MAPS: Location svc (geo index of latest positions) | Maps/routing
MARKETPLACE: Surge | Pricing | Dispatch/matching | Trip svc (source of truth)
MONEY: Payment | External PSP (Stripe/Adyen) | Incentives | Payout
COMMS: Notification svc
DATA PLATFORM: Kafka + registry | Flink | Lake + Spark + Airflow | Pinot + Superset | Earnings svc + ledger
```

### Who talks to whom

| From → To | Style | Example |
|---|---|---|
| Apps → API gateway | REST | Quote, request, accept, drop off |
| Driver app → gateway | REST, batched | GPS every ~4s |
| Gateway → services | gRPC | Routing requests |
| Service → service | gRPC | Trip → payment "hold $18.40" |
| WS gateway → apps | WebSocket | Driver offer, car on the map, "driver arrived" |
| Push service → apps | APNs/FCM | Background notifications |
| Services → Kafka | Events (outbox/CDC) | trip/fare/location events |
| Kafka → services | Consumers | Payments, notifications, location, Flink |
| Payment ↔ PSP | REST out, webhook back | Charge, then confirmation |

---

## Ride lifecycle: Phase 1, the rider opens the app

**1.1 Auth:** the app swaps its stored refresh token for a short-lived **JWT access token**. The gateway checks the JWT signature itself, with no auth-service call or DB lookup, so it scales.

**1.2 Home screen:** one call, `GET /v1/home?lat&lng`, goes to a **BFF** (backend-for-frontend), which gathers data in parallel from the rider svc (saved places, payment method), location svc (nearby cars), and maps (nearest car ETA). One round trip suits slow mobile networks.

**1.3 Cars on the map: current state vs history**
```
Driver pings → Ingestion → Kafka: location_pings ─┬─► Location svc: latest position only,
                                                   │   Redis geo index, TTL 30s
                                                   └─► Data lake: every ping (history)
```
- One Kafka topic feeds both the current-state store and the history store.
- **H3 hexagons:** "drivers near me" = drivers in my cell and the neighbouring cells. Fast, with no scanning.
- The rider app **polls** `GET /v1/nearby-cars` every ~5s on the home screen (the cars are decoration, a little staleness is fine, and polling stops when the app closes). It switches to **WebSocket** once a trip is booked. Positions are blurred and driver IDs aren't sent to the phone.

**1.4 Analytics:** `app_events` (APP_OPENED, SCREEN_VIEW) are batched to their own Kafka topic, separate from operational events, for funnel analytics.

**Takeaways:** JWT checks at the gateway, BFF, current state vs history from one topic, polling vs WebSocket by how critical and fresh the data is, H3 geo indexing.

**Next up:** Phase 2, the rider enters a destination and gets a quote (pricing, surge, maps, quote storage).

---

## Practice prompts

1. Surge pricing inputs: real-time supply and demand per hex cell
2. Monitoring ETA accuracy
3. Detecting GPS spoofing and fraud (restating this one is good step 1 practice)
4. Tracking driver incentives and "quests"
5. Fare audit and receipt reconciliation
6. Analytics on rider cancellations
7. Food-delivery prep-time prediction features

## Trade-off one-liners to have ready

- **Flink vs Spark Structured Streaming:** Flink processes each event as it arrives, with event-time timers and large RocksDB state. Spark's micro-batches are fine at seconds of latency and for Spark-heavy teams.
- **Flink vs Beam:** Beam gives portability across runners but adds an abstraction layer. Pick it only if portability matters.
- **OLAP (Pinot/Druid):** columnar storage plus pre-aggregation for sub-second slicing. Pinot has upserts and low-latency serving; Druid is good for time-series rollups.
- **Resiliency:** Kafka replication factor 3, `min.insync.replicas=2`, `acks=all`, idempotent producers, phone-side buffering, Flink checkpoints + transactional/idempotent sinks, a DLQ.
- **Scaling:** horizontal via partitions and parallelism. Hot keys → salting or pre-aggregation.
- **Monitoring:** consumer lag, watermark lag, checkpoint duration, freshness SLAs, data quality checks, streaming-vs-batch drift.
- **Schema:** registry + backward compatibility + data contracts enforced in CI.

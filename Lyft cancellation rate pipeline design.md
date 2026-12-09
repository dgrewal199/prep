# System design: real-time ride cancellation rate by region (Lyft)

**The question:** Design part of an analytical system, such as a real-time data pipeline, that can answer "What is the ride cancellation rate for each region?"

**Core idea:** The data volume is the easy part. Most of the score comes from defining the metric precisely and handling events that arrive late or out of order.

---

## Part 1: High-level answer

### 1. Clarify before drawing (about 3 minutes)

- **Metric definition:** cancellation rate = cancelled rides ÷ requested rides. Ask whether rider cancellations and driver cancellations should be split. They usually should, because they mean different things operationally.
- **Which window a cancellation counts in:** a ride requested at 9:58 and cancelled at 10:03 can count in either window. Request-time attribution is the right choice for the business, and it's the hard one. Say this out loud; it's the key insight.
- **Freshness:** under one minute end to end for ops dashboards and surge or alerting. Daily finance reporting can come from batch.
- **Region:** use the pickup location at request time, mapped to an H3 cell, then rolled up to city and region. Regions are a hierarchy, so store the finest level you need.
- **Scale:** assume a few million rides a day with about 10 lifecycle events each. That's tens of millions of events a day and peaks of maybe 5–10k events/sec. Kafka and Flink handle that easily, so the real difficulty is correctness.

### 2. Architecture

```
 ┌───────────────┐     ┌────────────────────┐     ┌──────────────────────────┐
 │ Ride services │ ──▶ │ Kafka              │ ──▶ │ Flink job                │
 │ (outbox/CDC)  │     │ keyed by ride_id   │     │ dedup, enrich, window    │
 └───────────────┘     └─────────┬──────────┘     └────────────┬─────────────┘
                                 │                             │
                                 ▼                             ▼
                       ┌────────────────────┐     ┌──────────────────────────┐
                       │ Data lake (Iceberg)│     │ Pinot / Druid            │
                       │ daily batch recon  │     │ real-time OLAP, upserts  │
                       └────────────────────┘     └────────────┬─────────────┘
                                                               │
                                                               ▼
                                                  ┌──────────────────────────┐
                                                  │ Query API                │
                                                  │ dashboards, alerts       │
                                                  └──────────────────────────┘
```

### 3. The parts interviewers probe

- **Event schema:** `event_id, ride_id, event_type (REQUESTED / ACCEPTED / CANCELLED / COMPLETED), event_ts, cancelled_by, pickup_lat/lng, region_id`. Use the transactional outbox pattern or CDC so the database and the event stream can't disagree.
- **Flink, step 1, keyed by `ride_id`:**
  - Deduplicate on `event_id`.
  - Keep a small per-ride state with the request timestamp and region.
  - When a CANCELLED event arrives, look up which request window the ride belongs to.
  - Handle a CANCELLED event that arrives before its REQUESTED event by buffering it.
  - Set a state TTL of around 24h.
- **Flink, step 2, keyed by `(region, 1-min bucket)`:** emit `requested_count` and `cancelled_count`, split by `cancelled_by`. Use event-time watermarks with allowed lateness (10–15 minutes). A late cancellation re-emits the updated row for its bucket, and the sink upserts on `(region, bucket)`.
- **Store counts, never the ratio.** Ratios can't be added together. With counts per minute and per H3 cell, compute `SUM(cancelled)/SUM(requested)` at query time for any time range or region level.
- **Exactly-once:** Flink checkpoints plus an idempotent upsert sink.
- **Hot keys:** big markets like SF or NYC are hot during peaks. Pre-aggregate inside each Flink operator before the keyBy on region.
- **Recent windows are incomplete.** Rides requested in the last few minutes haven't resolved yet, so the rate is understated. Show a "provisional" flag, or compute cancelled ÷ (cancelled + completed) over resolved rides only.
- **Correctness backstop:** land raw events in Iceberg or similar. A daily batch job recomputes the truth and compares it with the real-time numbers. Alert when drift exceeds a threshold.
- **Operations:** monitor consumer lag, watermark lag, late-event rate and reconciliation drift. Region mapping goes in broadcast state so a geofence change doesn't need a redeploy.

### 4. Trade-offs to have ready

- **Windowing choice:** attributing by cancellation time is simpler and stateless but semantically wrong. Attributing by request time is correct but needs state plus upserts.
- **Serving store:** Pinot or Druid give flexible slicing. Redis counters are cheaper but only answer the queries you precomputed.
- **Stream processor:** Flink fits the stateful logic. Spark Structured Streaming works if the team already runs Databricks, at somewhat higher latency.

---

## Part 2: Each step in depth

**Example ride #R1 in Toronto Downtown, used throughout:**
- 9:58:10 rider requests
- 9:58:40 driver accepts
- 10:03:05 rider cancels
- The cancel event reaches the pipeline at 10:03:50 because the rider's phone was offline for a bit.

### Step 0: Pin down the metric (where most candidates go wrong)

**1. Numerator and denominator**
- **Requests:** every REQUESTED event. Count rides, not retries; deduplicate re-requests if the product creates a new ride_id on retry.
- **Cancellations:** CANCELLED events, split by `cancelled_by` (RIDER, DRIVER, SYSTEM). Rider cancels suggest long ETAs or bad pricing. Driver cancels suggest bad dispatch.
- **Driver-cancel-then-rematch:** if the driver cancels and the ride is rematched, did the *ride* cancel? Usually not from the rider's point of view. This is a good question to ask the interviewer.

**2. Which time bucket a cancellation belongs to.** R1 was requested in the 9:58 minute and cancelled in the 10:03 minute.
- **Cancel-time attribution:** count the cancel at 10:03. It's simple, but the "rate" then divides cancels from one set of rides by requests from a different set. During a demand spike, requests rise immediately and cancels follow minutes later, so the metric lags and distorts.
- **Request-time attribution:** count it at 9:58, meaning "of the rides requested at 9:58, how many ended up cancelled." This is the correct cohort metric, and it forces you to update numbers you already published. Most of the design follows from that.

**3. Freshness and accuracy.** Ops dashboards and alerting need under a minute and can tolerate small error. Finance and exec reporting need exact numbers daily. That gives two paths: streaming for speed, batch for truth.

**What to say:** "I'll define the rate as a request-cohort metric, split by who cancelled, with regions taken from the pickup location at request time. That means late updates to already-published buckets, which drives the design."

### Step 1: Producing events (ride services → Kafka)

**The dual-write problem.** The ride service writes `status = CANCELLED` to its database and also publishes to Kafka. If it does the DB write and then crashes before publishing, the event is lost. If it publishes first and the DB write fails, you get a phantom cancellation.

**Fix 1: transactional outbox.** In the same DB transaction as the status update, insert a row into an `outbox` table. A separate relay (or Debezium) reads the outbox and publishes to Kafka. The state change and the event either both happen or neither does.

**Fix 2: CDC directly on the rides table** (Debezium reading the binlog or WAL). This needs no app changes, but you get row diffs instead of clean business events, and you're coupled to the DB schema.

**Event schema.** Use Protobuf or Avro in a schema registry so producers can't silently break consumers.

```
event_id       uuid    -- for dedup
ride_id        string  -- partition key
event_type     enum    -- REQUESTED, ACCEPTED, ARRIVED, STARTED, COMPLETED, CANCELLED
event_ts       long    -- when it happened (event time), set by the server
cancelled_by   enum    -- nullable
pickup_lat/lng double  -- on REQUESTED
ride_type      enum    -- standard, XL, scheduled… useful dimension
schema_version int
```

Use the server's clock for `event_ts`, not the phone's. Phone clocks drift and can be spoofed.

### Step 2: Kafka

**Why key by `ride_id`:** every event for one ride lands in the same partition, so one Flink task sees the whole lifecycle of that ride. That makes per-ride state possible.

**Ordering caveat (a common follow-up):** Kafka only orders events within a partition, *in the order they were produced*. If REQUESTED comes from the rider service and CANCELLED comes from another service, or a retry delays one of them, CANCELLED can land first. Never assume lifecycle order; the consumer has to handle it (Step 3).

**Settings and sizing to mention:**
- **Durability:** producer settings `acks=all` and `enable.idempotence=true`; topic setting `min.insync.replicas=2` with replication factor 3. This gives no loss and no producer-side duplicates.
- **Partitions:** peak around 10k events/sec × ~1 KB ≈ 10 MB/s, which is small. Use 32–64 partitions for consumer parallelism and headroom. Partition count caps Flink's source parallelism.
- **Retention:** 7 days or more, so you can replay after a bug fix.

### Step 3: Flink stage A, per-ride state (`keyBy(ride_id)`)

This stage turns a messy event stream into clean metric deltas.

**Event time vs processing time.** Processing time is when Flink sees the event (10:03:50 for R1's cancel). Event time is when it happened (10:03:05). Use event time, or results change depending on lag and replays.

**State kept per ride** (a few bytes, TTL about 24h):

```
request_bucket   -- 09:58
region_id        -- resolved once at request time
seen_event_ids   -- small set for dedup
status           -- REQUESTED / CANCELLED / COMPLETED
pending_cancel   -- buffered if the cancel arrives before the request
```

**Logic:**

```
on REQUESTED:
   if duplicate → drop
   region = h3_to_region(lat, lng)          // broadcast state lookup
   save request_bucket, region
   emit Delta(region, 09:58, requested=+1)
   if pending_cancel exists → emit the cancel delta now

on CANCELLED:
   if duplicate, or status already terminal → drop   // e.g. cancel after complete
   if no request seen yet → store pending_cancel, wait
   else emit Delta(region, request_bucket=09:58, cancelled_rider=+1)
   status = CANCELLED
```

**Why this design is strong:**
- **Dedup is cheap.** A ride has about 10 events, so the seen-ID set is tiny. You also get state-machine validation: transitions that make no sense get dropped.
- **Out-of-order is handled** by buffering the pending cancel.
- **Request-time attribution becomes trivial.** The cancel carries forward the *stored* request bucket, so you never join two streams over a huge time window.
- **Region is fixed once.** If the rider later edits the pickup, the ride doesn't jump regions mid-life, and you can state that as a rule.

**Region enrichment:** convert lat/lng to an H3 cell (resolution 7–8, roughly city-block to neighbourhood sized), then map cell → city → region. Keep that mapping in Flink **broadcast state** fed by a small config topic. When ops redraws a geofence, publish a new mapping with no redeploy.

### Step 4: Flink stage B, aggregation (`keyBy(region, bucket)`)

This stage sums deltas into running counts per `(region, minute)`.

**Watermarks** are the concept you must be able to explain. A watermark is Flink's claim that it believes it has seen all events with event time up to W. With a bounded out-of-orderness of 30s, the watermark trails the max event time seen by 30s. When the watermark passes a window's end, that window "fires" its result.

**The problem for this design:** the 9:58 window fires around 9:59:30, but R1's cancel arrives at 10:03:50. The window has already closed.

**Two ways to handle it:**
1. **Windows with allowed lateness** (e.g. 15 min). Window state is kept after firing, and every late event re-fires an updated result. Events later than that go to a **side output** (a late-events topic) for batch to fix. This is the textbook answer.
2. **No windows: a keyed running aggregate** (often cleaner here). Stage A already assigned the bucket, so stage B is just `counts[(region, bucket)] += delta`, held in keyed state with a TTL of a few hours. On each change, emit the *full current row*, throttled to about once a second per key. "Late" stops being a special case; it's just another increment.

Either way, the output is an **upsert stream**:

```
(region=TOR_DT, bucket=09:58, requested=42, cancelled_rider=3, cancelled_driver=1)
...later...
(region=TOR_DT, bucket=09:58, requested=42, cancelled_rider=4, cancelled_driver=1)   ← R1's cancel
```

**Why emit full rows, not deltas, to the sink?** On a crash and replay (Step 6), deltas would be applied twice (+1 twice). Full rows with an upsert on the primary key are **idempotent**: writing "4" twice still gives 4. This is a very good point to make in an interview.

**Hot keys:** at 6pm on a Friday, `(SF, 18:00)` is one key receiving a flood of deltas, all on one task. Fix with **two-phase aggregation**: pre-aggregate locally in each parallel task for about a second (a mini-batch of combined partial sums), then keyBy region. In Flink SQL this is `table.optimizer.agg-phase-strategy = TWO_PHASE` with mini-batch enabled. You can also salt the key (`region#0..N`) and merge at the next stage.

### Step 5: Serving (Pinot or Druid)

**Why a real-time OLAP store rather than Redis or Postgres:**
- It ingests straight from Kafka with second-level freshness.
- It slices fast by any dimension (region, city, ride_type, cancelled_by).
- Pinot supports **upserts on a primary key**, which matches the upsert stream exactly.

**Table:** primary key `(region_id, bucket_minute, ride_type)`. Store the count columns plus `city`, `country`, and so on as dimensions.

**The query computes the ratio at read time:**

```sql
SELECT region_id,
       SUM(cancelled_rider + cancelled_driver) * 1.0 / SUM(requested) AS cancel_rate,
       SUM(requested) AS n
FROM ride_cancel_counts
WHERE bucket_minute >= now() - 60 minutes
GROUP BY region_id
```

Never average per-minute rates: a minute with 1 request and 1 cancel would weigh the same as a minute with 500 requests. Sums of counts are always correct for any time range or rollup level.

**Two product details that show seniority:**
- **The last few minutes look artificially good,** because those rides haven't resolved yet. Label them as provisional, or offer "resolved rate" = cancelled ÷ (cancelled + completed).
- **Small samples are noisy.** A rural region at 3am with 1 of 2 rides cancelled shows 50%. Always return `n`, and suppress or flag rates below a minimum count before they trigger alerts.

### Step 6: Exactly-once, end to end

The guarantee has three parts:
1. **Source:** Flink stores Kafka offsets in its checkpoint, not in Kafka's consumer-group commits.
2. **State:** each checkpoint is a consistent snapshot of every operator's state *together with* those offsets (a Chandy-Lamport-style barrier algorithm). On failure, Flink restores state and rewinds Kafka to the matching offsets, so internally every event affects state exactly once.
3. **Sink:** the replay re-emits outputs already written once, so the sink must be one of:
   - **idempotent:** upsert full rows by key, which is this design, or
   - **transactional:** Flink's Kafka sink uses two-phase commit and only commits output when the checkpoint completes. Downstream readers use `read_committed`. The cost is latency equal to the checkpoint interval.

**Soundbite:** "Exactly-once *effect* comes from replayable source + checkpointed state + idempotent or transactional sink."

### Step 7: Batch reconciliation (the truth layer)

Streaming will drift a little: events later than the lateness bound, bugs, region-mapping changes. So:
- Kafka Connect (or Flink) also lands raw events in a lake table (Iceberg or Delta), partitioned by date.
- A nightly Spark job recomputes the exact same metric from the full, complete data.
- That result is **authoritative for yesterday and older.** Pinot's **hybrid tables** handle this natively: an offline table (batch) and a realtime table (stream) sit behind one query, and Pinot uses offline data before a time boundary and realtime after it.
- Compare batch vs stream per region per day and alert if drift exceeds about 0.5%. That's how you notice the streaming job is silently wrong.

**If the metric definition changes** (say rematches stop counting as cancels), backfill history from the lake with batch, and either replay Kafka within its retention or let streaming continue under the new logic going forward.

This is effectively Lambda-style (stream + batch). **If asked "why not pure Kappa?":** you could replay Kafka for everything, but long retention is expensive, and batch over the lake is cheaper and easier for large-history recomputes.

### Step 8: Operating it

| Signal | Why |
|---|---|
| Kafka consumer lag | Is Flink keeping up? |
| Watermark lag (now − watermark) | Is freshness slipping? One idle partition can stall the watermark; use `withIdleness`. |
| Late-event side output rate | Is the lateness bound too tight? |
| Checkpoint duration and failures | Is state growing (TTL broken)? Is recovery at risk? |
| Stream vs batch drift | Is the real-time number trustworthy? |
| Pinot ingestion freshness | Is the end-to-end SLA met? |

Backpressure, state size and checkpoint time are the three things that kill Flink jobs in production. Use the RocksDB state backend with incremental checkpoints for large state.

---

## Follow-up questions to rehearse

- **"Why not just query the rides DB with GROUP BY?"** It's an OLTP database serving live traffic; analytical scans would hurt production, and it can't do sub-minute rolling aggregation across all regions efficiently.
- **"Flink was down for an hour. What happens?"** Kafka retains the events. Flink restarts from the last checkpoint and catches up at high throughput. Event-time processing means results are identical to never having gone down, just delayed. Dashboards show stale data meanwhile, so alert on freshness.
- **"An event arrives 2 hours late."** If it's past the state TTL or lateness bound, it goes to the side output and nightly batch fixes it. Present the bound as a deliberate cost/accuracy trade-off.
- **"Add a new dimension, like ride_type."** Add it to the stage B key and the Pinot primary key. That multiplies cardinality, so check it stays manageable (regions × minutes × types is fine).
- **"Alert when a region's cancel rate spikes."** Use a separate Flink job or a Pinot-backed alert that compares the current 15-minute rate with the same hour last week, with a minimum `n` threshold to avoid noise.
- **"Spark Structured Streaming instead?"** It works, especially on Databricks. It's micro-batch, so latency is seconds rather than sub-second, and arbitrary per-key state is clunkier (`flatMapGroupsWithState` / `transformWithState`). Flink is the more natural fit for per-ride state machines.

---

## How to pace it in a 45-minute interview

1. **Requirements and metric definition (5 min):** raise the request-time attribution point here.
2. **Rough scale estimate (2 min).**
3. **High-level diagram (5 min).**
4. **Deep dive on Flink:** state, watermarks, late data (15 min). This is where you win.
5. **Serving and query, why counts not ratios (5 min).**
6. **Exactly-once and reconciliation (5 min).**
7. **Monitoring and trade-offs (remaining time).**

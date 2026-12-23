# Webhook Ingestion System: Design

## 1. Problem, requirements and assumptions

We receive 1 TB of webhook events per day from outside senders. Senders retry, so the same event can arrive more than once.

**Requirements**

- Never lose an event after replying `200`.
- Do not apply the same event twice.
- Keep accepting events while downstream services are down.

**Guarantee:** at-least-once delivery with effectively-once processing. An event may be delivered or attempted several times, but its result is saved once.

**Assumptions** (the brief does not specify these)

| # | Assumption |
|---|---|
| A1 | 1 TB = 10¹² bytes, including headers and retries |
| A2 | Average event is 2 KB. This drives most of the cost |
| A3 | Peak is 5× average, for one hour a day |
| A4 | Every event is counted as unique (worst case) |
| A5 | Archived JSON compresses 4:1 |
| A6 | AWS, US East (N. Virginia), 30-day month |
| A7 | Receipts and order records are each at most 1 KB |
| A8 | Order state can live in DynamoDB, beside the receipts |
| A9 | Raw events are kept for 1 year, then deleted |

## 2. Scale numbers

| Measure | Average | Peak (5×) |
|---|---|---|
| Events per second | ~5,800 | ~29,000 |
| Incoming bandwidth | 11.6 MB/s (93 Mbps) | 58 MB/s (463 Mbps) |

That is 500 million events a day, or 15 billion a month.

| Storage | Size |
|---|---|
| Raw archive, 30 days | 30 TB (7.5 TB compressed) |
| Raw archive, 1 year | 365 TB (~91 TB compressed) |
| Kafka, 7 days × 3 copies | ~22 TB, so provision 32 TB |
| Receipts, 30 days | 15 billion × 200 bytes = 3 TB |

A receipt is about 100 bytes of data plus 100 bytes of DynamoDB overhead.

**Peak delay.** Normal processing capacity is 2× average. If it stayed fixed, a one-hour peak would leave 62.5 million events waiting, delay the last ones by 90 minutes, and take 3 more hours to clear. Auto-scaling to 5× within about 10 minutes cuts the worst delay to about 6 minutes. Senders still get a fast `200` throughout.

## 3. Architecture

```mermaid
flowchart TD
    S[Webhook sender] -->|1. POST| API[Ingest API<br/>Node.js behind load balancer]
    API -->|2. write| K[(Kafka<br/>3 copies, 7 days)]
    API -.->|breaker open or<br/>Kafka write fails| Q[(SQS fallback)]
    API -->|3. 200 once stored| S
    Q -.->|after recovery| K
    K --> A[Archiver]
    A --> S3[(S3 raw archive<br/>and completed list)]
    K --> P[Processor]
    P -->|one transaction| D[(DynamoDB<br/>receipts and orders)]
    P -->|idempotency key| X[External services]
    P -->|completed topic| K
    P -->|failures| R[Retry topic, then DLQ]
    R -->|replay| P
    P -->|over 29 days old| L[Late-event check]
    L -->|look up| S3
    L -->|not completed| P
```

- **Kafka:** a durable log. Reading does not delete events, so the archiver and processor work independently.
- **Receipt:** a record that an event was processed. It is saved in the same transaction as the result, or alone if the event was stale and changed nothing.
- **DLQ (dead-letter queue):** holds events that keep failing, for 30 days.
- **Completed list:** a cheap copy of all receipts in S3, filed by event creation date.

## 4. The path of one event

1. The sender POSTs an event. The API checks its size and signature.
2. Using that sender's settings, the API finds:
   - the **event key**: provider event ID, else business fields, else a hash of the body;
   - the **order ID**, or the event key if there is no order.
3. The API writes the event to Kafka, partitioned by sender and order ID. If Kafka does not confirm within 2 seconds, or the circuit breaker or waiting limit (below) blocks the write, it writes to SQS.
4. **The API returns `200` only after Kafka (at least 2 of 3 copies) or SQS confirms.** If both fail, it returns `503`. So `200` means "safely stored", not "processed".
5. The archiver batches raw events into S3.
6. The processor reads the receipt for this event key and the order's current version, using strongly consistent reads.
   - **Receipt exists:** a duplicate. Go to step 9.
   - **Full-state event that is not newer than the order:** stale. Save the receipt alone, marked `stale`, only if absent. Go to step 9, skipping the external call.
7. It calls any external service, passing the event key as an idempotency key.
8. In **one DynamoDB transaction**, it creates the receipt and updates the order. If any condition fails, DynamoDB cancels both writes and gives a reason for each. The processor acts on those reasons, in this order:
   - **Receipt already exists:** a duplicate. Go to step 9.
   - **Only the version check failed:** the order changed after step 6, so the event is now stale. Save the receipt alone, as in step 6. Go to step 9.
   - **Anything else** (conflict, throttling): save nothing and retry.
9. It publishes the event key to the `completed` topic, then saves its Kafka position. The archiver adds completed keys to S3.

A crash before step 9 finishes means Kafka delivers the event again. The receipt makes that safe.

**Circuit breaker.** At peak, a 2-second wait on every request would leave about 58,000 requests open (29,000 × 2). Each API server therefore has two protections (starting values, to tune in load tests):

- **Waiting limit:** at most 500 Kafka writes may wait at once. Extra events go straight to SQS. This covers the first 2 seconds, before any timeout has been seen.
- **Breaker:** it opens when at least 20 writes, and half of all writes, fail within 5 seconds. Every event then goes straight to SQS. A small test message is sent to Kafka every 10 seconds, and 3 successes in a row close the breaker.

SQS writes have a 1-second timeout and the same waiting limit; beyond either, the API returns `503`.

## 5. Duplicates, ordering and late events

**Duplicates.** The receipt's primary key is `senderId + eventKey`. DynamoDB sends the same key to the same partition every time, so "create only if absent" works across the whole table.

If a slow worker and its replacement both finish the same event, only one transaction succeeds.

**Missing event IDs.** Business fields, such as `orderId + eventType + updatedAt`, are chosen per sender. The body hash is a last resort: two real but identical events would look like duplicates, so every hash match is logged and can be recovered from S3.

**Ordering.** Partitioning by order ID keeps one order's events in *arrival* order. Senders, retries and the SQS fallback can still reorder them, so updates must be safe in any order:

| Event type | Rule |
|---|---|
| Full state ("order is shipped") | Apply only if its version is newer. If stale, leave the order alone and save only the receipt (steps 6 and 8) |
| Change ("add ₹500") | Always apply, once |
| Needs an earlier event ("refunded" before "paid") | Send to retry; alert if the earlier one never arrives |

Payment events are treated as changes, so they are never skipped as stale. If "paid" arrives after "cancelled", we record the payment, keep the status, and start a refund.

**Late events.** Receipts stay in DynamoDB for 30 days. Events created over 29 days ago are also checked against the completed list:

- **Completed:** drop it.
- **Not completed:** process it, even if S3 holds a raw copy. The raw archive proves an event was *received*, not *processed*.

This also covers DLQ replays: a failed event has no receipt, so its replay is processed.

A daily job compares receipts with the completed list. If the check fails, receipt expiry is switched off until it is fixed.

## 6. Failure table

| What breaks | What happens | How we recover |
|---|---|---|
| API server, before storage | No `200` is sent | Sender retries; other servers continue |
| API server, after storage | Sender retries a stored event | Receipt rejects the copy |
| One Kafka broker | Two copies remain | Kafka repairs the third |
| Kafka slow or partly failing | Timed-out and over-limit events go to SQS; some may be in both | Receipt rejects the copies |
| All of Kafka | Breaker opens and events go straight to SQS; processing pauses | Test messages succeed, the breaker closes, and a job moves SQS events to Kafka |
| Kafka and SQS | API returns `503` | Sender retries, or we fetch missed events if it offers that |
| Processor crashes | Its partitions move to another worker | Event is redelivered; receipt prevents a second result |
| Slow worker | Two workers may overlap | Only one transaction succeeds |
| Stale version | Step 6 skips it. If only step 8 catches it, DynamoDB cancels the transaction, including the receipt | Processor saves the receipt alone, so the event stops retrying |
| External service | Processing pauses or retries | Backlog drains; stuck events go to the DLQ within 7 days |
| DynamoDB | Processing stops; intake continues | Kafka holds events for 7 days |
| S3 or archiver | Archiving pauses | Resume from Kafka; receipt expiry off if needed |
| Bad event | Retries fail, then DLQ | Fix the code, then replay with the same event key |

## 7. Key decisions

| Decision | Rejected alternative | Why |
|---|---|---|
| Reply after storage | Reply after processing | Slow services would cause timeouts and more retries |
| | Reply immediately | A crash would lose an accepted event |
| Kafka | SQS as the main queue | No replay after deletion; separate queue per consumer. SQS is simpler to run |
| Circuit breaker and waiting limit | 2-second timeout alone | ~58,000 open requests at peak could exhaust the API servers |
| SQS fallback | Second Kafka cluster | Roughly doubles Kafka cost; may share the same config mistake |
| DynamoDB receipts | Sharded MongoDB | Uniqueness holds only if the shard key prefixes the unique index, and shards must be sized for peak |
| Receipts only | Separate 7-day dedup table | Costs ~$6,500/month and repeats a check that receipts already make |
| Partition by order ID | Event ID | Related events could run at the same time in any order |
| | Customer ID | One large customer could overload a partition |
| Drop only with proof of completion | Check the raw archive | Would lose events that failed and were never processed |
| 30 days of receipts, then S3 | Keep all in DynamoDB | A year is ~182 billion receipts |
| Auto-scale from 2× to 5× | Fixed 5× | Pays for peak capacity all day |

If order data had to stay in MongoDB, receipts should move there too, because both must share one transaction. Both collections would then be sharded by order ID.

## 8. Monitoring and alerts

| Signal | Alert when |
|---|---|
| Age of oldest unprocessed event | Over 15 minutes; urgent at 1 day |
| `503` rate | Above 0.1% for 5 minutes |
| Time to return `200` | 99th percentile over 1 second |
| Kafka circuit breaker | Opens on any server; urgent if open for 5 minutes |
| Waiting Kafka writes | Over 80% of a server's limit |
| SQS fallback | Any real event arrives; urgent if the oldest is still there 15 minutes after Kafka recovers |
| DLQ | Any new event; urgent if unresolved after 7 days |
| Duplicate and hash-match rate | Sudden change for a sender |
| DynamoDB | Throttling, or transaction conflicts rising |
| Archiver delay | Over 1 hour |
| Receipt and completed-list check | Any mismatch |

**Daily SQS fallback test.** Send 100 marked test events through the real fallback path. Check that each one gets `200`, reaches Kafka, is processed, and has one receipt. Send one of them twice to check deduplication. Alert if any step fails or takes over 10 minutes. Test events use a separate test sender.

Once a quarter, block Kafka in staging at peak load and restore it. Check that the breaker opens and closes, and that waiting requests stay within the limit.

## 9. Security

- **Signature check:** compute an HMAC of the *raw* body with the sender's secret and compare in constant time. In Express, keep the raw bytes, because re-created JSON may not match. Failures get `401` and are not stored.
- **Secrets:** kept in AWS Secrets Manager, one per sender. Two can be active during rotation.
- **Limits:** 256 KB per event and a rate limit per sender.
- **Encryption:** TLS in transit; AWS KMS keys for Kafka, SQS, DynamoDB and S3.
- **Access:** private network for everything except the load balancer. Each service gets only the permissions it needs; the API can write events but cannot read the archive.
- **Privacy:** never log event bodies. Archive reads are audited, and raw events are deleted after 1 year.
- **Replays:** only named operators can replay events, and every replay is recorded.

## 10. Total monthly cost

Prices checked December 2026. **[P]** = unit price from an AWS page. **[E]** = unit price or usage is my estimate. All totals depend on the assumptions in section 1.

| Item | Basis | Monthly |
|---|---|---|
| DynamoDB writes [P] | 4 units per event, 2× capacity | $21,650 |
| DynamoDB reads [P] | 2 units per event (receipt and order version), 2× capacity | $2,150 |
| DynamoDB receipt storage [P] | 3 TB | $750 |
| DynamoDB peak scaling [E] | ~$50 per peak hour × 30 | $1,500 |
| **DynamoDB subtotal** | | **~$26,050** |
| Kafka (MSK) [E] | 6 brokers + 32 TB | $5,000 |
| S3, after 1 year [E] | ~91 TB archive + ~7 TB completed list | $2,200 |
| API and workers [E] | 40 vCPU on Fargate, plus peaks | $1,500 |
| Load balancer [E] | One new connection per event | $1,350 |
| Data transfer between zones [E] | | $500 |
| Monitoring and logs [E] | | $500 |
| SQS fallback [E] | Daily tests and short outages | $50 |
| **Total** | | **~$37,150** |

Not included: order storage, backups, staff, support and tax.

A DynamoDB transaction uses 2 write units per item, and we write 2 items. A stale event uses 1 write unit if caught in step 6, or 5 if caught in step 8, because the cancelled transaction is still billed. If events averaged 1 KB, the DynamoDB cost would roughly double. At 10 KB, it would fall to about a fifth, if records still fit in 1 KB. One-year reserved capacity could lower the base cost.

## 11. Known limits and first version

**Known limits**

- If our API is unreachable and the sender never retries, the event is lost.
- The design uses one AWS region, so a regional outage stops intake.
- An external service without idempotency support may receive a repeated call after a crash. If its key has expired, a person must check before replaying.
- Step 6 cannot stop every outdated external call. If two workers overlap on one order, a newer event can be saved after the older one passes step 6 but before its external call. The order stays correct, but the outdated call may still go out.
- Events without a creation time cannot be recognised as late, so their duplicates are caught for only 30 days.
- Peak load needs about 116,000 DynamoDB write units and 58,000 read units per second. The default limits for each are 40,000 per table and 80,000 per account, so we must request an increase.
- All capacity figures need a load test with real events.

**What I would build first**

One sender, running locally in Docker Compose:

1. A Node.js API with signature checks, which returns `200` only after Kafka confirms.
2. One processor writing receipts and orders to DynamoDB Local in one transaction.
3. A retry topic, a DLQ and a replay script.
4. Four tests:
   - send the same event 100 times and expect one result;
   - kill the processor mid-event;
   - deliver "cancelled" before "paid";
   - replay a failed event.

This proves the main guarantee cheaply. Next I would add the S3 archive, the SQS fallback with its circuit breaker, late-event checks, and auto-scaling.

**Price sources:** [DynamoDB](https://aws.amazon.com/dynamodb/pricing/provisioned/), [MSK](https://aws.amazon.com/msk/pricing/), [Fargate](https://aws.amazon.com/fargate/pricing/), [Load balancer](https://aws.amazon.com/elasticloadbalancing/pricing/)

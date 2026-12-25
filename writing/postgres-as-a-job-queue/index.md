---
# \_ is a no-break space: it keeps SKIP LOCKED on one line.
title: "Postgres as a job queue: what SKIP\_LOCKED gets you, and where it stops"
description: 'We ran background jobs on Postgres for two years before adding a broker. Here is the table, the query, the numbers, and the three signs that told us it was time to move part of the load elsewhere.'
date: 2026-09-02
updated: 2026-09-02
topics: [Postgres, Queues, Node.js]
draft: false
summary: 'Two years of running background jobs on Postgres: the table, the query, the numbers, and three signs it was time to move part of the load.'
readMinutes: 11
new: true
feature:
  intro: 'We ran background jobs on Postgres for two years before adding a broker. The whole thing rests on one query, which ten workers can run at once without ever picking the same row:'
  code: 2
  outro: 'The post covers the table, the numbers, and the three signs that told us to move part of the load elsewhere.'
---

## Why not a broker from day one

Every job we had started life as a row anyway: an invoice to render, a webhook to deliver, an export to
build. Putting the job in the same database as the row it concerns buys one thing no broker can offer.
The job and the business change commit in the same transaction. There is no window in which the invoice
exists and the "send invoice" job does not.[^1]

That property removed a whole category of bugs for us. It also meant one less system to run, back up
and get paged for.

## The table

```sql
create table jobs (
  id           bigint generated always as identity primary key,
  queue        text        not null,
  payload      jsonb       not null,
  run_at       timestamptz not null default now(),
  attempts     int         not null default 0,
  max_attempts int         not null default 5,
  locked_at    timestamptz,
  locked_by    text,
  last_error   text
);

create index jobs_ready_idx
  on jobs (queue, run_at)
  where locked_at is null;
```

The partial index matters more than anything else here. Workers only ever look for unlocked rows, so the
index only contains unlocked rows. It stays as small as the backlog, no matter how many jobs are in flight.

## The dequeue

```sql
with next as (
  select id
  from jobs
  where queue = $1
    and run_at <= now()
    and locked_at is null
  order by run_at
  limit $2
  for update skip locked
)
update jobs j
set locked_at = now(),
    locked_by = $3,
    attempts  = attempts + 1
from next
where j.id = next.id
returning j.id, j.payload, j.attempts;
```

`FOR UPDATE` locks the rows the subquery selects. `SKIP LOCKED` tells every other worker running the same
statement to step over those rows instead of waiting for them. Ten workers can run this at once and each
walks away with a different batch. No advisory locks, no leader election.

:::figure:queue-workers:::

## The worker

```ts
async function work(queue: string, handler: Handler) {
  for (;;) {
    const batch = await dequeue(queue, 10, workerId);
    if (batch.length === 0) {
      await sleep(jitter(250));
      continue;
    }
    await Promise.all(batch.map((job) => run(job, handler)));
  }
}

async function run(job: Job, handler: Handler) {
  try {
    await handler(job.payload);
    await sql`delete from jobs where id = ${job.id}`;
  } catch (err) {
    const delay = Math.min(2 ** job.attempts * 1000, 15 * 60_000);
    await sql`
      update jobs
      set locked_at = null,
          locked_by = null,
          run_at = now() + ${delay} * interval '1 millisecond',
          last_error = ${String(err)}
      where id = ${job.id}`;
  }
}
```

> **Note.** Handlers must be idempotent. A worker can die after the side effect and before the delete,
> and the job will run again. A sweeper clears locks older than five minutes and moves jobs past
> `max_attempts` to a `jobs_dead` table.

## The numbers

Measured on a db.r6g.xlarge (4 vCPU, 32 GB), Postgres 16, 400-byte payloads, 16 workers, batches of 10.

| Backlog  |   Throughput | p50 dequeue | p99 dequeue |
| -------- | -----------: | ----------: | ----------: |
| 10k rows | 4,200 jobs/s |      1.8 ms |        6 ms |
| 1M rows  | 3,900 jobs/s |      2.1 ms |        9 ms |
| 10M rows | 3,100 jobs/s |      3.4 ms |       31 ms |

For two years our peak was about 200 jobs a second. We had an order of magnitude of headroom and never
thought about the queue.

## Where it stops

Three things told us the jobs table had reached its limit for one particular workload.

1. **Dead tuples outpaced autovacuum.** A queue table is the worst case for MVCC: every job is an insert,
   an update or two, and a delete. Once usage events pushed us past 3,000 jobs a second sustained, bloat
   grew faster than autovacuum could reclaim it, even with `autovacuum_vacuum_scale_factor = 0.01`.
   Dequeue p99 went from 9 ms to 120 ms in a week.
2. **Fan-out.** A jobs table is a queue, not a log. When three teams wanted to consume the same usage
   events, we were copying rows per consumer.
3. **Long transactions elsewhere.** An analytics query that holds a snapshot open for twenty minutes stops
   vacuum from removing dead job rows for twenty minutes. The queue pays for a query it has never met.

## What we did

We kept Postgres for transactional jobs: invoices, emails, webhooks, about 200 a second. We moved usage
events, the 1.2B-a-month firehose, to Kafka. The jobs table is still there, still small, and still the
first thing I reach for in a new service.

[^1]:
    This is the outbox pattern in its simplest form: write the message in the same transaction as the
    state change, and relay it afterwards.

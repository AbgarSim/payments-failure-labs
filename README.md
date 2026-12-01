# cache-stampede-demo

A payment service checks a merchant's 24-hour volume against a limit before it
accepts a payment. The volume is a sum over the payments table, which is slow,
so the service caches it in Redis for 5 seconds. One large merchant takes 50
payments a second, so its cache key is read constantly.

Every 5 seconds that key expires. Until someone puts the value back, every
limit check misses and runs the same slow aggregate. That is a cache stampede.
This repo reproduces it with Spring Boot, Redis and Postgres, and compares
three ways of dealing with it. Gatling sends the traffic.

## Run

You need Docker, plus JDK 21+ and Maven for the load test.

    docker compose up --build

In a second terminal:

    cd load-test
    mvn gatling:test

This runs the four variants one after another: naive, jitter, locked, stale.
Each gets 50 limit checks a second for 30 seconds on
`/{mode}/merchants/1/volume`, starting from a cold cache. The whole run takes
about two and a half minutes. At the end it prints one table with a row per
variant (database queries, response time percentiles, slow requests) and saves
it to `load-test/target/stampede-report.md`.

Gatling's own HTML report, with a row and response time charts per variant,
goes to `load-test/target/gatling/`.

To run only some of the variants:

    mvn gatling:test -Dmodes=naive,locked

To watch the queries as they happen:

    docker compose logs -f app

## What you should see

Three settings drive the result: the aggregate takes 1 second (`pg_sleep(1)`),
the cache TTL is 5 seconds, and the connection pool has 10 connections.

|        | db queries | slowest response | requests over 800 ms |
|--------|------------|------------------|----------------------|
| naive  | about 160  | about 5 s        | about 160            |
| jitter | about 160  | about 5 s        | about 160            |
| locked | 5 or 6     | about 1 s        | about 60             |
| stale  | 6          | about 1 s        | about 15             |

Each variant gets 1500 requests. Most are cache hits and come back in a few
milliseconds, so the median looks fine in all four. Look at the max and the
upper percentiles. A limit check that takes 5 seconds holds up the payment it
belongs to.

### naive

`getNaive` is cache-aside the way it is usually written: read Redis, on a miss
query Postgres, write the result back.

When the key is gone, the first limit check starts the aggregate. It needs a
second, and in that second 50 more checks arrive, find nothing in Redis and
start the same aggregate. The pool lets them through ten at a time, so the last
one waits about five seconds. Each of them also writes the value back when it
finishes, which pushes the next expiry out to 5 seconds after the last
straggler. In a 30 second run you get three of these, and they show up as three
humps in Gatling's response time chart.

### jitter

`getJitter` is the same code with a TTL between 4 and 6 seconds. Jitter is
meant for many keys that were written at the same moment: it keeps them from
expiring at the same moment. Here there is one key, and it stampedes whenever
it expires, so the numbers match the naive run.

### locked

`getLocked` takes a lock in Redis before going to Postgres
(`SET volume:1:lock 1 NX EX 10`). Whoever gets it runs the aggregate and fills
the cache. Everyone else sleeps 50 ms and reads the cache again. That is one
query per expiry, and nobody waits longer than the query itself.

Callers still wait, though. Every 5 seconds, the checks that arrive during the
rebuild are held until it is done.

The lock is kept as small as possible. It has no owner token, so if a query ever
ran longer than the lock's 10 seconds, a second caller would get in and the
first one would delete a lock it no longer owns. Good enough here, not something
to copy as is.

### stale

`getStale` keeps the value in Redis for a minute and adds a second key,
`volume:1:fresh`, that lives for the usual 5 seconds. Every caller tries
`SET volume:1:fresh 1 NX EX 5`. That works for one caller every 5 seconds, and
that caller refreshes the value in the background. Everyone, that caller
included, gets the value that is already there, so nobody waits for the
aggregate.

The exception is the very first request, when there is no old value to hand
out. The first second of the run behaves like the locked variant, and that is
where the 1 second maximum comes from.

The price is age. Under steady traffic a value can be about 6 seconds old (TTL
plus the query) instead of 5. After a pause in traffic the first caller gets a
value as old as the pause, up to a minute. For a limit check that means a
merchant can run past its limit by whatever it processed in that window.

## Layout

    app/          Spring Boot service, all four variants are in VolumeService
    load-test/    Gatling simulation
    db/init.sql   payment table and 20,000 rows

# dual-write

A transfer service stores a transfer and debits the account in Postgres. Then it
publishes an event to Kafka, and the ledger service books the transfer when the
event arrives. The two have to agree: every stored transfer is in the ledger
once, and the ledger has nothing that was not stored.

No transaction covers a Postgres commit and a Kafka send. Whichever comes first
can go through while the other never happens. That leaves a transfer the ledger
never hears of, or a ledger entry for a transfer that does not exist. This lab
reproduces both with Spring Boot, Postgres and Kafka and compares six versions:
three ways of sending the event that lose or invent transfers, a reconciliation
job that makes things worse, and two that hold, an outbox table and a
reconciliation job with a grace period. Gatling plays the client and kills the
service while it runs.

## Run

You need Docker, plus JDK 21+ and Maven for the load test.

    docker compose up --build

This starts Postgres, Kafka, two instances of the transfer service on ports 8081
and 8082, and the ledger service on port 8083. The ledger service is the same
image started with another Spring profile.

In a second terminal:

    cd load-test
    mvn gatling:test

This runs the six variants one after another: naive, intx, aftercommit, eager,
outbox, reconcile. Each gets 200 transfers of 10.00 a second for 30 seconds on
`/{mode}/transfers`, half to each instance. Every 6 seconds the test kills one
of the two instances with `POST /crash`, four kills per variant, and compose
starts it again. The whole run takes about four minutes. At the end it prints
one table with a row per variant and saves it to
`load-test/target/dual-write-report.md`.

About one transfer in 10 comes from an account that has no money and gets a 422.
Gatling counts that as OK, it is the correct answer. The requests that hit an
instance while it is down are counted as KO. That is expected. Gatling's HTML
report goes to `load-test/target/gatling/`.

To run only some of the variants:

    mvn gatling:test -Dmodes=naive,outbox

To watch an instance die and come back:

    docker compose logs -f app-1

The run leaves its rows in Postgres. To look at transfers the ledger does not
have:

    docker compose exec postgres psql -U demo -d demo -c \
      "select t.mode, t.id, t.amount, t.created_at from transfer t where not exists (select 1 from ledger_entry l where l.transfer_id = t.id) order by t.id limit 10"

## What you should see

Three settings drive the result: the producer collects events for up to 100 ms
before it sends them (`linger.ms`), an instance is killed every 6 seconds, and
one transfer in 10 fails at the debit.

|             | transfers  | lost     | phantom   | reversed  | delivered again | slowest booking |
|-------------|------------|----------|-----------|-----------|-----------------|-----------------|
| naive       | about 4000 | about 20 | 0         | 0         | 0               | about 0.2 s     |
| intx        | about 4000 | about 20 | about 430 | 0         | 0               | about 0.2 s     |
| aftercommit | about 4000 | about 20 | 0         | 0         | 0               | about 0.2 s     |
| eager       | about 4000 | 0        | 0         | about 430 | about 300       | about 1.2 s     |
| outbox      | about 4000 | 0        | 0         | 0         | 0               | about 0.2 s     |
| reconcile   | about 4000 | 0        | 0         | about 430 | 0               | about 3.2 s     |

`transfer` is our side of the story. `ledger_entry` is the ledger's side, in
real life a table in another service's database. Lost is a transfer without a
ledger entry. Phantom is a ledger entry without a transfer. Reversed counts the
entries the reconciliation job took back. Delivered again counts events that
reached the ledger a second time. The ledger in this lab books an event once and
counts the repeats, a ledger without that check would have booked them twice.
Slowest booking is the longest a transfer took to get its ledger entry, among
those that got one.

Each variant gets 6000 requests. About 4000 become transfers: one in 10 is
declined, and the rest hit an instance that was down. How many that is depends
on how fast the instances restart on your machine.

### naive

`transferNaive` commits the transfer and then calls `send()`. That call does not
send anything. It puts the event into the producer's buffer, and a background
thread sends the buffer as a batch, here after up to 100 ms. The request has
returned its 201 by then.

When the instance is killed, the transfers of its last 100 ms are committed and
their events are in a buffer that no longer exists. At this rate that is about 5
per kill and about 20 over the run.

Nothing reports it. The client got a 201 and Postgres has the row. Kafka never
saw the event, so there is no failed send in any log. The ledger is short by
about 200.00 and nobody knows.

A clean shutdown flushes the buffer, so this does not show in an ordinary
deploy. It takes an OOM kill, a node that goes away or a SIGKILL after the grace
period. The 100 ms are a setting of this lab. The default is 5 ms since Kafka
4.0 and was 0 before. That makes the window smaller, it does not close it.

### intx

`transferInTx` calls `send()` inside the database transaction. The usual form of
this is a method with `@Transactional` and a `kafkaTemplate.send()` somewhere in
it, written on the idea that a rollback takes the send back with it. Kafka is
not part of that transaction.

Here the transfer is inserted, the event is sent, and then the debit finds no
money. The exception rolls the insert back and the request gets a 422. The event
is on its way, and the ledger books a transfer that was declined. That is about
430 phantom entries, one for every declined transfer, each with an id that does
not exist in `transfer`.

In this code the send comes before the debit. With JPA you can get that order
without writing it: Hibernate holds the update of the account back until the
commit, so a failed version check or constraint shows up there, after a send
that was the last line of the method.

The kills lose events here too, the same way as in the naive variant.

### aftercommit

`transferAfterCommit` registers a hook that runs after the commit and sends from
there. `@TransactionalEventListener` is the same thing as an annotation. A
transfer that was rolled back sends nothing, so the phantoms are gone.

The lost events are not. After the commit this is the naive variant: the event
goes into the buffer and the buffer dies with the instance. The numbers match
the naive run.

Kafka's own transactions do not change this. Spring can run one alongside the
database transaction, so that a rollback aborts the event as well, but the two
commits still happen one after the other, and an instance that dies between
them leaves one side without the other.

### eager

The eager variant is the intx code, the worst of the three, with a
reconciliation job behind it. `Reconciler` runs next to the ledger once a
second, compares the two tables and repairs the difference in both directions.
A ledger entry without a transfer is reversed. A transfer without a ledger entry
gets its event sent again.

At the end of the run both kinds of break are gone: nothing lost, no phantom
left, about 430 entries reversed. But about 300 events arrived a second time.
The job takes every transfer without an entry for a lost one, and at any moment
a dozen transfers are only on their way, committed with their event still in a
buffer or on the broker. Every sweep sends those again.

The ledger here books an event once, so the repeats do no harm. With a consumer
that lacks that check, the job that was meant to make the two sides agree is the
one that makes them differ.

The other direction is exposed in the same way. An entry that is booked a moment
before its transfer commits gets reversed and stays reversed. That needs a slow
commit and is rare in this run. When it happens, it shows up as a lost transfer
in this row.

### outbox

`transferOutbox` writes the event into an `outbox` table, in the same
transaction as the transfer. Postgres commits both or neither, so there is no
declined transfer with an event and no stored transfer without one. The request
sends nothing.

`OutboxRelay` does the sending. Every 100 ms it takes a batch out of the table,
sends it, and commits the delete after the broker has confirmed every event. It
runs in both instances, and `for update skip locked` lets each of them pass over
the rows the other one is busy with.

When an instance is killed, the events it had not sent are still in the table,
and the other instance sends them a moment later. Nothing is lost, there are no
phantoms, and a transfer is in the ledger within about 200 ms.

What the outbox gives is at least once. A relay that dies after the broker's
confirmation and before its own commit leaves the rows in the table, and they go
out a second time. In this run that window is a few milliseconds wide and the
count is usually 0. When a kill does hit it, a whole batch arrives twice. The
consumer has to cope with repeats, as it does with any Kafka topic.

The variant leaves out what a production version needs on top:

- Order. Two relays send in whatever order they get to the rows, and a batch
  that is rolled back goes out late. If the consumer needs the events of an
  account in order, one relay has to own that account, or the events need a
  sequence number.
- A relay that vanishes without closing its connection, a dead node and not a
  dead process, keeps its rows locked until Postgres gives up on the
  connection. `idle_in_transaction_session_timeout` or TCP keepalives put a
  limit on that.
- The table is polled 10 times a second by every instance, events or not.
  Reading the outbox from the WAL with Debezium does the same job without the
  polling and without the relay code, at the price of running Kafka Connect.

### reconcile

The reconcile variant is the eager one with a grace period of 2 seconds. A
transfer or an entry has to be that old before a missing counterpart counts as a
break. Events arrive within about 200 ms, so nothing that is only on its way
gets touched. Nothing lost, no phantom left, no repeats.

The price is time. A lost transfer reaches the ledger about 3 seconds late, the
grace period plus the wait for the next sweep, and a phantom stays in the ledger
for as long. Until then the two sides disagree. In real life the job runs on
exports of two databases, often once a day, and the 3 seconds become a day.

Reconciliation repairs, it does not prevent. It is also the only thing in this
lab that would notice a break nobody planned for. The outbox variant has no idea
whether the ledger booked what it sent. Systems that move money run both.

The variant leaves out what a production version needs on top:

- It compares ids only. A real reconciliation compares amounts and currencies
  as well, and has to deal with the entries that match in id and differ in
  amount.
- It reads both tables in one query. Two services do not share a database, so
  each side exports its records and the job matches the two exports.
- The grace period counts from the start of the transfer's transaction. A
  transaction that stays open for longer is flagged the moment it commits.
- A break is repaired without a trace. A real job records what it found and
  what it did about it, and somebody looks at the ones it could not repair.

## By hand

A declined transfer that the ledger books anyway. Account 10 has no money:

    curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:8081/intx/transfers \
      -H 'Content-Type: application/json' \
      -d '{"accountId": 10, "amount": 10.00}'

    docker compose exec postgres psql -U demo -d demo -c \
      "select * from ledger_entry order by booked_at desc limit 1"

The request returns 422 and the ledger has a new entry.

A transfer the ledger never hears of. The second call kills the instance while
the event is still in the buffer:

    curl -s -X POST localhost:8081/naive/transfers \
      -H 'Content-Type: application/json' \
      -d '{"accountId": 1, "amount": 10.00}'; curl -s -X POST localhost:8081/crash

    docker compose exec postgres psql -U demo -d demo -c \
      "select t.id, t.mode, l.booked_at from transfer t left join ledger_entry l on l.transfer_id = t.id order by t.id desc limit 1"

The transfer comes back as accepted, and `booked_at` stays empty.

## Layout

    app/          Spring Boot service. The four ways of sending are in TransferService,
                  OutboxRelay and Reconciler are the two jobs, Ledger is the consumer
    load-test/    Gatling simulation
    db/init.sql   account, transfer, ledger_entry and outbox tables

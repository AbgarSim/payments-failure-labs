# idempotency-race-demo

A payment service takes `POST /payments` with an `Idempotency-Key` header. It
charges the card at a processor and then stores the payment. When the client
sends the same key again, the card must not be charged a second time.

The usual way to do this is to look the key up first and store it together with
the result at the end. That works for a retry that arrives after the first
request is done. A retry that arrives while the first request is still at the
processor finds nothing and charges the card again. This repo reproduces that
race with Spring Boot and Postgres and compares three versions of the endpoint.
Gatling plays the client.

## Run

You need Docker, plus JDK 21+ and Maven for the load test.

    docker compose up --build

In a second terminal:

    cd load-test
    mvn gatling:test

This runs the three variants one after another: naive, unique, claim. Each gets
50 payments a second for 20 seconds on `/{mode}/payments`, every payment with
its own key. The client waits 1 second for a response. If none comes, or the
response is not a 201, it sends the same request with the same key again 300 ms
later, up to 5 attempts. The whole run takes about a minute and a half. At the
end it prints one table with a row per variant and saves it to
`load-test/target/idempotency-report.md`.

Gatling counts the attempts that timed out or got a 409 as KO. That is expected,
they are the retries this demo is about. Its HTML report goes to
`load-test/target/gatling/`.

To run only some of the variants:

    mvn gatling:test -Dmodes=naive,claim

To watch the slow processor calls as they happen:

    docker compose logs -f app

The run leaves its rows in Postgres. To look at payments that were charged
twice:

    docker compose exec postgres psql -U demo -d demo -c \
      "select mode, idempotency_key, count(*) from processor_charge group by 1, 2 having count(*) > 1 limit 10"

## What you should see

Two settings drive the result: the processor answers in 100 ms but every 10th
call takes 1.5 seconds, and the client gives up after 1 second.

|        | payments | processor charges | charged twice | payment rows | 409 responses |
|--------|----------|-------------------|---------------|--------------|---------------|
| naive  | 1000     | about 1110        | about 110     | about 1110   | 0             |
| unique | 1000     | about 1110        | about 110     | 1000         | 0             |
| claim  | 1000     | 1000              | 0             | 1000         | about 100     |

`processor_charge` is the processor's side of the story, one row per charge. In
real life that table is at the bank. `payment` is ours.

### naive

`payNaive` is check-then-act: look for a payment with this key, and if there is
none, charge the card and insert the payment.

When a processor call is slow, the client gives up after 1 second and retries at
1.3 seconds. The first request is still waiting for the processor and has not
inserted anything, so the retry finds no payment. It calls the processor, gets
an answer in 100 ms and inserts its payment. At 1.5 seconds the first request
gets its answer and inserts a second one. One payment, two charges, two rows.

Every payment whose first call is slow ends up this way. The number is a bit
over 100 because retries call the processor too and move the count along.

### unique

`payUnique` is the same code on a unique index on the key (in `db/init.sql` the
index skips the naive rows, so both variants can share the table). The second
insert now fails and the service returns the payment that is already there.

The payment table has 1000 rows and looks correct. The processor still charged
about 110 cards twice, because the insert comes after the charge. The constraint
removes the evidence from our side and leaves the double charge with the
customer.

A unique constraint is enough only when everything the request does is in the
same database transaction as the insert, so that the failed insert rolls all of
it back. A call to another system is not.

### claim

`payClaim` inserts the key into `idempotency_key` before it does anything else,
with `on conflict do nothing`. The primary key lets exactly one request insert
the row. That request charges the card, then stores the payment and the response
in one transaction.

A request that did not get the row reads it instead:

- the first request is still in progress: 409, the client tries again later
- it is done: the stored response, same as the first time
- the key came with a different request body: 422

The slow payments now go like this: the retry at 1.3 seconds gets a 409, the
next one at 1.6 seconds gets the stored response. 1000 payments, 1000 charges.

The variant leaves out what a production version needs on top:

- If the service dies between the claim and the end, the key stays IN_PROGRESS
  and every retry gets a 409. The claim needs a timestamp and a rule for taking
  over an old one, and taking over is only safe if the processor accepts an
  idempotency key as well.
- A failed or declined charge has to end the claim too, either by storing the
  error as the response or by releasing the key.
- Old keys are never deleted here.

## By hand

The same key twice at the same moment, which is what a double click does:

    for i in 1 2; do
      curl -s -X POST localhost:8081/naive/payments \
        -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
        -d '{"merchantId": 1, "amount": 10.00}' &
    done; wait

With `naive` both calls return a payment, each with its own id. With `claim` one
returns the payment and the other a 409.

## Layout

    app/          Spring Boot service, all three variants are in PaymentService
    load-test/    Gatling simulation
    db/init.sql   payment, processor_charge and idempotency_key tables

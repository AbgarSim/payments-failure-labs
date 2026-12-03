# daily-limit-bypass

An account may send 1000.00 a day. Before the transfer service accepts a
transfer, it adds up what the account has sent today and checks that the new
amount still fits under the limit. Then it runs a risk check and inserts the
transfer.

That works for transfers that arrive one after another. Transfers that arrive at
the same moment all read the same sum, all find room under the limit, and all
get inserted. Ten transfers of 300.00 sent at once move 3000.00 out of an
account that may send 1000.00. This lab reproduces that with Spring Boot and
Postgres and compares seven versions of the endpoint: the naive one, three fixes
that look right and do not work, and three that hold. Gatling plays the client.

## Run

You need Docker, plus JDK 21+ and Maven for the load test.

    docker compose up --build

This starts Postgres and two instances of the service, on ports 8081 and 8082,
the way it would run behind a load balancer.

In a second terminal:

    cd load-test
    mvn gatling:test

This runs the seven variants one after another: naive, synchronized, forupdate,
repeatable, accountlock, counter, serializable. Each gets 100 bursts, one per
account, 200 ms apart. A burst is 10 transfers of 300.00 sent at the same moment
to `/{mode}/transfers`, five to each instance. Three of them fit under the
limit, so a correct variant accepts 300 of the 1000 transfers and no account
ends up above 900.00. The whole run takes about two and a half minutes. At the
end it prints one table with a row per variant and saves it to
`load-test/target/limit-report.md`.

A transfer that is turned down because of the limit gets a 422. Gatling counts
that as OK, it is the correct answer. Its HTML report goes to
`load-test/target/gatling/`.

To run only some of the variants:

    mvn gatling:test -Dmodes=naive,counter

The run leaves its rows in Postgres. To look at accounts that went over their
limit:

    docker compose exec postgres psql -U demo -d demo -c \
      "select mode, account_id, sum(amount) from transfer group by 1, 2 having sum(amount) > 1000 order by 3 desc limit 10"

## What you should see

Two settings drive the result: the risk check between the limit check and the
insert takes 50 ms, and the 10 transfers of a burst arrive within that time.

|              | accepted | accounts over limit | worst account | retries      | typical response |
|--------------|----------|---------------------|---------------|--------------|------------------|
| naive        | 1000     | 100                 | 3000.00       | 0            | about 60 ms      |
| synchronized | 400      | 100                 | 1200.00       | 0            | about 110 ms     |
| forupdate    | 1000     | 100                 | 3000.00       | 0            | about 60 ms      |
| repeatable   | 1000     | 100                 | 3000.00       | 0            | about 60 ms      |
| accountlock  | 300      | 0                   | 900.00        | 0            | about 160 ms     |
| counter      | 300      | 0                   | 900.00        | 0            | under 10 ms      |
| serializable | 300      | 0                   | 900.00        | 2400 or more | about 200 ms     |

Each variant gets 1000 transfers and 300 is the right number to accept, three
per account. The typical response is the median. For counter that is a
rejection, which is what 7 out of 10 transfers get. An accepted transfer takes
at least the 50 ms of the risk check in every variant.

### naive

`transferNaive` is check-then-act in one transaction: sum up today's transfers,
compare with the limit, run the risk check, insert. The transaction runs at
read committed, the Postgres default.

The transaction does not make the check and the insert one step. It keeps the
other transactions from seeing the insert until the commit, and that is exactly
what goes wrong: all 10 transfers of a burst read the sum before any of them
has committed, all 10 read 0.00, and all 10 insert. Every account ends the run
at 3000.00.

Nothing fails on the way. There is no exception, no lock wait and no violated
constraint. Each transfer is correct on its own.

### synchronized

`transferSynchronized` puts the same code under a lock per account, kept in a
map inside the service. With one instance that would be enough: the transfers
of an account go through one at a time.

There are two instances and each has its own map. Two transfers of the same
account still run at the same moment, one on each side. The first pair reads
0.00 and gets in. The second pair reads 600.00 at most and gets in as well.
Only the third pair sees a sum that is too high. That is four transfers,
1200.00 on a limit of 1000.00.

This variant passes every test that runs against a single instance, and the
overshoot grows with every instance that is added.

### forupdate

`transferForUpdate` tries to lock what it reads. Postgres does not take
`for update` on a sum (`FOR UPDATE is not allowed with aggregate functions`),
so the variant selects today's rows `for update` and adds them up in Java.

At the start of a burst the account has no transfers today. The query returns
no rows and locks none. What would have to be locked is the row another
transfer is about to insert, and a row that is not there yet can't be locked.
The numbers match the naive run.

With rows already there it gets worse. The transfers now wait for each other on
the locked rows, one at a time, and each still adds up only the rows that
existed when its query started. You get the queue and the bypass together.

### repeatable

`transferRepeatable` is the naive code at repeatable read, on the idea that a
stricter isolation level should catch this.

Repeatable read in Postgres is snapshot isolation. Every transaction sees the
data as it was when it started, and when two of them change the same row, the
second one fails with a serialization error. That is what stops a lost update
on a balance column. Here nobody changes a row that somebody else touched. Each
transaction inserts a row of its own, so Postgres sees no conflict and commits
all 10. No error, and 3000.00 again.

This is write skew: transactions read the same data, decide on it and then
write different rows. The rows that would have changed the decision are
phantoms, they are not there at the time of the read.

### accountlock

`transferAccountLock` runs `select id from account where id = ? for update`
before it looks at the transfers. The account row always exists, so there is
always something to lock. The transfers of an account now go through one at a
time, on any number of instances, and each reads the sum after the one before
it has committed.

The price is that queue. The lock is held through the risk check, so an account
gets through 20 transfers a second at most, and a transfer that will be turned
down waits for its turn like the others. That is where the 160 ms come from.
For a personal account this is fine. A merchant account with hundreds of
payments a second would stand still.

The variant also depends on read committed, where every statement gets a fresh
snapshot. At repeatable read the snapshot is taken when the lock statement
starts, which is before the wait, and the sum that follows is as stale as in
the naive variant.

### counter

`transferCounter` keeps a running total per account and day in `daily_usage`
and reserves the amount with one statement:

    update daily_usage set sent = sent + ?
    where account_id = ? and day = current_date and sent + ? <= ?

The check and the increment are the same update. Postgres runs the updates of
one row one after another, and each of them evaluates its `where` against what
the one before it left behind. An update that changes no row means the
transfer does not fit.

The reservation is committed before the risk check. Nothing is locked while the
risk check runs, nobody queues, and a transfer that does not fit is turned down
in a few milliseconds.

The variant leaves out what a production version needs on top:

- A transfer that fails after the reservation has taken room it did not use. It
  has to give the amount back, and if the service died in between, something
  else has to find the reservation and do it.
- The counter is a second copy of the truth. Whatever writes to `transfer`
  without going through it, a reversal or a manual fix, makes the two drift
  apart.
- The day is `current_date` in the time zone of the database. A real limit
  comes with its own definition of a day.

### serializable

`transferSerializable` is the naive code at serializable. Postgres now keeps
track of what every transaction has read. It notices that the transfers of a
burst invalidate each other's sums, lets one of them commit and fails the
others with SQLSTATE 40001.

That is only correct together with the retry loop around it. A transfer that
failed this way was not turned down, it was never decided. It has to run again
from the start, and the start includes the risk check. In a burst of 10 one
transfer gets through per round, which adds up to 24 retries per account and
2400 for the run. When bursts overlap the count goes up further, because
Postgres tracks reads by index page and transfers of different accounts can
then fail each other.

The loop here has no upper limit and no pause between attempts. A production
version needs both. It also has to be sure that everything inside the
transaction can run more than once, and a risk check that calls another system
may not be free the second time.

## By hand

Five transfers of 300.00 for the same account at the same moment:

    curl -X POST localhost:8081/reset

    for i in 1 2 3 4 5; do
      curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:8081/naive/transfers \
        -H 'Content-Type: application/json' \
        -d '{"accountId": 1, "amount": 300.00}' &
    done; wait

With `naive` all five return 201 and the account has sent 1500.00. With
`counter` three return 201 and two return 422.

## Layout

    app/          Spring Boot service, all seven variants are in TransferService
    load-test/    Gatling simulation
    db/init.sql   account, transfer and daily_usage tables

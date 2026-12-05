# payments-failure-labs
 
Runnable reproductions of how payment backends fail under load and during
crashes, with every fix measured, including the ones that look right and don't
work.
 
Each lab is one failure in a small Spring Boot service with Postgres, plus Redis
or Kafka where the failure needs it. Start a lab with `docker compose up --build`,
run `mvn gatling:test` in its `load-test` folder, and the run ends with a table
that compares the naive version with the fixes.
 
## Labs
 
- **[01 Cache stampede](01-cache-stampede)**: when a hot cache key expires, every
  request runs the same slow query at once, and a lock or serving the stale
  value stops that where TTL jitter doesn't.
- **[02 Idempotency-key race](02-idempotency-key-race)**: a key that is checked
  first and stored last misses the retry that arrives while the first request is
  still running, so the card is charged twice until the key is claimed before
  the charge.
- **[03 Daily-limit bypass](03-daily-limit-bypass)**: a limit checked by summing
  today's transfers lets parallel requests through (write skew), and it takes an
  account-row lock, an atomic counter or serializable with retries to stop it.
- **[04 Dual write](04-dual-write)**: committing to Postgres and then sending to
  Kafka loses events when an instance dies and invents them when a transaction
  rolls back, and an outbox or a reconciliation job with a grace period fixes
  both.
 
If you found these labs useful, please consider giving the repo a star. It helps
other people find it.
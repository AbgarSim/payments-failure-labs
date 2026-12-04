create table account (
    id      bigint primary key,
    balance numeric(12, 2) not null
);

-- 100 accounts, every 10th has no money
insert into account (id, balance)
select n, case when n % 10 = 0 then 0 else 1000000 end
from generate_series(1, 100) n;

create table transfer (
    id         bigint generated always as identity primary key,
    mode       text not null,
    account_id bigint not null,
    amount     numeric(12, 2) not null,
    created_at timestamptz not null default now()
);

create index on transfer (mode, created_at);

-- The ledger's side: one row per transfer it was told about.
-- In real life this table is in another service's database.
create table ledger_entry (
    transfer_id bigint primary key,
    mode        text not null,
    amount      numeric(12, 2) not null,
    deliveries  int not null default 1,          -- how often the event arrived
    reversed    boolean not null default false,  -- set by the reconciliation job
    booked_at   timestamptz not null default now()
);

create index on ledger_entry (mode, booked_at);

-- used by the outbox variant only: events that still have to go to Kafka
create table outbox (
    id      bigint generated always as identity primary key,
    payload text not null
);

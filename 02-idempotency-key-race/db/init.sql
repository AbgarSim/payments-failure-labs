create table payment (
    id              bigint generated always as identity primary key,
    mode            text not null,
    idempotency_key text not null,
    merchant_id     bigint not null,
    amount          numeric(12, 2) not null,
    created_at      timestamptz not null default now()
);

create index on payment (idempotency_key);

-- the naive variant runs without this
create unique index payment_key_unique on payment (idempotency_key) where mode <> 'naive';

-- The processor's side: one row per charge it made.
-- In real life this table belongs to the bank and we can't see it.
create table processor_charge (
    id              bigint generated always as identity primary key,
    mode            text not null,
    idempotency_key text not null,
    amount          numeric(12, 2) not null,
    created_at      timestamptz not null default now()
);

create index on processor_charge (idempotency_key);

-- used by the claim variant only
create table idempotency_key (
    key          text primary key,
    request_hash text not null,
    status       text not null, -- IN_PROGRESS or COMPLETED
    response     text,
    created_at   timestamptz not null default now()
);

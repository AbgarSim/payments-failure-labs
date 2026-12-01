create table payment (
    id          bigint generated always as identity primary key,
    merchant_id bigint not null,
    amount      numeric(12, 2) not null,
    created_at  timestamptz not null
);

create index on payment (merchant_id, created_at);

-- two days of payments, 80% of them for merchant 1
insert into payment (merchant_id, amount, created_at)
select case when n % 10 < 8 then 1 when n % 10 = 8 then 2 else 3 end,
       round((1 + random() * 200)::numeric, 2),
       now() - random() * interval '48 hours'
from generate_series(1, 20000) n;

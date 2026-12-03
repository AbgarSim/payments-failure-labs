create table account (
    id          bigint primary key,
    daily_limit numeric(12, 2) not null
);

-- 100 accounts, each may send 1000.00 a day
insert into account (id, daily_limit)
select n, 1000.00
from generate_series(1, 100) n;

create table transfer (
    id         bigint generated always as identity primary key,
    mode       text not null,
    account_id bigint not null,
    amount     numeric(12, 2) not null,
    day        date not null default current_date,
    created_at timestamptz not null default now()
);

create index on transfer (mode, account_id, day);

-- used by the counter variant only: what an account has sent on a day
create table daily_usage (
    account_id bigint not null,
    day        date not null,
    sent       numeric(12, 2) not null,
    primary key (account_id, day)
);

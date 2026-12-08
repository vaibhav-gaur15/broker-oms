-- All money is in paise and all quantities are whole shares, stored as bigint: no floating point
-- anywhere near a balance.

create table accounts (
    id              bigint generated always as identity primary key,
    cash_available  bigint      not null check (cash_available >= 0),
    -- Cash promised to open buy orders. It always equals the sum of orders.blocked_paise of the
    -- account's open buy orders; /internal/invariants checks this.
    cash_blocked    bigint      not null default 0 check (cash_blocked >= 0),
    created_at      timestamptz not null default now()
);

create table holdings (
    account_id      bigint not null references accounts (id),
    symbol          text   not null,
    qty_available   bigint not null check (qty_available >= 0),
    qty_blocked     bigint not null default 0 check (qty_blocked >= 0),   -- promised to open sells
    avg_cost_paise  bigint not null check (avg_cost_paise >= 0),
    primary key (account_id, symbol)
);

create table orders (
    id                   uuid        primary key,
    account_id           bigint      not null references accounts (id),
    idempotency_key      text        not null,
    request_hash         text        not null,
    symbol               text        not null,
    side                 text        not null check (side in ('BUY', 'SELL')),
    type                 text        not null check (type in ('LIMIT', 'MARKET')),
    qty                  bigint      not null check (qty > 0),
    -- For MARKET orders this is the protection price the exchange must not trade beyond.
    limit_price_paise    bigint      not null check (limit_price_paise > 0),
    blocked_paise        bigint      not null default 0 check (blocked_paise >= 0),
    filled_qty           bigint      not null default 0 check (filled_qty >= 0 and filled_qty <= qty),
    filled_value_paise   bigint      not null default 0,
    status               text        not null,
    reject_reason        text,
    cancel_requested     boolean     not null default false,
    created_at           timestamptz not null default now(),
    updated_at           timestamptz not null default now(),
    -- The idempotency guarantee lives here, not in application code.
    unique (account_id, idempotency_key)
);
create index idx_orders_account_created on orders (account_id, created_at desc);

-- Append-only journal of every cash movement. Balances in accounts are the fast path; this is the
-- audit trail that /internal/invariants reconciles them against.
create table ledger_entries (
    id           bigint generated always as identity primary key,
    account_id   bigint      not null references accounts (id),
    order_id     uuid,
    kind         text        not null check (kind in ('DEPOSIT', 'BLOCK', 'RELEASE', 'BUY_DEBIT', 'SELL_CREDIT')),
    amount_paise bigint      not null check (amount_paise > 0),
    created_at   timestamptz not null default now()
);
create index idx_ledger_account on ledger_entries (account_id);

-- Transactional outbox: written in the same transaction as the order, published to Kafka afterwards.
create table outbox (
    id          bigint generated always as identity primary key,
    topic       text        not null,
    msg_key     text        not null,
    payload     text        not null,
    created_at  timestamptz not null default now()
);

-- Exchange events already applied. Kafka delivers at least once; this table makes applying them
-- exactly once.
create table processed_events (
    event_id     text        primary key,
    processed_at timestamptz not null default now()
);

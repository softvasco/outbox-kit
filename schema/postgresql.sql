-- Tables for OutboxKit on PostgreSQL. Safe to run again.

create table if not exists outbox_messages (
    id uuid primary key,
    type varchar(256) not null,
    payload text not null,
    created_at timestamptz not null,
    ordering_key varchar(256),
    trace_parent varchar(55),
    claimed_until timestamptz,
    dispatched_at timestamptz,
    attempts int not null default 0,
    dead_lettered_at timestamptz,
    last_error text);

-- the relay reads pending rows in this order
create index if not exists outbox_messages_pending on outbox_messages (created_at, id)
    where dispatched_at is null and dead_lettered_at is null;

-- and checks each one for an older pending row with the same key
create index if not exists outbox_messages_pending_key on outbox_messages (ordering_key, created_at, id)
    where dispatched_at is null and dead_lettered_at is null;

-- for the retention delete
create index if not exists outbox_messages_dispatched on outbox_messages (dispatched_at)
    where dispatched_at is not null;

create table if not exists inbox_messages (
    message_id varchar(256) not null,
    consumer varchar(256) not null,
    handled_at timestamptz not null,
    primary key (message_id, consumer));

create index if not exists inbox_messages_handled on inbox_messages (handled_at);

create table if not exists parked_messages (
    message_id varchar(256) not null,
    consumer varchar(256) not null,
    type varchar(256) not null,
    payload text not null,
    error text not null,
    parked_at timestamptz not null,
    primary key (message_id, consumer));

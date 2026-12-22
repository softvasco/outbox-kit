-- Tables for OutboxKit on SQL Server. Safe to run again.
-- Filtered indexes need QUOTED_IDENTIFIER on. SqlClient has it on by default, sqlcmd needs -I.

if object_id(N'outbox_messages', N'U') is null
create table outbox_messages (
    id uniqueidentifier primary key,
    type nvarchar(256) not null,
    payload nvarchar(max) not null,
    created_at datetimeoffset not null,
    ordering_key nvarchar(256),
    trace_parent varchar(55),
    claimed_until datetimeoffset,
    dispatched_at datetimeoffset,
    attempts int not null default 0,
    dead_lettered_at datetimeoffset,
    last_error nvarchar(max));

-- the relay reads pending rows in this order
if not exists (select 1 from sys.indexes where object_id = object_id(N'outbox_messages') and name = N'outbox_messages_pending')
create index outbox_messages_pending on outbox_messages (created_at, id)
    where dispatched_at is null and dead_lettered_at is null;

-- and checks each one for an older pending row with the same key;
-- without the two included columns it looks every row up in the table to read a null it already knows
if not exists (select 1 from sys.indexes where object_id = object_id(N'outbox_messages') and name = N'outbox_messages_pending_key')
create index outbox_messages_pending_key on outbox_messages (ordering_key, created_at, id)
    include (dispatched_at, dead_lettered_at)
    where dispatched_at is null and dead_lettered_at is null;

-- for the retention delete
if not exists (select 1 from sys.indexes where object_id = object_id(N'outbox_messages') and name = N'outbox_messages_dispatched')
create index outbox_messages_dispatched on outbox_messages (dispatched_at)
    where dispatched_at is not null;

if object_id(N'inbox_messages', N'U') is null
create table inbox_messages (
    message_id nvarchar(256) not null,
    consumer nvarchar(256) not null,
    handled_at datetimeoffset not null,
    primary key (message_id, consumer));

if not exists (select 1 from sys.indexes where object_id = object_id(N'inbox_messages') and name = N'inbox_messages_handled')
create index inbox_messages_handled on inbox_messages (handled_at);

if object_id(N'parked_messages', N'U') is null
create table parked_messages (
    message_id nvarchar(256) not null,
    consumer nvarchar(256) not null,
    type nvarchar(256) not null,
    payload nvarchar(max) not null,
    error nvarchar(max) not null,
    parked_at datetimeoffset not null,
    primary key (message_id, consumer));

-- Cauce operation log.
--
-- The library owns these two tables and nothing else: business rows stay in the host application's
-- schema, because the host knows its data and Cauce only knows the operations that led to it.

create table if not exists sync_tenants (
  tenant_id text   primary key,
  -- next sequence to hand out. The cursor a replica holds is next_seq - 1, so this column is the
  -- single place that says how far a tenant's log reaches.
  next_seq  bigint not null default 1
);

create table if not exists sync_ops (
  tenant_id   text        not null,
  seq         bigint      not null,
  op_id       text        not null,
  replica_id  text        not null,
  kind        text        not null,
  entity_type text        not null,
  entity_id   text        not null,
  hlc_wall    bigint      not null,
  hlc_counter integer     not null,
  fields      jsonb       not null default '{}'::jsonb,
  received_at timestamptz not null default now(),
  primary key (tenant_id, seq),
  -- The idempotency guarantee lives here, in the database, so two racing pushes of the same
  -- operation cannot both win.
  unique (tenant_id, op_id)
);

-- Pulls read a tenant's log in sequence order after a cursor; this index is that query.
create index if not exists sync_ops_tenant_seq on sync_ops (tenant_id, seq);

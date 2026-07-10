-- snapshots.sql — A2A Mesh Snapshot Store migration.
-- Lightweight signed state digests (tamper-evident, Ed25519).
-- Mirrors what SRC/Application/snapshot_store.py reads/writes.
-- captured_at (text) is the timestamp signed INTO the body — stored verbatim
-- so verification can reconstruct the exact signed bytes. created_at is the
-- DB insert time; the two are deliberately separate.

create table if not exists snapshots (
    id               bigint generated always as identity primary key,
    execution_id     text        not null,
    head_hash        text        not null,
    status           text        not null,
    event_count      integer     not null,
    captured_at      text        not null,
    snapshot_sha256  text        not null,
    signature        text        not null,
    public_key       text,
    algorithm        text        not null default 'Ed25519',
    created_at       timestamptz not null default now()
);

create index if not exists snapshots_execution_id_created_idx
    on snapshots (execution_id, created_at desc);

grant select, insert on snapshots to anon, authenticated, service_role;
grant usage, select on all sequences in schema public
    to anon, authenticated, service_role;
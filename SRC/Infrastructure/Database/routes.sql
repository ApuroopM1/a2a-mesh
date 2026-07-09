-- routes.sql -- A2A Mesh Route Service migration.
-- Persisted, versioned, reusable workflow templates ("routes").
-- Schema mirrors what SRC/Application/route_store.py reads/writes:
--   writes: route_id, version, steps, compensation_map
--   reads: "*" (incl. created_at, which the app never writes --> DB-defaulted)
-- version is app-computed (max+1 per route_id), NOT serial; the
-- unique(route_id, version) constraint is the race guard.

create table if not exists routes (
    id               bigint generated always as identity primary key,
    route_id         text        not null,
    version          integer     not null,
    steps            jsonb       not null,
    compensation_map jsonb       not null default '{}'::jsonb,
    created_at       timestamptz not null default now(),
    unique (route_id, version)
);

-- Hot path: every read filters by route_id, usually ordered by version desc.
create index if not exists routes_route_id_version_idx
    on routes (route_id, version desc);

-- Grants (match the roles the shared supabase client connects as).
grant select, insert on routes to anon, authenticated, service_role;
grant usage, select on all sequences in schema public
    to anon, authenticated, service_role;
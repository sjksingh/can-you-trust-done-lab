-- Made-up data only. Tenant 42 is purged. Tenant 7 is silent. Tenants 1-3 are written to during every run.
create table orders (
  id bigint primary key, tenant_id int not null, customer text not null, amount numeric(12,2) not null,
  note text not null, client_ref uuid unique, created_at timestamptz not null);
-- Clean copy. Every run starts by copying it back into orders.
create table seed_orders (like orders);
insert into seed_orders
select g, case when g % 7 < 5 then 42 when g % 14 = 5 then 7 else 1 + (g / 7 % 3)::int end,
       'customer-' || md5(g::text), (g % 9973) / 100.0, repeat(md5((g * 31)::text), 4), null::uuid,
       timestamptz '2026-01-01 00:00:00+00' + g * interval '1 minute'
from generate_series(1, 70000) g;
create index on orders (tenant_id, id);
create sequence orders_new_id start 1000000;

-- Archive design A
create table archive_orders (purge_id text not null, batch_no int not null, h text not null, r jsonb not null,
  id bigint not null, primary key (purge_id, id));
create index on archive_orders (purge_id, batch_no);

-- The baseline's memory, kept in the data database
create table purge_job (purge_id text primary key, tenant_id int not null, max_id bigint not null, planned bigint not null,
  status text not null, requested_at timestamptz not null default clock_timestamp(), approved_at timestamptz);
create table purge_batch (purge_id text, batch_no int, lo bigint, hi bigint, planned int, done boolean not null default false,
  primary key (purge_id, batch_no));

-- Audit: every delete on orders, by tenant. The worker does not know about it.
create table delete_audit (n bigserial primary key, at timestamptz not null, tenant_id int not null, rows bigint not null);
create function audit_delete() returns trigger language plpgsql as $$
begin
  insert into delete_audit(at, tenant_id, rows) select clock_timestamp(), tenant_id, count(*) from gone group by tenant_id;
  return null;
end $$;
create trigger orders_audit after delete on orders referencing old table as gone for each statement execute function audit_delete();

create table marker (note text primary key, at timestamptz not null default clock_timestamp());
analyze;

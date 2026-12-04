-- Shotinerary server: one row per "Find photo spots" search.
-- Only the server function (service role) reads or writes this table: row level security is on with no policies,
-- so the publishable key in the app can't touch it directly.
create table if not exists public.searches (
  id uuid primary key default gen_random_uuid(),
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  status text not null default 'running',      -- running | done | error
  city text,
  country text,
  want text,
  prompt text not null,
  web boolean not null default true,
  blocks jsonb not null default '[]'::jsonb,    -- the AI's work so far, kept so a long search can carry on in the next step
  steps int not null default 0,
  searches int not null default 0,              -- web searches used
  cost numeric not null default 0,              -- US dollars, estimated from usage
  result jsonb,
  error text,
  detail text
);
alter table public.searches enable row level security;
create index if not exists searches_created_at on public.searches (created_at);
alter table public.searches add column if not exists effort text not null default 'medium';
alter table public.searches add column if not exists kind text not null default 'spots';  -- spots (Find photo spots) | ask (Find this spot)
alter table public.searches add column if not exists container text;  -- the AI's workspace for this search, so a long search carries on in the same one
create index if not exists searches_city on public.searches (lower(city));  -- shared search memory looks searches up by city
alter table public.searches add column if not exists pv int not null default 1;  -- which version of the app's search request made it (subject searches)
alter table public.searches add column if not exists retries text not null default '';  -- safety-net retries already used (busy, restarted)
alter table public.searches add column if not exists note text;  -- what the running step is doing (heartbeat), for diagnosing
alter table public.searches add column if not exists partial jsonb;  -- spots finished so far while it writes, shown on the phone as they come in
-- Newer Supabase projects don't expose new tables automatically: let the server role (only) use it.
grant select, insert, update, delete on public.searches to service_role;
revoke all on public.searches from anon, authenticated;
notify pgrst, 'reload schema';
alter table public.searches add column if not exists place text;  -- the city's identity (name|country|state), so other names for the same city share a saved search
create index if not exists searches_place on public.searches (place text_pattern_ops);
notify pgrst, 'reload schema';
alter table public.searches add column if not exists device text;  -- a random id each phone makes for itself (no name or account), for the 10-a-day-per-phone limit (4 Dec 2026)
create index if not exists searches_device on public.searches (device, created_at);
notify pgrst, 'reload schema';
alter table public.searches add column if not exists quick jsonb;  -- quick first spots, shown while the deep search runs and kept at the top (4 Dec 2026)
notify pgrst, 'reload schema';

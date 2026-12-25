#!/usr/bin/env python3
"""The depot demo's tables: `trucks` (five seeded), `places`, `shipment_settings` (one per truck)
and `sensor_acks`, all published.

    examples/14-depot/load_trucks.py                     # the local database
    ADMIN_DATABASE_URL=postgresql://… examples/14-depot/load_trucks.py   # a remote one (Supabase)
    examples/14-depot/load_trucks.py --check             # everything in a transaction, rolled back

Each truck is based at a depot: the charge point nearest one town, so `charge_points`
(examples/08-map/load_chargers.py) must be loaded first. `plan` holds one register, `leg`:
the trip under way, {from, stops, to, started_at}, written when a route is traced.

`places` are the destinations that are not chargers: a tap on the map, away from any
charger, drafts one, and the page inserts it when the route through it is traced. They
live in their own table so that a reload of the chargers never touches them.

A shipment's cold-chain decisions: its `target` and `max_temp` (°C), and the reasons given for a
silent probe, one per outage (`silent_since` is the probe's last reading). A reason is never
empty, and once given it cannot be changed: PostgreSQL refuses both, whoever writes. Its author,
`acked_by`, is the writer's principal, never a value from the page; a writer may neither sign as
someone else nor withdraw a reason, its own included. Only an administrator may tombstone one.
`test_acks.py` checks these rules in a scratch database.

All public, and writable from the edge. Run it again at any time: the tables and their
publication are checked, a truck already there keeps its plan, and places are kept.
"""
import argparse, os, subprocess, sys

PSQL = os.environ.get("ZB_PSQL", "/opt/homebrew/opt/postgresql@18/bin/psql")
PUB = os.environ.get("BRIDGE_CDC_PUBLICATION", "my_pub")

# (id, name, the town its depot is nearest to, lat, lng)
TRUCKS = [
    ("truck-1", "Truck 1", "Nantes", 47.2184, -1.5536),
    ("truck-2", "Truck 2", "Angers", 47.4784, -0.5632),
    ("truck-3", "Truck 3", "Saint-Nazaire", 47.2735, -2.2138),
    ("truck-4", "Truck 4", "Cholet", 47.0600, -0.8790),
    ("truck-5", "Truck 5", "La Roche-sur-Yon", 46.6705, -1.4260),
]

DDL = """
CREATE TABLE IF NOT EXISTS public.trucks (
  id          text PRIMARY KEY,                                 -- 'truck-1'
  name        text NOT NULL,
  depot       uuid NOT NULL REFERENCES public.charge_points (id),
  plan        jsonb,                                            -- the traced route, or null
  updated_at  timestamptz NOT NULL DEFAULT now(),
  deleted_at  timestamptz
);

-- A destination that is not a charger. The key is minted by the page that adds it.
CREATE TABLE IF NOT EXISTS public.places (
  id          uuid PRIMARY KEY,
  label       text NOT NULL,
  lat         double precision NOT NULL,
  lng         double precision NOT NULL,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  deleted_at  timestamptz
);

-- One shipment per truck in this demo: the settings follow the shipment, not the truck.
CREATE TABLE IF NOT EXISTS public.shipment_settings (
  id          text PRIMARY KEY,                                 -- 'SH-truck-1'
  truck_id    text NOT NULL REFERENCES public.trucks (id),
  target      real NOT NULL DEFAULT -18 CHECK (target BETWEEN -30 AND 10),
  max_temp    real NOT NULL DEFAULT -17 CHECK (max_temp BETWEEN -30 AND 10),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  deleted_at  timestamptz
);

-- Why a probe is silent, given by whoever saw it. Only added: the key is minted by the page.
CREATE TABLE IF NOT EXISTS public.sensor_acks (
  id            uuid PRIMARY KEY,
  shipment_id   text NOT NULL REFERENCES public.shipment_settings (id),
  sensor_id     text NOT NULL,                                  -- 'truck-1/temp-2'
  silent_since  timestamptz NOT NULL,                           -- this outage, not the next
  reason        text NOT NULL CHECK (length(btrim(reason)) BETWEEN 3 AND 200),
  acked_at      timestamptz NOT NULL,                           -- the tap, maybe offline
  updated_at    timestamptz NOT NULL DEFAULT now(),
  deleted_at    timestamptz
);
-- Who gave the reason: the writer's principal, set by sensor_acks_author, never the page's data.
ALTER TABLE public.sensor_acks ADD COLUMN IF NOT EXISTS acked_by text;

-- A reason given is history: only its tombstone may change, and only by an administrator.
CREATE OR REPLACE FUNCTION public.sensor_acks_kept() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF (NEW.shipment_id, NEW.sensor_id, NEW.silent_since, NEW.reason, NEW.acked_at, NEW.acked_by)
     IS DISTINCT FROM (OLD.shipment_id, OLD.sensor_id, OLD.silent_since, OLD.reason, OLD.acked_at, OLD.acked_by) THEN
    RAISE EXCEPTION 'a reason given for a silent probe cannot be changed';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS sensor_acks_kept ON public.sensor_acks;
CREATE TRIGGER sensor_acks_kept BEFORE UPDATE ON public.sensor_acks
  FOR EACH ROW EXECUTE FUNCTION public.sensor_acks_kept();

-- A write through the bridge carries zb.principal, taken from the mutation subject that NATS pins
-- to the writer's JWT name: the author is stamped from it, a different author is refused, and
-- nothing a writer sends may change an acknowledgement afterwards, its own included (a driver
-- cannot retract one; a client delete is an UPDATE of deleted_at). An administrator in psql has no
-- principal and may tombstone one. The sweeper's reaping is a DELETE, which this does not see.
-- 42501 is a permanent refusal for the bridge: the page gets its verdict at once.
CREATE OR REPLACE FUNCTION public.sensor_acks_author() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p text := nullif(current_setting('zb.principal', true), '');
BEGIN
  IF p IS NULL THEN RETURN NEW; END IF;
  IF TG_OP = 'UPDATE' THEN
    RAISE EXCEPTION 'an acknowledgement cannot be changed or withdrawn' USING ERRCODE = '42501';
  END IF;
  IF NEW.acked_by IS NOT NULL AND NEW.acked_by <> p THEN
    RAISE EXCEPTION 'an acknowledgement is signed by its writer, not %', NEW.acked_by USING ERRCODE = '42501';
  END IF;
  NEW.acked_by := p;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS sensor_acks_author ON public.sensor_acks;
CREATE TRIGGER sensor_acks_author BEFORE INSERT OR UPDATE ON public.sensor_acks
  FOR EACH ROW EXECUTE FUNCTION public.sensor_acks_author();
"""


def enable(table: str, reason: str) -> str:
    return f"""
SELECT step || ':' || status || ' ' || coalesce(detail, '')
FROM zebridge_enable('public.{table}'::regclass,
  writable => true, version_col => 'updated_at', tombstone_col => 'deleted_at',
  public_reason => '{reason}', publication => '{PUB}', dry_run => false)
WHERE status = 'ERROR'"""

# The nearest live charge point to each town, by squared degrees (scaled for the latitude):
# good enough to pick a depot, and it needs nothing but the lat/lng columns.
SEED = "INSERT INTO public.trucks (id, name, depot)\nVALUES\n" + ",\n".join(
    f"  ('{i}', '{n}', (SELECT id FROM public.charge_points WHERE deleted_at IS NULL "
    f"ORDER BY power(lat - {lat}, 2) + power((lng - {lng}) * cos(radians({lat})), 2) LIMIT 1))"
    for i, n, _, lat, lng in TRUCKS
) + "\nON CONFLICT (id) DO NOTHING;\n" + """
INSERT INTO public.shipment_settings (id, truck_id) SELECT 'SH-' || id, id FROM public.trucks
ON CONFLICT (id) DO NOTHING;
"""

LIST = """
SELECT t.id || '  ' || t.name || '  depot: ' || c.title || coalesce(' (' || c.town || ')', '')
       || coalesce('  to: ' || (t.plan #>> '{leg,v,to,label}'), '')
FROM public.trucks t JOIN public.charge_points c ON c.id = t.depot
WHERE t.deleted_at IS NULL ORDER BY t.id;
SELECT 'places: ' || count(*) FROM public.places WHERE deleted_at IS NULL;
"""


def pg_env() -> dict:
    """ADMIN_DATABASE_URL as libpq's variables, so the password never reaches psql's
    command line; unset, the local database."""
    url = os.environ.get("ADMIN_DATABASE_URL")
    if not url:
        return {**os.environ, "PGHOST": "127.0.0.1", "PGPORT": "5432", "PGUSER": "postgres", "PGDATABASE": "postgres"}
    from urllib.parse import urlsplit, unquote, parse_qs
    u = urlsplit(url)
    env = {**os.environ, "PGHOST": u.hostname or "", "PGPORT": str(u.port or 5432),
           "PGUSER": unquote(u.username or ""), "PGDATABASE": (u.path or "/postgres").lstrip("/") or "postgres"}
    if u.password:
        env["PGPASSWORD"] = unquote(u.password)
    if "sslmode" in (q := parse_qs(u.query)):
        env["PGSSLMODE"] = q["sslmode"][0]
    return env


def psql(sql: str) -> str:
    r = subprocess.run([PSQL, "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql],
                       capture_output=True, text=True, env=pg_env())
    if r.returncode != 0:
        sys.exit(r.stderr.strip())
    return r.stdout.strip()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true", help="run everything in a transaction and roll it back")
    a = ap.parse_args()

    if psql("SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename = 'charge_points'") != "1":
        sys.exit("no public.charge_points: load the chargers first (examples/08-map/load_chargers.py --create)")

    # One transaction: the tables, their publication and the seed land together, or not at
    # all. A refused zebridge_enable raises, so nothing half-done is left behind.
    guard = "".join(f"""
DO $$ DECLARE refusal text; BEGIN
  SELECT string_agg(r, '; ') INTO refusal FROM ({enable(t, reason)}) AS e(r);
  IF refusal IS NOT NULL THEN RAISE EXCEPTION 'zebridge_enable refused {t}: %', refusal; END IF;
END $$;""" for t, reason in [("trucks", "the depot demo''s trucks"), ("places", "the depot demo''s places"),
                  ("shipment_settings", "the depot demo''s cold-chain settings"), ("sensor_acks", "the depot demo''s reasons for a silent probe")])
    script = "BEGIN;\n" + DDL + guard + "\n" + SEED + LIST + ("ROLLBACK;" if a.check else "COMMIT;")
    out = psql(script)
    print("\n".join(l for l in out.splitlines() if l.strip()))
    print("(--check: rolled back, nothing kept)" if a.check else "trucks, places, shipment_settings, sensor_acks: published — public, writable from the edge")


if __name__ == "__main__":
    main()

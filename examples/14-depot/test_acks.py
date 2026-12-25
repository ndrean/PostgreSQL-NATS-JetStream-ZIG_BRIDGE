#!/usr/bin/env python3
"""The rules on `sensor_acks` (load_trucks.py), checked in a scratch database that is dropped afterwards.

    examples/14-depot/test_acks.py        # needs the local PostgreSQL (127.0.0.1:5432, user postgres)

Each write is the statement the bridge sends for a client mutation, under the principal the bridge sets
from the mutation subject: an insert is `INSERT … ON CONFLICT (id) DO UPDATE … WHERE stored.version <
incoming`, a delete on a table with a tombstone is an UPDATE of `deleted_at`. The sweeper reaps with a
DELETE under its own principal, `zb_sweeper`. Exits 1 on the first rule that does not hold.
"""
import os, subprocess, sys, uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from load_trucks import DDL, PSQL

DB = f"zb_acks_{uuid.uuid4().hex[:8]}"
ENV = {**os.environ, "PGHOST": "127.0.0.1", "PGPORT": "5432", "PGUSER": "postgres"}


def psql(sql: str, db: str = DB) -> subprocess.CompletedProcess:
    return subprocess.run([PSQL, "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", sql],
                          capture_output=True, text=True, env=ENV)


def as_writer(principal: str | None, sql: str) -> subprocess.CompletedProcess:
    """One transaction under a principal, as the bridge runs a write (set_config is_local => true)."""
    who = f"SELECT set_config('zb.principal', '{principal}', true);" if principal else ""
    return psql(f"BEGIN; {who} {sql} COMMIT;")


def upsert(ack: str, version: str, acked_by: str | None = None) -> str:
    cols, vals = "id, shipment_id, sensor_id, silent_since, reason, acked_at, updated_at", \
        f"'{ack}', 'SH-t', 't/temp-1', '2026-12-25 10:00Z', 'door left open', '2026-12-25 10:05Z', '{version}'"
    if acked_by:
        cols, vals = cols + ", acked_by", vals + f", '{acked_by}'"
    return (f"INSERT INTO public.sensor_acks ({cols}) VALUES ({vals}) ON CONFLICT (id) DO UPDATE SET "
            "reason = EXCLUDED.reason, updated_at = EXCLUDED.updated_at "
            "WHERE sensor_acks.updated_at < EXCLUDED.updated_at;")


def tombstone(ack: str) -> str:
    return f"UPDATE public.sensor_acks SET deleted_at = now(), updated_at = now() WHERE id = '{ack}';"


def expect(name: str, r: subprocess.CompletedProcess, refused: bool):
    if refused and (r.returncode == 0 or "42501" not in r.stderr and "cannot be changed" not in r.stderr
                    and "signed by its writer" not in r.stderr):
        sys.exit(f"FAIL {name}: expected a refusal, got rc={r.returncode} {r.stderr.strip()}")
    if not refused and r.returncode != 0:
        sys.exit(f"FAIL {name}: {r.stderr.strip()}")
    print(f"ok   {name}")


def value(sql: str) -> str:
    r = psql(sql)
    if r.returncode != 0:
        sys.exit(r.stderr.strip())
    return r.stdout.strip().splitlines()[-1] if r.stdout.strip() else ""


def main():
    r = psql(f"CREATE DATABASE {DB}", db="postgres")
    if r.returncode != 0:
        sys.exit(r.stderr.strip())
    try:
        setup = psql("CREATE TABLE public.charge_points (id uuid PRIMARY KEY);"
                     "INSERT INTO public.charge_points VALUES ('00000000-0000-0000-0000-000000000001');"
                     + DDL +
                     "INSERT INTO public.trucks (id, name, depot) VALUES ('t', 'T', '00000000-0000-0000-0000-000000000001');"
                     "INSERT INTO public.shipment_settings (id, truck_id) VALUES ('SH-t', 't');")
        if setup.returncode != 0:
            sys.exit(setup.stderr.strip())
        a = str(uuid.uuid4())

        expect("alice acknowledges: accepted", as_writer("alice", upsert(a, "2026-12-25 10:05Z")), refused=False)
        if (got := value(f"SELECT acked_by FROM public.sensor_acks WHERE id = '{a}'")) != "alice":
            sys.exit(f"FAIL the author is stamped from the principal: acked_by = {got!r}")
        print("ok   acked_by = alice, from the principal")
        expect("the same write delivered again: no change, no refusal", as_writer("alice", upsert(a, "2026-12-25 10:05Z")), refused=False)
        expect("bob signs as alice: refused", as_writer("bob", upsert(str(uuid.uuid4()), "2026-12-25 10:06Z", acked_by="alice")), refused=True)
        expect("bob overwrites alice's acknowledgement: refused", as_writer("bob", upsert(a, "2026-12-25 11:00Z")), refused=True)
        expect("bob withdraws alice's acknowledgement: refused", as_writer("bob", tombstone(a)), refused=True)
        expect("alice withdraws her own: refused", as_writer("alice", tombstone(a)), refused=True)
        if value(f"SELECT deleted_at IS NULL AND reason = 'door left open' FROM public.sensor_acks WHERE id = '{a}'") != "t":
            sys.exit("FAIL the acknowledgement changed after the refusals")
        print("ok   the acknowledgement is unchanged")
        expect("an administrator (no principal) tombstones it: allowed", as_writer(None, tombstone(a)), refused=False)
        psql(f"UPDATE public.sensor_acks SET deleted_at = now() - interval '30 days' WHERE id = '{a}'")
        expect("the sweeper reaps it (DELETE as zb_sweeper)", as_writer(
            "zb_sweeper", "DELETE FROM public.sensor_acks WHERE deleted_at < now() - interval '7 days';"), refused=False)
        if value(f"SELECT count(*) FROM public.sensor_acks WHERE id = '{a}'") != "0":
            sys.exit("FAIL the sweeper's DELETE did not reap the tombstoned acknowledgement")
        print("ok   reaped")
        print("all sensor_acks rules hold")
    finally:
        psql(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)", db="postgres")


if __name__ == "__main__":
    main()

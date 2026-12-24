#!/usr/bin/env python3
"""The writer role must be bound by row-level security, or the bridge does not start.

Every principal's write runs as ONE role, the writer, with `zb.principal` set in its
transaction, and the tenant policies are all that keeps alice (acme) out of globex's rows.
Four things switch them off without an error: the role is a superuser, has BYPASSRLS, owns
a writable tenant-scoped table that is not FORCE ROW LEVEL SECURITY, or the table's
row-level security is disabled. `CREATE USER … NOBYPASSRLS` in init.write only runs when the
role does not exist yet, so none of these was ever checked again (src/writer_rls.zig).

On a private stack (own database, roles, nats-server; recreate_recovery.Stack), with a
writable tenant-scoped table:

  0  the hole, in the database: as the writer, alice's INSERT of a globex row is refused by
     the policy; the same INSERT after ALTER ROLE … BYPASSRLS goes in. Nothing errs.
  A  control: the bridge starts and says the writer is bound.
  B  BYPASSRLS: the bridge refuses to start (exit non-zero, the role named) and
     `bridge --diagnose` counts it.
  D  row-level security disabled on the table: refused.
  C  the writer owns the table: refused; the same with FORCE ROW LEVEL SECURITY: it starts.

Each case restores what it changed, except C, which runs last. ZB_BRIDGE_BIN picks the build; ZB_PG_PORT the
PostgreSQL (a superuser `postgres` on 127.0.0.1, wal_level=logical).

Usage: scripts/scenarios/.venv/bin/python scripts/scenarios/writer_rls.py
"""

import os, pathlib, subprocess, sys, tempfile, time

import zb
from hub_fallback_stage2 import port
from recreate_recovery import Stack, T

PG_PORT = int(os.environ.get("ZB_PG_PORT", "5432"))
failed = 0


def check(ok, label):
    global failed
    (zb.ok if ok else zb.bad)(label)
    failed += not ok


def as_writer(stack, sql):
    """One statement as the writer role, alice's principal set as the bridge sets it."""
    w = stack.name + "_w"
    r = subprocess.run([zb._psql_binary(), "-X", "-h", "127.0.0.1", "-p", str(PG_PORT), "-U", w, "-d", stack.name, "-Atq",
                        "-v", "ON_ERROR_STOP=1", "-c",
                        f"BEGIN; SELECT set_config('zb.principal', 'alice', true); {sql}; COMMIT;"],
                       env=dict(os.environ, PGPASSWORD="x"), capture_output=True, text=True)
    return r.returncode == 0, (r.stderr or r.stdout).strip()


def boot(stack, label, timeout=60):
    """Start a bridge and wait until its mutation lanes start or it exits. → (started, log)."""
    stack.bridges += 1
    stack.http_port = port()
    env = dict(stack.env, **({"ZB_FEED_RESTART": "1"} if stack.bridges == 1 else {}))
    stack.spawn(label, [str(stack.bridge_bin), "--pub", "rr_pub", "--slot", stack.name + "_slot",
                        "--port", str(stack.http_port)], env)
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        text = open(stack.log(label), errors="replace").read()
        # The writer is checked after replication starts, before the mutation lanes.
        if "Mutation listener lane(s) started" in text:
            stack.bridge_down(label)
            return True, text
        if stack.procs[label].poll() is not None:
            code = stack.procs.pop(label).returncode
            return False, text + f"\n(exit {code})"
        time.sleep(0.2)
    stack.bridge_down(label)
    raise RuntimeError(f"{label}: neither started nor exited within {timeout}s (a hang)\n" + text[-1500:])


def refused(stack, label, needle):
    started, text = boot(stack, label)
    check(not started and "refusing to start" in text and needle in text,
          f"{label}: refused to start, naming it ('{needle}')" if not started else f"{label}: STARTED with the writer unbound")
    if started or needle not in text:
        print("\n".join("      " + l for l in text.splitlines()[-12:]))


def main():
    with tempfile.TemporaryDirectory(prefix="zb-wrls-") as folder:
        stack = Stack(pathlib.Path(folder), "wrls", 60, {}, pg_port=PG_PORT)
        try:
            stack.start({"alice": "acme", "bob": "globex"})
            stack.create_table({"acme": 1, "globex": 1}, "w")
            w = stack.name + "_w"
            stack.sql(f"ALTER ROLE {w} PASSWORD 'x'", "postgres")  # as_writer logs in with it

            # ── 0. the hole itself, with no bridge ────────────────────────────────
            row = f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('{{id}}', 'globex', 'written by alice')"
            ok, err = as_writer(stack, row.format(id="x-1"))
            check(not ok and "row-level security" in err, f"0: alice cannot write a globex row as the writer ({err.splitlines()[0] if err else 'accepted'})")
            stack.sql(f"ALTER ROLE {w} BYPASSRLS", "postgres")
            ok, err = as_writer(stack, row.format(id="x-2"))
            check(ok, "0: with BYPASSRLS the same write goes in, with no error — the hole the boot check closes")
            stack.sql(f"DELETE FROM public.{T} WHERE id = 'x-2'; ALTER ROLE {w} NOBYPASSRLS")

            # ── A. control ────────────────────────────────────────────────────────
            started, text = boot(stack, "A_control")
            check(started and "is bound by row-level security" in text, "A: the bridge starts and says the writer is bound")

            # ── B. BYPASSRLS ──────────────────────────────────────────────────────
            stack.sql(f"ALTER ROLE {w} BYPASSRLS", "postgres")
            refused(stack, "B_bypassrls", "has BYPASSRLS")
            d = subprocess.run([str(stack.bridge_bin), "--diagnose", "--pub", "rr_pub", "--slot", stack.name + "_slot"],
                               env=stack.env, capture_output=True, text=True, timeout=120)
            out = d.stdout + d.stderr
            check(d.returncode == 1 and "has BYPASSRLS" in out, f"B: --diagnose reports it (exit {d.returncode})")
            stack.sql(f"ALTER ROLE {w} NOBYPASSRLS", "postgres")

            # ── D. row-level security disabled ────────────────────────────────────
            stack.sql(f"ALTER TABLE public.{T} DISABLE ROW LEVEL SECURITY")
            refused(stack, "D_rls_disabled", "row-level security is disabled")
            stack.sql(f"ALTER TABLE public.{T} ENABLE ROW LEVEL SECURITY")
            # ── C. the writer owns the table ──────────────────────────────────────
            stack.sql(f"ALTER TABLE public.{T} OWNER TO {w}")
            refused(stack, "C_owner", "owns this tenant-scoped table")
            stack.sql(f"ALTER TABLE public.{T} FORCE ROW LEVEL SECURITY")
            started, text = boot(stack, "C_owner_forced")
            check(started, "C: the same owner under FORCE ROW LEVEL SECURITY: the bridge starts")
            # Last: handing the table back to postgres would move the writer's grants with it
            # (PostgreSQL rewrites the ACL on an owner change), so nothing runs after this case.

        finally:
            stack.stop()
    print(f"\n{'all passed' if not failed else f'{failed} check(s) failed'} (logs: /tmp/zb_rrwrls_*.log)")
    return failed


if __name__ == "__main__":
    sys.exit(1 if main() else 0)

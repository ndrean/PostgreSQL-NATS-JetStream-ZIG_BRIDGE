#!/usr/bin/env python3
"""`bridge --diagnose` on who may connect to the bridge's database (OPERATIONS "One database per client").

Roles belong to the server and CONNECT is PUBLIC's by default, so on a server holding one database per
client another client's login opens this one. On a private stack (recreate_recovery.Stack), beside a database of its own that it leaves
unlocked (and any others the cluster holds, none of them locked):

  1. this database open beside unlocked others: a warning, not a finding;
  2. another database locked, this one still open: a finding (database-per-client in use, this one forgotten);
  3. this one locked with deploy/postgres/lock_database.sql: back to the baseline, said to be locked;
  4. a connection opened before a plain REVOKE (what a pooler keeps): a finding; lock_database.sql ends
     it and the finding goes.

Usage: scripts/scenarios/.venv/bin/python scripts/scenarios/diagnose_databases.py
ZB_BRIDGE_BIN: another bridge binary (the mutation proof: one without the check fails 2 and 4).
"""
import os, pathlib, re, subprocess, sys, tempfile, time, uuid
import zb
import recreate_recovery as rr

BRIDGE = os.environ.get("ZB_BRIDGE_BIN", str(zb.ROOT / "zig-out/bin/bridge"))
LOCK = zb.ROOT / "deploy/postgres/lock_database.sql"
failed = 0


def check(label, ok, detail=""):
    global failed
    print(("  ✓ " if ok else "  ✗ ") + label + (f"\n      {detail}" if detail and not ok else ""), flush=True)
    failed += not ok


def main():
    st = rr.Stack(pathlib.Path(tempfile.mkdtemp(prefix="zb_dbacc_")), "dbacc", cadence=10, cdc_env={})
    tag = uuid.uuid4().hex[:6]
    other, intruder = f"zb_dbacc_other_{tag}", f"zb_dbacc_x_{tag}"
    held = None

    def diagnose():
        r = subprocess.run([BRIDGE, "--diagnose", "--pub", "rr_pub", "--slot", st.name + "_slot"], env=st.env,
                           capture_output=True, text=True, timeout=120)
        out = r.stdout + r.stderr
        m = re.search(r"DIAGNOSE: (\d+) finding", out)
        lines = [l for l in out.splitlines() if "database '" in l or "may no longer connect" in l]
        return (int(m.group(1)) if m else 0), lines, out

    def lock(db, roles):
        st.sql(f"\\set db {db}\n\\set roles '{roles}'\n\\i {LOCK}\n", "postgres")

    try:
        st.start({"alice": "acme"})
        # case 1 needs an unlocked neighbour: a fresh cluster (Compose, CI) holds none
        st.sql(f'CREATE DATABASE "{other}"', "postgres")
        others_locked = st.sql("SELECT count(*) FROM pg_database d WHERE NOT datistemplate AND datname NOT IN ('postgres', current_database()) "
                               "AND datacl IS NOT NULL AND NOT EXISTS (SELECT 1 FROM aclexplode(datacl) x WHERE x.grantee = 0 AND x.privilege_type = 'CONNECT')")
        if others_locked != "0":
            print(f"  · precondition: {others_locked} database(s) on this cluster are already locked; case 1 then reads as case 2")
        n0, lines, out = diagnose()
        check("1. open beside unlocked others: a warning, not a finding",
              any("is open to every role, and this server holds" in l and "⚠️" in l for l in lines) and not any("🔴" in l for l in lines), "\n      ".join(lines) or out[-600:])

        lock(other, "postgres")
        n, lines, _ = diagnose()
        check("2. another database locked, this one open: a finding naming the fix",
              n == n0 + 1 and any("🔴" in l and "while" in l and "lock_database.sql" in l for l in lines), f"findings {n0} → {n}; " + " | ".join(lines))

        lock(st.name, f"{st.name}_r, {st.name}_w")
        n, lines, _ = diagnose()
        check("3. this one locked with lock_database.sql: back to the baseline, said to be locked",
              n == n0 and any(f"database '{st.name}' is locked" in l for l in lines), f"findings {n0} → {n}; " + " | ".join(lines))

        st.sql(f"CREATE ROLE {intruder} LOGIN; GRANT CONNECT ON DATABASE \"{st.name}\" TO {intruder};", "postgres")
        held = subprocess.Popen([*st.psql[:-5], "-U", intruder, "-d", st.name, "-c", "SELECT pg_sleep(120)"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(50):
            if st.sql(f"SELECT count(*) FROM pg_stat_activity WHERE usename = '{intruder}'", "postgres") == "1": break
            time.sleep(0.1)
        st.sql(f'REVOKE CONNECT ON DATABASE "{st.name}" FROM {intruder}', "postgres")
        n, lines, _ = diagnose()
        check("4. a connection that outlived a plain REVOKE: a finding",
              n == n0 + 1 and any("🔴 1 connection(s)" in l and "may no longer connect" in l for l in lines), f"findings {n0} → {n}; " + " | ".join(lines))
        lock(st.name, f"{st.name}_r, {st.name}_w")
        held.wait(timeout=10)
        n, lines, _ = diagnose()
        check("   ... lock_database.sql ends it, and the finding goes", n == n0 and held.returncode != 0, f"findings {n0} → {n}; psql exit {held.returncode}")
    finally:
        if held and held.poll() is None: held.kill()
        st.stop()
        st.sql(f'DROP DATABASE IF EXISTS "{other}" WITH (FORCE); DROP ROLE IF EXISTS {intruder};', "postgres")
    print("✅ diagnose_databases: all checks passed" if not failed else f"🔴 diagnose_databases: {failed} check(s) failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

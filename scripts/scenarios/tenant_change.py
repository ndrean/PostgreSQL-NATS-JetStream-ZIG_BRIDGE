#!/usr/bin/env python3
"""A row's tenant never changes: the database refuses it, and custody passes by a new row.

Before the refusal, `UPDATE … SET tenant_id = 'globex'` was accepted: its CDC went to the new
tenant's stream only, and the old tenant's deltas could not see a row that was no longer its
own. The old tenant's replicas kept the row as it was, live and after a reconnect, and so did a
replica seeded from its chain afterwards; libzb and zb-client-ts alike (measured 2026-12-22).

On a private stack (recreate_recovery.Stack: own database, nats-server and bridge), two
tenants, a libzb replica each:

  1. an UPDATE that moves a row to another tenant is refused, with the instruction;
  2. an UPDATE that keeps the tenant still reaches the replica;
  3. a handover as a new row in the new tenant reaches that tenant, and both replicas
     stay equal to PostgreSQL;
  4. a value that was never a usable tenant (a legacy row past the guard) is still
     corrected by an UPDATE (walls.py C and I rely on it);
  5. a table enabled before the trigger existed gets it when the init SQL is re-applied.

Usage: scripts/scenarios/.venv/bin/python scripts/scenarios/tenant_change.py
Logs: /tmp/zb_rrtc_*.
"""
import pathlib, subprocess, sys, tempfile, time
import recreate_recovery as rr

failed = 0


def check(label, ok):
    global failed
    print(("  ✓ " if ok else "  ✗ ") + label, flush=True)
    failed += not ok


def until(cond, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond(): return True
        time.sleep(0.5)
    return False


def main():
    st = rr.Stack(pathlib.Path(tempfile.mkdtemp(prefix="zb_tc_")), "tc", cadence=10, cdc_env={})
    try:
        st.start({"alice": "acme", "bob": "globex"})
        st.create_table({"acme": 3, "globex": 3}, "a")
        label = st.bridge_up()
        # The mappings a client reads at connect: queued at boot, in the bucket a little later.
        for p in ("alice", "bob"): st.wait_log(label, f"to $KV.tenants.{p}")
        a, b = rr.Client(st, "a", "alice", "acme"), rr.Client(st, "b", "bob", "globex")
        for c in (a, b): c.start()
        exact = lambda: a.rows() == st.truth("acme") and b.rows() == st.truth("globex")
        check("both replicas seeded and equal to PostgreSQL", until(exact, 90))

        try:
            st.sql(f"UPDATE public.{rr.T} SET tenant_id = 'globex', note = 'moved' WHERE id = 'aacme-000001'")
            refused = ""
        except RuntimeError as e:
            refused = str(e)
        check("1. an UPDATE moving a row to another tenant is refused, with the instruction",
              "never changes (acme → globex)" in refused and "insert the row in the new tenant" in refused)
        check("   ... and the row stays where it was", "aacme-000001" in st.truth("acme") and "aacme-000001" not in st.truth("globex"))

        st.sql(f"UPDATE public.{rr.T} SET note = 'same tenant', updated_at = now() WHERE id = 'aacme-000002'")
        check("2. an UPDATE that keeps the tenant reaches the replica",
              until(lambda: (a.rows() or {}).get("aacme-000002") == "same tenant"))

        st.sql(f"INSERT INTO public.{rr.T} (id, tenant_id, note) VALUES ('handover-aacme-000001', 'globex', 'from acme')")
        check("3. a handover as a new row reaches the new tenant", until(lambda: "handover-aacme-000001" in (b.rows() or {})))
        check("   ... and both replicas equal PostgreSQL", until(exact))

        st.sql(f"ALTER TABLE public.{rr.T} DISABLE TRIGGER zebridge_guard_tenant_t")
        st.sql(f"INSERT INTO public.{rr.T} (id, tenant_id) VALUES ('legacy', 'a b')")
        st.sql(f"ALTER TABLE public.{rr.T} ENABLE TRIGGER zebridge_guard_tenant_t")
        try:
            st.sql(f"UPDATE public.{rr.T} SET tenant_id = 'acme' WHERE id = 'legacy'")
            fixed = True
        except RuntimeError:
            fixed = False
        check("4. a value that was never a usable tenant is still corrected by an UPDATE", fixed and "legacy" in st.truth("acme"))

        trig = f"SELECT count(*) FROM pg_trigger WHERE tgname = 'zebridge_tenant_fixed_t' AND tgrelid = 'public.{rr.T}'::regclass"
        st.sql(f"DROP TRIGGER zebridge_tenant_fixed_t ON public.{rr.T}")
        st.sql(subprocess.run([str(st.bridge_bin), "--init-sql"], env=st.env, capture_output=True, text=True, check=True).stdout)
        check("5. re-applying the init SQL installs the trigger on a table enabled before it", st.sql(trig) == "1")
    finally:
        st.stop()
    print("✅ tenant_change: all checks passed" if not failed else f"🔴 tenant_change: {failed} check(s) failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

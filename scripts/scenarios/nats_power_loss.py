#!/usr/bin/env python3
"""A power loss on the NATS machine: NATS loses the writes it acknowledged since its last fsync.

nats-server fsyncs every `sync_interval` (default 2 min) and acknowledges a publish before it.
A process crash loses nothing (the page cache survives); a power loss or kernel crash loses what
was acknowledged since the last fsync. PostgreSQL is on another machine and keeps what it was
told: if the bridge confirmed those LSNs, the slot is past them and nothing replays them.

Played here: nats-server is frozen (SIGSTOP) while its store is copied — the last fsync. For
LOSS_S seconds rows are written to two tenants; both witnesses (libzb and zb-client-ts) apply
them. Then bridge and NATS are killed at once, the store is put back as it was at the copy (the
acknowledged writes since are gone, as after a power loss), and both start again. Three kinds of
witness, each in libzb and zb-client-ts: online (applied the lost rows before the loss; frozen
through the restart, so it reconnects only once the stream has grown back past its position and
only the message at that position tells the rewrite: `stream rewritten`), offline (stopped before the window, back after the restart: it never saw
the lost rows), and fresh (first connection after the loss). The contract: each equals PostgreSQL.

A second stack plays a fourth kind, seeded: its position is the cut of a chain built inside the lost
window, and it applied no message, so it compares the id the manifest gives for the message at the cut.
`run` or `run_just_seeded` as the argument plays one of the two.

Needs psql and nats-server, a ReleaseFast bridge and libzb, and a PostgreSQL superuser at
127.0.0.1:${ZB_TEST_PG_PORT:-5432}. Private stack.
"""
import asyncio, os, pathlib, shutil, signal, sys, tempfile, threading, time

import zb  # noqa: F401  (environment checks)
import recreate_recovery as rr
from recreate_recovery import T, Client, Js, Stack, TsClient, check

LOSS_S = float(os.environ.get("ZB_LOSS_S", "3"))   # seconds of acknowledged writes NATS loses


async def until(pred, budget):
    t0 = time.monotonic()
    while time.monotonic() - t0 < budget:
        if pred(): return round(time.monotonic() - t0, 1)
        await asyncio.sleep(0.25)


async def run(tmp):
    s = Stack(tmp, "pl", 20, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    witnesses = []
    conf, store, snap = str(tmp / f"{s.name}.conf"), tmp / f"{s.name}-js", tmp / "js-at-last-fsync"
    slot = s.name + "_slot"

    def nats_up():
        s.spawn("nats", ["nats-server", "-c", conf], dict(os.environ))
        s.wait_log("nats", "Server is ready")

    def confirmed():
        return s.sql(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '{slot}'").strip()

    want = lambda: dict(l.split("|", 1) for l in s.sql(f"SELECT id, note FROM {T} WHERE tenant_id = 't_a'").splitlines())  # noqa: E731

    try:
        s.start({"dev-a": "t_a", "dev-b": "t_b"})
        s.create_table({"t_a": 50, "t_b": 10}, "a")
        bridge = s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))
        await js.close()
        for kind, name in ((Client, "libzb"), (TsClient, "ts")):
            for role in ("online", "offline"):
                c = kind(s, f"{name}-{role}", "dev-a", "t_a"); c.start(); witnesses.append((f"{name}-{role}", c))
        first = want()
        for name, c in witnesses:
            check(f"{name}: seeded ({await until(lambda: c.rows() == first, 150)} s)", c.rows() == first)
        offline = [(name, c) for name, c in witnesses if name.endswith("offline")]
        online = [(name, c) for name, c in witnesses if name.endswith("online")]
        for _, c in offline: c.stop()

        # The last fsync: nats-server frozen for the copy, so nobody disconnects; the copy is what a
        # power loss leaves. (A stop and restart instead made the clients reconnect after their random
        # hold, and the "lost" window grew past any real sync_interval.)
        n = s.procs["nats"]
        n.send_signal(signal.SIGSTOP)
        try: shutil.copytree(store, snap)
        finally: n.send_signal(signal.SIGCONT)
        lsn_at_fsync = s.sql("SELECT pg_current_wal_lsn()").strip()

        # LOSS_S seconds of writes NATS acknowledges and will lose; two tenants in one transaction
        # (the multi-lane path) and t_a alone (the one-lane path), in turn.
        t0, i = time.monotonic(), 0
        while time.monotonic() - t0 < LOSS_S:
            i += 1
            rows = f"('lost-{i}', 't_a', 'lost')" + (f", ('lost-b-{i}', 't_b', 'lost')" if i % 2 else "")
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES {rows}")
            time.sleep(0.05)
        written = want()
        for name, c in online:
            await until(lambda: c.rows() == written, 20)
        applied = [name for name, c in online if c.rows() == written]
        check(f"{i} transactions in {LOSS_S} s, acknowledged by NATS; applied by {', '.join(applied) or 'no witness'}", len(applied) == len(online))

        # Frozen until the stream has grown back over the lost sequence numbers: a client that
        # reconnects earlier sees a position beyond the stream's end, which the old rule catches.
        for _, c in online: c.p.send_signal(signal.SIGSTOP)
        # Power loss: bridge and NATS die together, NATS comes back with its store at the last fsync.
        at_loss = confirmed()
        for label in (bridge, "nats"):
            p = s.procs.pop(label); p.kill(); p.wait()
        shutil.rmtree(store); shutil.copytree(snap, store)
        print(f"  slot confirmed {at_loss} at the loss; the last fsync was at {lsn_at_fsync}")
        nats_up()
        bridge = s.bridge_up()
        # The restarted bridge publishes well past the old end of the stream before the trucks
        # return: one message per transaction, more than were lost, so the stream's sequence numbers
        # pass the positions those trucks hold and no "stream restarted" check can fire.
        for g in range(40):
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('after-{g}', 't_a', 'after')")
            time.sleep(0.2)
        for _, c in online: c.p.send_signal(signal.SIGCONT)
        for _, c in offline: c.start()
        for kind, name in ((Client, "libzb-fresh"), (TsClient, "ts-fresh")):
            c = kind(s, name, "dev-a", "t_a"); c.start(); witnesses.append((name, c))
        final = want()
        for name, c in witnesses:
            secs = await until(lambda: c.rows() == final, 120)
            rows = c.rows() or {}
            missing = sorted(set(final) - set(rows))
            check(f"{name}: after the power loss the replica equals PostgreSQL ({secs} s; "
                  f"{len(missing)} row(s) missing{': ' + ', '.join(missing[:5]) if missing else ''})", secs is not None)
            check(f"{name}: still following", c.exited() is None)
            for line in c.text().splitlines():
                if any(w in line for w in ("gap", "seed", "reset", "predates", "rewind", "behind", "incarnation", "fence", "resync")):
                    print(f"    {name}: {line[:170]}")
    finally:
        for _, c in witnesses: c.stop()
        s.stop()


async def run_just_seeded(tmp):
    """A client whose position is a chain's CUT, not a message it applied: the chain is built inside
    the lost window, the client seeds from it, nothing more arrives, and the power goes."""
    # The window holds a generation build and a seed: longer than 6 s, so the hold is raised with it.
    s = Stack(tmp, "ps", 10, {"CONFIRM_HOLD_MS": "120000", "CDC_MAX_AGE_SECONDS": "3600"}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    conf, store, snap = str(tmp / f"{s.name}.conf"), tmp / f"{s.name}-js", tmp / "js-before-the-cut"
    want = lambda: dict(l.split("|", 1) for l in s.sql(f"SELECT id, note FROM {T} WHERE tenant_id = 't_a'").splitlines())  # noqa: E731
    try:
        s.start({"dev-a": "t_a", "dev-b": "t_b"})
        s.create_table({"t_a": 50, "t_b": 10}, "a")
        bridge = s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))
        t0 = time.monotonic()
        while not await js.manifest("t_a") and time.monotonic() - t0 < 60: await asyncio.sleep(0.25)
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('kept', 't_a', 'kept')")
        await asyncio.sleep(1)

        n = s.procs["nats"]
        n.send_signal(signal.SIGSTOP)
        try: shutil.copytree(store, snap)
        finally: n.send_signal(signal.SIGCONT)
        kept = (await js.stream("CDC_t_a")).get("last", 0)
        for i in range(20):
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('lost-{i}', 't_a', 'lost')" + (f", ('lost-b-{i}', 't_b', 'lost')" if i % 2 else ""))
        cut, last, t0 = -1, 0, time.monotonic()
        while time.monotonic() - t0 < 60:
            last = (await js.stream("CDC_t_a")).get("last", 0)
            cut = ((await js.manifest("t_a")) or {}).get("cutoff_seq", -1)
            if last > kept and cut == last: break
            await asyncio.sleep(0.25)
        check(f"a chain was cut at the end of the lost window (cut {cut}, stream at {last}, {kept} on disk)", cut == last > kept)

        clients = [("libzb-seeded", Client(s, "libzb-seeded", "dev-a", "t_a")), ("ts-seeded", TsClient(s, "ts-seeded", "dev-a", "t_a"))]
        first = want()
        for name, c in clients:
            c.start()
            secs = await until(lambda: c.rows() == first and c.position("CDC_t_a") == cut, 60)
            check(f"{name}: seeded at the cut, no message applied ({secs} s, position {c.position('CDC_t_a')})", secs is not None)
            c.stop()
        await js.close()

        for label in (bridge, "nats"):
            p = s.procs.pop(label); p.kill(); p.wait()
        shutil.rmtree(store); shutil.copytree(snap, store)
        s.spawn("nats", ["nats-server", "-c", conf], dict(os.environ))
        s.wait_log("nats", "Server is ready")
        s.bridge_up()
        # The replay packs the lost transactions into fewer messages, so the numbers no longer match:
        # spaced writes, one message each, carry the stream past the clients' position.
        for g in range(40):
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('after-{g}', 't_a', 'after')")
            await asyncio.sleep(0.2)
        js, t0 = await Js().open(s), time.monotonic()
        while (last := (await js.stream("CDC_t_a")).get("last", 0)) <= cut and time.monotonic() - t0 < 30: await asyncio.sleep(0.25)
        await js.close()
        check(f"the stream grew back past the clients' position ({last} > {cut})", last > cut)
        final = want()
        for _, c in clients: c.start()
        for name, c in clients:
            secs = await until(lambda: c.rows() == final, 60)
            missing = sorted(set(final) - set(c.rows() or {}))
            check(f"{name}: after the power loss the replica equals PostgreSQL ({secs} s; "
                  f"{len(missing)} row(s) missing{': ' + ', '.join(missing[:5]) if missing else ''})", secs is not None)
            for line in c.text().splitlines():
                if any(w in line for w in ("gap", "reset", "predates", "rewound", "fence")): print(f"    {name}: {line[:170]}")
    finally:
        s.stop()


if __name__ == "__main__":
    for part in (run, run_just_seeded):
        if len(sys.argv) > 1 and sys.argv[1] != part.__name__: continue
        with tempfile.TemporaryDirectory(prefix="zb-pl-") as d:
            try: asyncio.run(part(pathlib.Path(d)))
            except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:400]}", False)
    sys.exit(1 if rr.failed else 0)

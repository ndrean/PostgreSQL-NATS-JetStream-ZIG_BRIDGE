#!/usr/bin/env python3
"""crosstenant.py on a private stack, with the client grant `bridge --init-nats` generates.

`crosstenant.py` probes whatever stack its credentials reach, and the shared stacks mint
their grants once (`jwt-bootstrap.sh` into the nsc store): a stack minted before a grant
changes keeps the old one, so a passing run there says nothing about the code. This one
builds everything it needs and runs `crosstenant.py` unchanged against it:

  NATS        operator mode from `<bridge> --init-nats` (`ZB_BRIDGE_BIN`, default
              zig-out/bin/bridge); alice (tenant acme) minted with the generated client
              key, as `/enroll` would. The bridge's streams are made by its own credential:
              CDC_acme/CDC_globex, CDC_PUBLIC, gen-acme/gen-globex, and MUTATIONS with the
              bridge's durable `bridge_mutations_worker` holding a pending write from bob
              (globex), so probe E has something to steal.
  PostgreSQL  a private database on the `ZB_PSQL` server holding only
              `zebridge_user_tenants` (alice → acme, bob → globex), which is all
              crosstenant.py reads; dropped at the end. No bridge runs.

Then the control: alice still acks her OWN consumer on CDC_acme through the narrowed
grant (`ackOn`, src/nats_init.zig) — a grant that refused every ack would pass probe E and
break every client.

Measured 2026-12-24 (nats-server 2.15.4): with `$JS.ACK.>` granted, probe E received bob's
`mutation.bob.m1` in alice's inbox and crosstenant.py exited 1; with the narrowed grant both
forged acks are refused (Permissions Violation) and it exits 0. To see the hole again, put
`$JS.ACK.>` back in `roleAllows`, build with `-p <dir>` and set ZB_BRIDGE_BIN=<dir>/bin/bridge.

Usage: scripts/scenarios/.venv/bin/python scripts/scenarios/crosstenant_acks.py
Needs: nats-server on PATH, a built bridge, psql as a role that may CREATE DATABASE.
"""

import asyncio, os, pathlib, subprocess, sys, tempfile

import nats
from nats.js.api import AckPolicy, ConsumerConfig

import zb
from mutation_admission import BRIDGE, client_creds, free_port
from tenant_names import until_listening

HERE = pathlib.Path(__file__).resolve().parent
DB = f"zb_xt_acks_{os.getpid()}"


async def stage(url, port, bridge_creds):
    """What a hub with two tenants holds, made as the bridge makes it."""
    await until_listening(port)  # nats-py prints a traceback per refused connect
    admin = await nats.connect(url, user_credentials=bridge_creds)
    js = admin.jetstream()
    for t in ("acme", "globex"):
        await js.add_stream(name=f"CDC_{t}", subjects=[f"cdc.{t}.>"])
        await js.publish(f"cdc.{t}.trucks.i", b"{}")
        await js.create_object_store(bucket=f"gen-{t}")
    await js.add_stream(name="CDC_PUBLIC", subjects=["cdc._default.>"])
    mutations = zb.TOPOLOGY["streams"]["mutations"]
    await js.add_stream(name=mutations, subjects=[f"{zb.TOPOLOGY['subjects']['mutations_prefix']}.>"])
    await js.add_consumer(mutations, ConsumerConfig(durable_name="bridge_mutations_worker",
                                                    ack_policy=AckPolicy.EXPLICIT))
    await js.publish("mutation.bob.m1", b"globex write, pending on the bridge's worker")
    await admin.close()


async def own_ack(url, creds):
    """The control: a client's ack of its own consumer passes the narrowed grant."""
    errs = []

    async def on_err(e):
        errs.append(str(e))
    nc = await nats.connect(url, user_credentials=str(creds), error_cb=on_err, inbox_prefix=b"_INBOX.alice")
    try:
        sub = await nc.jetstream().pull_subscribe("cdc.acme.>", durable=None, stream="CDC_acme")
        msgs = await sub.fetch(1, timeout=3)
        await msgs[0].ack()
        await nc.flush()
        await asyncio.sleep(.5)
        info = await sub.consumer_info()
        refused = [e for e in errs if "ermission" in e]
        return info.ack_floor.stream_seq == 1 and not refused, f"ack floor {info.ack_floor.stream_seq}, violations {refused or 'none'}"
    finally:
        await nc.close()


def main() -> int:
    failed = 0

    def check(ok, label):
        nonlocal failed
        (zb.ok if ok else zb.bad)(label)
        failed += not ok

    psql_db = f"{zb.PSQL} -d {DB}"  # psql takes the last -d
    with tempfile.TemporaryDirectory(prefix="zb-xt-acks-") as folder:
        tmp = pathlib.Path(folder)
        port, http, ws = free_port(), free_port(), free_port()
        gen = subprocess.run([str(BRIDGE), "--init-nats", "operator", "--dir", str(tmp / "hub"), "--js-domain", "hub",
                              "--port", str(port), "--http-port", str(http), "--ws-port", str(ws)],
                             capture_output=True, text=True)
        if gen.returncode != 0:
            sys.exit(f"{BRIDGE} --init-nats failed:\n{gen.stderr}")
        store = dict(l.split("=", 1) for l in (tmp / "hub/operator.store").read_text().splitlines()
                     if "=" in l and not l.startswith("#"))
        conf = tmp / "hub/nats-server.conf"
        conf.write_text(conf.read_text() + '\nhost: "127.0.0.1"\n')
        state = tmp / "state"  # ZB_JWT_STATE: crosstenant.py finds alice's creds in state/creds
        (state / "creds").mkdir(parents=True)
        alice = client_creds(state / "creds", "alice", store)

        made = subprocess.run(zb.PSQL.split() + ["-q", "-c", f'CREATE DATABASE "{DB}"'], capture_output=True, text=True)
        if made.returncode != 0:
            sys.exit(f"cannot create the private database {DB} ({zb.PSQL}):\n{made.stderr}")
        server = None
        try:
            subprocess.run(psql_db.split() + ["-q", "-v", "ON_ERROR_STOP=1", "-c",
                           "CREATE TABLE public.zebridge_user_tenants (principal text NOT NULL, tenant_id text NOT NULL);"
                           "INSERT INTO public.zebridge_user_tenants VALUES ('alice', 'acme'), ('bob', 'globex');"],
                           check=True)
            with open(tmp / "nats.log", "w") as log:
                server = subprocess.Popen(["nats-server", "-c", str(conf)], stdout=log, stderr=log)
            url = f"nats://127.0.0.1:{port}"
            asyncio.run(stage(url, port, str(tmp / "hub/creds/bridge.creds")))

            env = dict(os.environ, NATS_URL=url, ZB_JWT_STATE=str(state), NATS_CREDS=str(alice), ZB_PSQL=psql_db)
            run = subprocess.run([sys.executable, str(HERE / "crosstenant.py"), "globex"], env=env)
            check(run.returncode == 0, f"crosstenant.py as alice (acme) against globex, generated grant: exit {run.returncode}")
            ok, how = asyncio.run(own_ack(url, alice))
            check(ok, f"control: alice acks her own CDC_acme consumer ({how})")
        finally:
            if server:
                server.terminate()
                server.wait()
            subprocess.run(zb.PSQL.split() + ["-q", "-c", f'DROP DATABASE IF EXISTS "{DB}" WITH (FORCE)'],
                           capture_output=True)
    return failed


if __name__ == "__main__":
    sys.exit(1 if main() else 0)

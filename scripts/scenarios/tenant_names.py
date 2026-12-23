#!/usr/bin/env python3
"""Can a client credential learn the names of OTHER tenants?

Tenant ids travel in stream names (`CDC_<tenant>`, `OBJ_gen-<tenant>`), KV keys
(`generations`, `tenants`) and subjects. One acme client probes every JetStream API
and wide subscription that could list them, on a disposable NATS built by
`bridge --init-nats` (the real scoped client grants, no PostgreSQL).

Twice: a client on the hub, and a client behind a leaf node (`--mint-leaf` link, its own
JetStream domain), which reaches the hub through `$JS.hub.API.` and its leaf through
`$JS.API.`. On the leaf, one request the client may make (its own CDC stream's info, through
the link) must succeed: otherwise every refusal there could be the topology's, not the grants'.

A refused request reaches the client as a timeout (the server drops it). What a client
may still learn is counts: account INFO (streams, consumers, storage of the whole account)
and CDC_PUBLIC's consumer_count. They are printed, not judged.

Usage: scripts/scenarios/.venv/bin/python scripts/scenarios/tenant_names.py
"""
import asyncio, json, os, pathlib, re, subprocess, sys, tempfile

import nats
import zb
from mutation_admission import BRIDGE, client_creds, free_port

SECRET = "globex"  # the other tenant's id: it must never appear in what acme receives


async def until_listening(port):
    for _ in range(100):
        try:
            _, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.close()
            return
        except OSError:
            await asyncio.sleep(.1)
    raise RuntimeError(f"nothing listens on {port}")


async def probe(where, nc, errs, admin, api, check):
    """Every route to another tenant's name, through the JetStream API prefix `api`."""
    leaks = []

    async def ask(label, subj, body=b""):
        try:
            r = await nc.request(subj, body, timeout=2)
            text = r.data.decode(errors="replace")
        except Exception as e:
            text = f"<{type(e).__name__}>"
        if SECRET in text:
            leaks.append(label)
        print(f"    {label:44} {text[:160]}")
        return text

    every = json.dumps({"subjects_filter": ">"}).encode()
    print(f"  {where}, through {api}")
    await ask("STREAM.NAMES", f"{api}STREAM.NAMES")
    await ask("STREAM.LIST", f"{api}STREAM.LIST")
    info = await ask("INFO (account)", f"{api}INFO")
    await ask(f"STREAM.INFO.CDC_{SECRET}", f"{api}STREAM.INFO.CDC_{SECRET}")
    await ask("STREAM.INFO.CDC_PUBLIC (subjects)", f"{api}STREAM.INFO.CDC_PUBLIC", every)
    own = await ask("STREAM.INFO.CDC_acme (subjects)", f"{api}STREAM.INFO.CDC_acme", every)
    await ask("STREAM.INFO.KV_schemas (subjects)", f"{api}STREAM.INFO.KV_schemas", every)
    await ask("STREAM.INFO.KV_generations", f"{api}STREAM.INFO.KV_generations", every)
    await ask("STREAM.INFO.KV_tenants", f"{api}STREAM.INFO.KV_tenants", every)
    await ask("CONSUMER.NAMES.CDC_PUBLIC", f"{api}CONSUMER.NAMES.CDC_PUBLIC")
    await ask("CONSUMER.LIST.CDC_PUBLIC", f"{api}CONSUMER.LIST.CDC_PUBLIC")
    await ask("DIRECT.GET generations (other tenant)",
              f"{api}DIRECT.GET.KV_generations.$KV.generations.{SECRET}.trucks")
    await ask("DIRECT.GET tenants (bob)", f"{api}DIRECT.GET.KV_tenants.$KV.tenants.bob")
    await ask("DIRECT.GET tenants (last by subject)", f"{api}DIRECT.GET.KV_tenants",
              json.dumps({"last_by_subj": "$KV.tenants.bob"}).encode())
    check(not leaks, f"{where}: no API answer names the other tenant (leaks: {leaks or 'none'})")
    if info.startswith("{"):
        print(f"    account INFO shows streams={json.loads(info).get('streams')}, "
              f"consumers={json.loads(info).get('consumers')}")
    return own


async def subscriptions(where, nc, errs, admin, check):
    # A refusal comes back through the error callback; the leaf forwards what it allows.
    for s in (">", "cdc.>", f"cdc.{SECRET}.>", "$KV.>", "$KV.generations.>", "$KV.tenants.>",
              "$JS.EVENT.>", "$SYS.>", "_INBOX.>"):
        errs.clear()
        got = []

        async def take(m):
            got.append(m.subject)
        await nc.subscribe(s, cb=take)
        await nc.flush()
        await asyncio.sleep(.2)
        await admin.publish(f"cdc.{SECRET}.trucks.u", b"{}")
        await admin.publish(f"$KV.generations.{SECRET}.trucks", b"{}")
        await asyncio.sleep(.3)
        refused = any("permission" in e.lower() for e in errs)
        seen = [x for x in got if SECRET in x]
        check(refused or not seen, f"{where}: SUB {s}: {'refused' if refused else 'allowed'}, "
              f"{len(seen)} message(s) naming {SECRET}")


async def connect(url, creds, name):
    errs = []

    async def on_err(e):
        errs.append(str(e))
    nc = await nats.connect(url, user_credentials=str(creds), error_cb=on_err,
                            inbox_prefix=f"_INBOX.{name}".encode())
    return nc, errs


async def main() -> int:
    failed = 0

    def check(ok, label):
        nonlocal failed
        (zb.ok if ok else zb.bad)(label)
        failed += not ok

    with tempfile.TemporaryDirectory(prefix="zb-names-") as folder:
        tmp = pathlib.Path(folder)
        hub_port, http, ws, link_port, leaf_port = (free_port() for _ in range(5))
        gen = subprocess.run([str(BRIDGE), "--init-nats", "operator", "--dir", str(tmp / "hub"),
                              "--js-domain", "hub", "--port", str(hub_port), "--http-port", str(http),
                              "--ws-port", str(ws)], capture_output=True, text=True)
        assert gen.returncode == 0, gen.stderr
        store = dict(l.split("=", 1) for l in (tmp / "hub/operator.store").read_text().splitlines()
                     if "=" in l and not l.startswith("#"))
        config = tmp / "hub/nats-server.conf"
        original = config.read_text()
        with config.open("a") as f:
            f.write(f'\nhost: "127.0.0.1"\nleafnodes {{ listen: "127.0.0.1:{link_port}" }}\n')
        # The leaf: the hub's trust (operator, accounts), its own JetStream domain, a client link.
        link = subprocess.run([str(BRIDGE), "--mint-leaf", "--name", "lf-leaf1", "--tenant", "acme",
                               "--store", str(tmp / "hub/operator.store")], capture_output=True, text=True)
        assert link.returncode == 0, link.stderr
        (tmp / "link.creds").write_text(link.stdout)
        (tmp / "link.creds").chmod(0o600)
        trust = original[:original.index("\nport:")]
        account = re.search(r'Account "ZEBRIDGE"\s*\n\s*(A[A-Z2-7]{55}):', trust).group(1)
        (tmp / "leaf.conf").write_text(trust + f'''
host: "127.0.0.1"
port: {leaf_port}
jetstream {{ domain: leaf, store_dir: "{tmp / 'leaf-data'}" }}
leafnodes {{ remotes: [{{ url: "nats://127.0.0.1:{link_port}", credentials: "{tmp / 'link.creds'}", account: "{account}" }}] }}
''')
        alice = client_creds(tmp, "alice", store)  # tenant acme, on the hub
        leaf_alice = client_creds(tmp, "lf-leaf1.alice", store)  # tenant acme, behind the leaf
        servers = []
        try:
            for conf, log in ((config, "hub.log"), (tmp / "leaf.conf", "leaf.log")):
                with open(tmp / log, "w") as out:
                    servers.append(subprocess.Popen(["nats-server", "-c", str(conf)], stdout=out, stderr=out))
            await until_listening(hub_port)
            await until_listening(leaf_port)
            hub_url, leaf_url = f"nats://127.0.0.1:{hub_port}", f"nats://127.0.0.1:{leaf_port}"
            admin = await nats.connect(hub_url, user_credentials=str(tmp / "hub/creds/bridge.creds"))
            # What a hub with two tenants holds (names as the bridge makes them).
            js = admin.jetstream()
            for t in ("acme", SECRET):
                await js.add_stream(name=f"CDC_{t}", subjects=[f"cdc.{t}.>"])
                await js.publish(f"cdc.{t}.trucks.i", b"{}")
            await js.add_stream(name="CDC_PUBLIC", subjects=["cdc._default.>"])
            await js.publish("cdc._default.depots.i", b"{}")
            for bucket in ("schemas", "generations", "tenants"):
                await js.create_key_value(bucket=bucket)
            kv = await js.key_value("generations")
            for t in ("acme", SECRET):
                await kv.put(f"{t}.trucks", b"{}")
            kv = await js.key_value("tenants")
            await kv.put("alice", b"acme")
            await kv.put("bob", SECRET.encode())
            kv = await js.key_value("schemas")
            await kv.put("trucks", b"{}")
            for t in ("acme", SECRET):
                await js.create_object_store(bucket=f"gen-{t}")
            # Bob's consumer on the shared stream, named as libzb names it.
            await js.add_consumer("CDC_PUBLIC", durable_name="bob-CDC_PUBLIC")

            nc, errs = await connect(hub_url, alice, "alice")
            await probe("hub client", nc, errs, admin, "$JS.API.", check)
            await subscriptions("hub client", nc, errs, admin, check)
            await nc.close()

            for _ in range(50):  # the link is up once the hub's JetStream answers through it
                nc, errs = await connect(leaf_url, leaf_alice, "lf-leaf1.alice")
                try:
                    await nc.request("$JS.hub.API.STREAM.INFO.CDC_acme", b"", timeout=.5)
                    break
                except Exception:
                    await nc.close()
                    await asyncio.sleep(.2)
            own = await probe("leaf client", nc, errs, admin, "$JS.hub.API.", check)
            check('"name":"CDC_acme"' in own,
                  "leaf client: its own stream's info reaches it through the link (the control)")
            await probe("leaf client", nc, errs, admin, "$JS.API.", check)
            await subscriptions("leaf client", nc, errs, admin, check)
            await nc.close()
            await admin.close()
        finally:
            for server in servers:
                server.terminate()
                server.wait()
    return failed


if __name__ == "__main__":
    sys.exit(1 if asyncio.run(main()) else 0)

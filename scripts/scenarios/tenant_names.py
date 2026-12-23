#!/usr/bin/env python3
"""Can a client credential learn the names of OTHER tenants?

Tenant ids travel in stream names (`CDC_<tenant>`, `OBJ_gen-<tenant>`), KV keys
(`generations`, `tenants`) and subjects. One acme client probes every JetStream API
and wide subscription that could list them, on a disposable NATS built by
`bridge --init-nats` (the real scoped client grants, no PostgreSQL).

A refused request reaches the client as a timeout (the server drops it). What a client
may still learn is counts: account INFO (streams, consumers, storage of the whole account)
and CDC_PUBLIC's consumer_count. They are printed, not judged.

Usage: scripts/scenarios/.venv/bin/python scripts/scenarios/tenant_names.py
"""
import asyncio, json, os, pathlib, subprocess, sys, tempfile

import nats
import zb
from mutation_admission import BRIDGE, client_creds, free_port

SECRET = "globex"  # the other tenant's id: it must never appear in what acme receives


async def main() -> int:
    failed = 0

    def check(ok, label):
        nonlocal failed
        (zb.ok if ok else zb.bad)(label)
        failed += not ok

    with tempfile.TemporaryDirectory(prefix="zb-names-") as folder:
        tmp = pathlib.Path(folder)
        ports = [free_port() for _ in range(3)]
        gen = subprocess.run([str(BRIDGE), "--init-nats", "operator", "--dir", str(tmp / "hub"),
                              "--port", str(ports[0]), "--http-port", str(ports[1]),
                              "--ws-port", str(ports[2])], capture_output=True, text=True)
        assert gen.returncode == 0, gen.stderr
        store = dict(l.split("=", 1) for l in (tmp / "hub/operator.store").read_text().splitlines()
                     if "=" in l and not l.startswith("#"))
        alice = client_creds(tmp, "alice", store)  # tenant acme
        config = tmp / "hub/nats-server.conf"
        with config.open("a") as f:
            f.write('\nhost: "127.0.0.1"\n')
        url = f"nats://127.0.0.1:{ports[0]}"
        with open(tmp / "nats.log", "w") as out:
            server = subprocess.Popen(["nats-server", "-c", str(config)], stdout=out, stderr=out)
        try:
            for _ in range(100):
                try:
                    _, writer = await asyncio.open_connection("127.0.0.1", ports[0])
                    writer.close()
                    break
                except OSError:
                    await asyncio.sleep(.1)
            admin = await nats.connect(url, user_credentials=str(tmp / "hub/creds/bridge.creds"))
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

            errs = []

            async def on_err(e):
                errs.append(str(e))

            nc = await nats.connect(url, user_credentials=str(alice), error_cb=on_err,
                                    inbox_prefix=b"_INBOX.alice")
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
            await ask("STREAM.NAMES", "$JS.API.STREAM.NAMES")
            await ask("STREAM.LIST", "$JS.API.STREAM.LIST")
            info = await ask("INFO (account)", "$JS.API.INFO")
            await ask(f"STREAM.INFO.CDC_{SECRET}", f"$JS.API.STREAM.INFO.CDC_{SECRET}")
            pub = await ask("STREAM.INFO.CDC_PUBLIC (subjects)", "$JS.API.STREAM.INFO.CDC_PUBLIC", every)
            print(f"    CDC_PUBLIC state: {json.loads(pub).get('state')}")
            await ask("STREAM.INFO.CDC_acme (subjects)", "$JS.API.STREAM.INFO.CDC_acme", every)
            await ask("STREAM.INFO.KV_schemas (subjects)", "$JS.API.STREAM.INFO.KV_schemas", every)
            await ask("STREAM.INFO.KV_generations", "$JS.API.STREAM.INFO.KV_generations", every)
            await ask("STREAM.INFO.KV_tenants", "$JS.API.STREAM.INFO.KV_tenants", every)
            await ask("CONSUMER.NAMES.CDC_PUBLIC", "$JS.API.CONSUMER.NAMES.CDC_PUBLIC")
            await ask("CONSUMER.LIST.CDC_PUBLIC", "$JS.API.CONSUMER.LIST.CDC_PUBLIC")
            await ask("DIRECT.GET generations (other tenant)",
                      f"$JS.API.DIRECT.GET.KV_generations.$KV.generations.{SECRET}.trucks")
            await ask("DIRECT.GET tenants (bob)", "$JS.API.DIRECT.GET.KV_tenants.$KV.tenants.bob")
            await ask("DIRECT.GET tenants (last by > )", "$JS.API.DIRECT.GET.KV_tenants",
                      json.dumps({"last_by_subj": "$KV.tenants.bob"}).encode())
            check(not leaks, f"no API answer names the other tenant (leaks: {leaks or 'none'})")
            streams = json.loads(info).get("streams") if info.startswith("{") else None
            print(f"    account INFO shows streams={streams}, consumers={json.loads(info).get('consumers') if streams is not None else None}")

            # Wide subscriptions: a refusal comes back through the error callback.
            for s in (">", "cdc.>", f"cdc.{SECRET}.>", "$KV.>", "$KV.generations.>", "$KV.tenants.>",
                      "$JS.EVENT.>", "$SYS.>", "_INBOX.>"):
                errs.clear()
                got = []

                async def take(m):
                    got.append(m.subject)
                await nc.subscribe(s, cb=take)
                await nc.flush()
                await admin.publish(f"cdc.{SECRET}.trucks.u", b"{}")
                await admin.publish(f"$KV.generations.{SECRET}.trucks", b"{}")
                await asyncio.sleep(.3)
                refused = any("permission" in e.lower() for e in errs)
                seen = [x for x in got if SECRET in x]
                check(refused or not seen, f"SUB {s}: {'refused' if refused else 'allowed'}, "
                      f"{len(seen)} message(s) naming {SECRET}")
            await nc.close()
            await admin.close()
        finally:
            server.terminate()
            server.wait()
    return failed


if __name__ == "__main__":
    sys.exit(1 if asyncio.run(main()) else 0)

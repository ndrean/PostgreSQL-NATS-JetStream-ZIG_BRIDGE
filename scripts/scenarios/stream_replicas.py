#!/usr/bin/env python3
"""NATS_REPLICAS: the hub's streams in a three-member NATS cluster keep that many copies.

A private stack (recreate_recovery.Stack: its own database and identities) whose NATS is a
cluster of three nats-servers on this machine, one JetStream domain, routes between them.

  R1  no NATS_REPLICAS: the bridge creates every stream, KV bucket and object store with one copy
  R2  the bridge restarted with NATS_REPLICAS=3: every stream that already exists now has 3
      copies (the boot pass), each with two current followers
  R3  a tenant mapped while the bridge runs: its new streams are made with 3 copies at once
  R4  NATS_REPLICAS=3 against a lone nats-server: the bridge refuses to start, and says why
      (JetStream's StreamReplicasNotSupported at the first stream it makes)
  R5  NATS_REPLICAS=nine: refused before anything is touched

Usage:  python scripts/scenarios/stream_replicas.py
Needs what recreate_recovery.py needs (PostgreSQL superuser at 127.0.0.1:5432, nats-server,
a built bridge; ZB_BRIDGE_BIN picks another). Cleans up its databases and servers.
"""
import asyncio, os, pathlib, subprocess, sys, tempfile, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import nats
from recreate_recovery import Stack, check, port, BRIDGE

FAILS = []
NODES = 3


def ok(label, cond, detail=""):
    if not cond:
        FAILS.append(label)
    check(f"{label}{' — ' + detail if detail and not cond else ''}", cond)


class ClusterStack(Stack):
    """Stack with its nats-server replaced by three clustered ones; the bridge dials the first."""

    def start(self, tenants):
        self.tenants_at_start = tenants
        real_spawn, real_wait = self.spawn, self.wait_log
        self.spawn = lambda label, args, env: None          # Stack.start's single server: not started
        self.wait_log = lambda label, text, timeout=90: None
        try:
            super().start(tenants)
        finally:
            self.spawn, self.wait_log = real_spawn, real_wait
        conf = (self.tmp / f"{self.name}.conf").read_text()
        head = conf[:conf.index('\nhost: "127.0.0.1"')]
        clients = [port() for _ in range(NODES)]
        routes = [port() for _ in range(NODES)]
        route_list = ", ".join(f'"nats-route://127.0.0.1:{r}"' for r in routes)
        for i in range(NODES):
            path = self.tmp / f"{self.name}-n{i}.conf"
            path.write_text(head + f'\nserver_name: n{i}\nhost: "127.0.0.1"\nport: {clients[i]}\n'
                            f'jetstream {{ domain: hub, store_dir: "{self.tmp}/{self.name}-js{i}" }}\n'
                            f'cluster {{ name: zbc, host: "127.0.0.1", port: {routes[i]}, no_advertise: true, routes: [{route_list}] }}\n')
            self.spawn(f"nats{i}", ["nats-server", "-c", str(path)], dict(os.environ))
        for i in range(NODES):
            self.wait_log(f"nats{i}", "Server is ready")
        self.url = f"nats://127.0.0.1:{clients[0]}"
        self.env = dict(self.env, NATS_URL=self.url)
        # JetStream needs a metadata leader before a stream can be made
        end = time.monotonic() + 60
        while not any("metadata leader" in open(self.log(f"nats{i}"), errors="replace").read() for i in range(NODES)):
            if time.monotonic() > end: raise RuntimeError("the cluster elected no JetStream metadata leader")
            time.sleep(0.5)


async def replicas(stack):
    """{stream: (replicas, current followers)} for every stream of the account."""
    nc = await nats.connect(stack.url, user_credentials=stack.bridge_creds, connect_timeout=5)
    try:
        js = nc.jetstream(domain="hub")
        out = {}
        for name in await js.streams_info():
            c = name.cluster
            followers = [r for r in (c.replicas or []) if r.current] if c else []
            out[name.config.name] = (name.config.num_replicas, len(followers))
        return out
    finally:
        await nc.close()


def wait_for(fn, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        v = fn()
        if v: return v
        time.sleep(1)
    return fn()


def main():
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="zb_repl_"))
    tenants = {"alice": "acme", "bob": "globex"}

    # ── R1–R3: a three-member cluster ──────────────────────────────────────────
    s = ClusterStack(tmp, "repl", 3600, {})
    try:
        s.start(tenants)
        b = s.bridge_up()
        r = asyncio.run(replicas(s))
        for want in ("CDC_PUBLIC", "CDC_acme", "MUTATIONS", "VERDICTS", "KV_generations", "READINGS_acme"):
            ok(f"R1 {want} exists", want in r, f"streams: {sorted(r)}")
        ok("R1 without NATS_REPLICAS every stream has one copy", r and all(n == 1 for n, _ in r.values()),
           f"{ {k: v for k, v in r.items() if v[0] != 1} }")
        s.bridge_down(b)

        s.env = dict(s.env, NATS_REPLICAS="3")
        b = s.bridge_up()
        log = open(s.log(b), errors="replace").read()
        ok("R2 the boot pass says what it changed", "CDC_acme replicas 1 → 3" in log)
        r = wait_for(lambda: (lambda x: x if all(f == 2 for _, f in x.values()) else None)(asyncio.run(replicas(s))), 60) \
            or asyncio.run(replicas(s))
        ok("R2 every existing stream now has 3 copies", r and all(n == 3 for n, _ in r.values()),
           f"{ {k: v for k, v in r.items() if v[0] != 3} }")
        ok("R2 each with two current followers", all(f == 2 for _, f in r.values()),
           f"{ {k: v for k, v in r.items() if v[1] != 2} }")

        s.sql("INSERT INTO zebridge_user_tenants VALUES ('carol', 'initech');")
        r = wait_for(lambda: (lambda x: x if "CDC_initech" in x else None)(asyncio.run(replicas(s))), 90) or {}
        ok("R3 a tenant mapped at runtime gets its stream", "CDC_initech" in r, f"streams: {sorted(r)}")
        ok("R3 made with 3 copies at once", r.get("CDC_initech", (0,))[0] == 3, f"CDC_initech: {r.get('CDC_initech')}")
    finally:
        s.stop()

    # ── R4–R5: a lone nats-server ──────────────────────────────────────────────
    lone = Stack(tmp, "repl1", 3600, {})
    try:
        lone.start(tenants)
        # R4: a fresh server refuses the first stream the bridge makes (JetStream's own error);
        # one whose streams already exist refuses the boot pass. Either way the cause is named.
        for label, value, expect in (("R4", "3", ("StreamReplicasNotSupported", "could not be brought to NATS_REPLICAS=3")),
                                     ("R5", "nine", ("NATS_REPLICAS must be a number",))):
            lone.env = dict(lone.env, NATS_REPLICAS=value)
            lone.bridges += 1
            name = f"bridge{lone.bridges}"
            lone.spawn(name, [str(BRIDGE), "--pub", "rr_pub", "--slot", lone.name + "_slot", "--port", str(port())], lone.env)
            try:
                code = lone.procs[name].wait(timeout=60)
            except subprocess.TimeoutExpired:
                lone.procs[name].kill(); code = None
            text = open(lone.log(name), errors="replace").read()
            ok(f"{label} NATS_REPLICAS={value} on a lone server: the bridge stops", code not in (None, 0), f"exit {code}")
            ok(f"{label} and says why", any(e in text for e in expect), text[-600:])
    finally:
        lone.stop()

    print(f"\n{'PASS' if not FAILS else 'FAIL: ' + ', '.join(FAILS)}")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""A sensor gateway on a leaf's MQTT, revoked at the hub: the revocation reaches the leaf through its trust feed.

A depot or a regional datacenter runs a leaf; the BLE gateways publish readings to it over MQTT, and the leaf
carries them to the hub's READINGS_<tenant>. The gateway's JWT is a bearer token, checked by the LEAF
against its own copy of the account JWT. A revocation is written at the hub (`bridge --revoke --key`),
and the leaf learns of it only through the signed account feed its watcher polls
(deploy/compose/leaf/leaf_trust.py, the hub's GET /nats-account). This proves that path:

  L1 two gateways publish over the leaf's MQTT; the readings land in the HUB's READINGS_acme;
  L2 gw-1 revoked at the hub, the hub reloaded: the watcher fetches the new account JWT and reloads the
     leaf, which closes gw-1's live MQTT session; what it sends afterwards is not stored. The delay is
     reported: here the feed is polled every second, a deployed leaf every 30 s (--interval);
  L3 gw-1's JWT is refused at a new MQTT connection to the leaf;
  L4 gw-2 on the same leaf, same tenant, keeps publishing.

The leaf needs JetStream (MQTT keeps its sessions there) and an `mqtt` block: the leaf in
deploy/compose/leaf has the first, not the second.

Usage:  scripts/scenarios/.venv/bin/python scripts/scenarios/leaf_sensor_revoke.py
"""
import asyncio, http.server, importlib.util, json, os, pathlib, re, shutil, signal, socket, ssl, subprocess, sys, tempfile, threading, time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import zb  # noqa: E402
import nats  # noqa: E402
from nats.js.api import StreamConfig  # noqa: E402
from sensor_revoke import Gateway, claims  # noqa: E402

BRIDGE = pathlib.Path(os.environ.get("ZB_BRIDGE_BIN", zb.ROOT / "zig-out/bin/bridge"))
WATCHER = zb.ROOT / "deploy/compose/leaf/leaf_trust.py"
spec = importlib.util.spec_from_file_location("leaf_trust_runtime", WATCHER)
runtime = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runtime)
failed = 0


def check(good, label):
    global failed
    (zb.ok if good else zb.bad)(label)
    failed += not good


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def mint_sensor(store_path, name):
    r = subprocess.run([str(BRIDGE), "--mint-sensor", "--name", name, "--tenant", "acme", "--store", str(store_path)],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    return re.search(r"-----BEGIN NATS USER JWT-----\s*(\S+)", r.stdout).group(1)


def feed_server(tmp, hub_conf, account):
    """The hub's GET /nats-account: its current public account JWT, over HTTPS."""
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=localhost",
                    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
                    "-keyout", str(tmp / "https.key"), "-out", str(tmp / "https.crt")], capture_output=True, check=True)

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            payload = json.dumps({"account": account, "jwt": runtime.account_token(hub_conf.read_text(), account)[0]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            try:
                self.wfile.write(payload)
            except (BrokenPipeError, ssl.SSLError):
                pass

        def log_message(self, *_):
            pass
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(str(tmp / "https.crt"), str(tmp / "https.key"))
    httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd


class LocalHub:
    where = ""

    def __init__(self, tmp, conf, account):
        self.httpd = feed_server(tmp, conf, account)
        self.feed_port = self.httpd.server_port
        with open(tmp / "hub.log", "w") as out:
            self.p = subprocess.Popen(["nats-server", "-c", str(conf)], stdout=out, stderr=out)

    def reload(self):
        self.p.send_signal(signal.SIGHUP)

    def stop(self):
        self.p.terminate()
        self.p.wait(10)
        self.httpd.shutdown()


FEED = r"""import http.server, json, re, ssl, sys
conf, account, port, d = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        jwt = re.search(r"(?m)^\s*" + account + r':\s*"?([A-Za-z0-9_.-]+)', open(conf).read()).group(1)
        body = json.dumps({"account": account, "jwt": jwt}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
s = http.server.ThreadingHTTPServer(("127.0.0.1", port), H)
c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); c.load_cert_chain(d + "/https.crt", d + "/https.key")
s.socket = c.wrap_socket(s.socket, server_side=True); s.serve_forever()
"""


class RemoteHub:
    """The hub's nats-server and its account feed on another machine (ZB_HUB_SSH), on its loopback only:
    the leaf link, the JetStream API and the feed reach them through SSH tunnels, across the WAN."""

    def __init__(self, tmp, conf, account, host, ports):
        self.host, self.conf, self.where = host, conf, f" on {host.split('@')[-1]}"
        self.dir = f"/tmp/{tmp.name}"
        self.feed_port = ports[-1]
        self.pids, self.tunnel = [], None
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=localhost",
                        "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
                        "-keyout", str(tmp / "https.key"), "-out", str(tmp / "https.crt")], capture_output=True, check=True)
        (tmp / "feed.py").write_text(FEED)
        self.ssh(f"mkdir -p {self.dir}")
        subprocess.run(["scp", "-q", str(conf), str(tmp / "feed.py"), str(tmp / "https.crt"), str(tmp / "https.key"),
                        f"{host}:{self.dir}/"], check=True)
        rc = f"{self.dir}/{conf.name}"
        self.pids = self.ssh(f"cd {self.dir} && (nohup nats-server -c {rc} > hub.log 2>&1 & echo $!) && "
                             f"(nohup python3 feed.py {rc} {account} {self.feed_port} {self.dir} > feed.log 2>&1 & echo $!)").split()
        self.tunnel = subprocess.Popen(["ssh", "-N", "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes",
                                        *[a for p in ports for a in ("-L", f"{p}:127.0.0.1:{p}")], host])
        for _ in range(100):
            if all(subprocess.run(["nc", "-z", "127.0.0.1", str(p)], capture_output=True).returncode == 0 for p in ports):
                break
            time.sleep(0.2)

    def ssh(self, cmd) -> str:
        return subprocess.run(["ssh", "-o", "BatchMode=yes", self.host, cmd], capture_output=True, text=True, check=True).stdout

    def reload(self):
        # --revoke --key rewrote the local copy: the hub and its feed read the remote one.
        subprocess.run(["scp", "-q", str(self.conf), f"{self.host}:{self.dir}/"], check=True)
        self.ssh(f"kill -HUP {self.pids[0]}")

    def stop(self):
        if self.tunnel:
            self.tunnel.terminate()
        self.ssh(f"kill {' '.join(self.pids)} 2>/dev/null; sleep 1; rm -rf {self.dir}")


async def until(pred, timeout):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        await asyncio.sleep(0.1)
    return pred()


async def scenario(tmp, hub, hub_port, mqtt_port, store_path, hub_conf):
    svc = await nats.connect(f"nats://127.0.0.1:{hub_port}", user_credentials=str(tmp / "hub/creds/bridge.creds"), allow_reconnect=False)
    js = svc.jetstream()
    await js.add_stream(StreamConfig(name="READINGS_acme", subjects=["sensors.acme.>"], max_age=86400,
                                     max_bytes=64 * 1024 * 1024, discard="old"))   # on the hub, as the bridge does

    async def stored():
        return (await js.stream_info("READINGS_acme")).state.messages

    gw1_jwt, gw2_jwt = mint_sensor(store_path, "gw-1"), mint_sensor(store_path, "gw-2")
    gw1, gw2 = Gateway(gw1_jwt, "gw-1", mqtt_port), Gateway(gw2_jwt, "gw-2", mqtt_port)
    try:
        before = await stored()
        up = gw1.open() and gw2.open()
        gw1.send("sensors/acme/gw-1/temp-1")
        gw2.send("sensors/acme/gw-2/temp-1")
        landed = await _grew(stored, before, 2)
        check(up and landed, f"L1 two gateways on the leaf's MQTT: connected {up}, both readings in the hub's READINGS_acme {landed}")

        c = claims(gw1_jwt)
        r = subprocess.run([str(BRIDGE), "--revoke", "--key", c["sub"], "--conf", str(hub_conf)],
                           env=dict(os.environ, OPERATOR_SEED=operator_seed(store_path),
                                    ZB_ACCOUNT_PUB=c["nats"]["issuer_account"]), capture_output=True, text=True)
        assert r.returncode == 0, r.stderr
        t0 = time.monotonic()
        hub.reload()
        closed = await until(lambda: gw1.closed, 15)
        delay = time.monotonic() - t0
        before = await stored()
        gw1.send("sensors/acme/gw-1/temp-1")
        await asyncio.sleep(1)
        n = await stored() - before
        check(closed and n == 0, f"L2 revoked at the hub{hub.where}: gw-1's live session on the leaf closed {closed} after {delay:.1f} s (feed polled every 1 s), +{n} stored after it")

        again = Gateway(gw1_jwt, "gw-1", mqtt_port)
        back = again.open()
        again.shut()
        check(not back, f"L3 gw-1's JWT refused at a new MQTT connection to the leaf: accepted {back}")

        before = await stored()
        gw2.send("sensors/acme/gw-2/temp-1")
        landed = await _grew(stored, before, 1)
        check(not gw2.closed and landed, f"L4 gw-2 on the same leaf untouched: session open {not gw2.closed}, its reading stored {landed}")
    finally:
        gw1.shut()
        gw2.shut()
        await svc.close()


async def _grew(stored, before, n, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if await stored() - before == n:
            return True
        await asyncio.sleep(0.2)
    return await stored() - before == n


def operator_seed(store_path) -> str:
    return next(l.split("=", 1)[1] for l in store_path.read_text().splitlines() if l.startswith("OPERATOR_SEED="))


def run():
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="zb-leaf-sensor-revoke-"))
    hub = supervisor = None
    remote = os.environ.get("ZB_HUB_SSH")
    try:
        r = subprocess.run([str(BRIDGE), "--init-nats", "operator", "--dir", str(tmp / "hub"), "--js-domain", "hub"], capture_output=True, text=True)
        assert r.returncode == 0, r.stderr
        store_path = tmp / "hub/operator.store"
        original = (tmp / "hub/nats-server.conf").read_text()
        trust_text = original[:original.index("\nport:")]
        _, account = runtime.pinned(trust_text)
        hub_port, link_port, leaf_port, mqtt_port = port(), port(), port(), port()
        hub_conf = tmp / "hub/nats-server.conf"
        hub_data = f"/tmp/{tmp.name}/hub-data" if remote else f"{tmp}/hub-data"
        hub_conf.write_text(trust_text + f'\nserver_name: hub\nhost: "127.0.0.1"\nport: {hub_port}\n'
                            f'leafnodes {{ listen: "127.0.0.1:{link_port}" }}\njetstream {{ domain: hub, store_dir: "{hub_data}" }}\n')
        leaf = tmp / "leaf"
        leaf.mkdir()
        (leaf / "trust.conf").write_text(trust_text)
        link = subprocess.run([str(BRIDGE), "--mint-leaf", "--name", "lf-edge1", "--tenant", "acme", "--store", str(store_path)], capture_output=True, text=True)
        assert link.returncode == 0, link.stderr
        (leaf / "link.creds").write_text(link.stdout)
        (leaf / "nats-server.conf").write_text(
            f'include ./trust.conf\nserver_name: lf-edge1\nhost: "127.0.0.1"\nport: {leaf_port}\n'
            f'jetstream {{ domain: lf-edge1, store_dir: "{tmp}/leaf-data" }}\nmqtt {{ port: {mqtt_port} }}\n'
            f'leafnodes {{ remotes: [{{url:"nats://127.0.0.1:{link_port}", credentials:"{leaf}/link.creds", account:"{account}"}}] }}\n')
        hub = RemoteHub(tmp, hub_conf, account, remote, [hub_port, link_port, port()]) if remote else LocalHub(tmp, hub_conf, account)
        with open(tmp / "supervisor.log", "w") as out:
            supervisor = subprocess.Popen([sys.executable, str(WATCHER), "--config", str(leaf / "nats-server.conf"),
                "--pinned", str(leaf / "trust.conf"), "--state-dir", str(tmp / "active"),
                "--feed", f"https://localhost:{hub.feed_port}/nats-account", "--ca", str(tmp / "https.crt"),
                "--link-creds", str(leaf / "link.creds"), "--leaf-name", "lf-edge1", "--tenants", "acme",
                "--interval", "1", "--max-stale", "60"], stdout=out, stderr=out)
        for _ in range(100):   # the leaf's MQTT listener, once the watcher has started it
            if subprocess.run(["nc", "-z", "127.0.0.1", str(mqtt_port)], capture_output=True).returncode == 0:
                break
            time.sleep(0.1)
        else:
            sys.exit("the leaf's MQTT listener never came up:\n" + (tmp / "supervisor.log").read_text()[-1500:])
        asyncio.run(scenario(tmp, hub, hub_port, mqtt_port, store_path, hub_conf))
    finally:
        if supervisor:
            supervisor.terminate()
            try:
                supervisor.wait(10)
            except subprocess.TimeoutExpired:
                supervisor.kill()
        if hub:
            hub.stop()
        if failed:
            for f in ("supervisor.log", "hub.log"):
                if (tmp / f).exists():
                    print(f"--- {f}\n" + (tmp / f).read_text()[-1500:])
        shutil.rmtree(tmp, ignore_errors=True)
    print("PASS" if not failed else f"FAIL ({failed})")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(run())

#!/usr/bin/env python3
"""Revoking a sensor gateway's credential, proven on a real nats-server over MQTT.

A sensor's JWT is a bearer token (`bridge --mint-sensor`): whoever holds it publishes as that gateway,
with no key to sign with, for as long as it lives. Revocation is therefore the one way to stop a
stolen or leaked gateway credential before it expires. `bridge --revoke --key U… --conf` writes the
key into the account JWT's revocations; the server reads it on a reload.

  V1 two gateways of one tenant publish their readings over MQTT, the JWT as the password;
  V2 gw-1's key is revoked and the server reloaded: gw-1's LIVE MQTT session is closed, and what it
     publishes afterwards is not stored;
  V3 gw-1's JWT is refused at a new connection, over MQTT and over NATS;
  V4 gw-2, same tenant, untouched: it still connects and publishes;
  V5 the lifetime: `--ttl-days 90` puts the expiry 90 days out; the default is reported, not judged.

Usage:  scripts/scenarios/.venv/bin/python scripts/scenarios/sensor_revoke.py
"""
import asyncio, base64, json, os, pathlib, re, shutil, subprocess, sys, tempfile, time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import zb  # noqa: E402
import nats  # noqa: E402
from nats.js.api import StreamConfig  # noqa: E402

BRIDGE = zb.ROOT / "zig-out" / "bin" / "bridge"
PORT, MQTT = 14262, 11893   # not readings_roles' ports: the two may run in one battery
URL = f"nats://127.0.0.1:{PORT}"
failed = 0


def check(good, label):
    global failed
    if good:
        zb.ok(label)
    else:
        zb.bad(label)
        failed += 1


def mint(tmp, name, *extra):
    r = subprocess.run([str(BRIDGE), "--mint-sensor", "--name", name, "--tenant", "acme",
                        "--store", str(tmp / "zb-nats" / "operator.store"), *extra], capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"--mint-sensor failed: {r.stderr[-300:]}")
    return re.search(r"-----BEGIN NATS USER JWT-----\s*(\S+)\s*------END", r.stdout).group(1)


def claims(jwt: str) -> dict:
    body = jwt.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))


class Gateway:
    """One MQTT session that stays open, as a gateway's does, and says when the server closes it."""

    def __init__(self, jwt: str, name: str, port: int = MQTT):
        import paho.mqtt.client as mqtt
        self.connected, self.closed, self.port = None, False, port
        self.c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"{name}-{int(time.time() * 1000)}")
        self.c.username_pw_set(name, jwt)
        self.c.on_connect = lambda cl, u, f, rc, p=None: setattr(self, "connected", not rc.is_failure)
        self.c.on_disconnect = lambda *a: setattr(self, "closed", True)
        self.c.reconnect_delay_set(60, 60)   # no quiet reconnect between the checks

    def open(self) -> bool:
        try:
            self.c.connect("127.0.0.1", self.port, 30)
        except Exception:
            return False
        self.c.loop_start()
        for _ in range(30):
            if self.connected is not None or self.closed:
                break
            time.sleep(0.1)
        return bool(self.connected) and not self.closed

    def send(self, topic: str):
        try:
            self.c.publish(topic, json.dumps({"value": -18.0, "ts_ms": int(time.time() * 1000)}), qos=1).wait_for_publish(2)
        except Exception:
            pass   # a closed session cannot publish: what matters is what the stream holds

    def shut(self):
        self.c.loop_stop()
        self.c.disconnect()


async def stored(js) -> int:
    return (await js.stream_info("READINGS_acme")).state.messages


async def nats_refused(jwt: str) -> bool:
    try:
        async def quiet(e):   # the refusal is the expected outcome, not an error to print
            pass
        nc = await nats.connect(URL, user_jwt_cb=lambda: jwt.encode(), signature_cb=lambda n: b"",
                                allow_reconnect=False, connect_timeout=3, error_cb=quiet)
    except Exception:
        return True
    await nc.close()
    return False


async def until(pred, timeout=5.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        await asyncio.sleep(0.1)
    return pred()


async def main(tmp: pathlib.Path, ns: subprocess.Popen):
    nsd = tmp / "zb-nats"
    svc = await nats.connect(URL, user_credentials=str(nsd / "creds" / "bridge.creds"), allow_reconnect=False)
    js = svc.jetstream()
    await js.add_stream(StreamConfig(name="READINGS_acme", subjects=["sensors.acme.>"], max_age=86400,
                                     max_bytes=64 * 1024 * 1024, discard="old"))   # as the bridge does at boot

    gw1_jwt, gw2_jwt = mint(tmp, "gw-1"), mint(tmp, "gw-2")
    gw1, gw2 = Gateway(gw1_jwt, "gw-1"), Gateway(gw2_jwt, "gw-2")
    try:
        before = await stored(js)
        up = gw1.open() and gw2.open()
        gw1.send("sensors/acme/gw-1/temp-1")
        gw2.send("sensors/acme/gw-2/temp-1")
        await asyncio.sleep(0.5)
        n = await stored(js) - before
        check(up and n == 2, f"V1 two gateways publish over MQTT with their JWT: connected {up}, +{n} stored")

        c = claims(gw1_jwt)
        r = subprocess.run([str(BRIDGE), "--revoke", "--key", c["sub"], "--conf", str(nsd / "nats-server.conf")],
                           env=dict(os.environ, OPERATOR_SEED=store(tmp)["OPERATOR_SEED"],
                                    ZB_ACCOUNT_PUB=c["nats"]["issuer_account"]), capture_output=True, text=True)
        if r.returncode != 0:
            sys.exit(f"--revoke --key failed: {r.stderr[-300:]}")
        ns.send_signal(1)   # SIGHUP: the server reads the account JWT with its new revocation
        closed = await until(lambda: gw1.closed)
        before = await stored(js)
        gw1.send("sensors/acme/gw-1/temp-1")
        await asyncio.sleep(0.5)
        n = await stored(js) - before
        check(closed and n == 0, f"V2 revoked, the server reloaded: gw-1's live MQTT session closed {closed}, +{n} stored after it")

        again = Gateway(gw1_jwt, "gw-1")
        mqtt_in = again.open()
        again.shut()
        nats_no = await nats_refused(gw1_jwt)
        check(not mqtt_in and nats_no, f"V3 gw-1's JWT is refused at a new connection: MQTT accepted {mqtt_in}, NATS refused {nats_no}")

        before = await stored(js)
        gw2.send("sensors/acme/gw-2/temp-1")
        await asyncio.sleep(0.5)
        n = await stored(js) - before
        check(not gw2.closed and n == 1, f"V4 gw-2 of the same tenant untouched: session open {not gw2.closed}, +{n} stored")
    finally:
        gw1.shut()
        gw2.shut()
        await svc.close()

    default_days = (claims(gw2_jwt)["exp"] - claims(gw2_jwt)["iat"]) / 86400
    short = claims(mint(tmp, "gw-3", "--ttl-days", "90"))
    days = (short["exp"] - short["iat"]) / 86400
    check(days == 90, f"V5 --ttl-days 90 expires in {days:g} days (the default, without it: {default_days:g} days)")


def store(tmp: pathlib.Path) -> dict:
    text = (tmp / "zb-nats" / "operator.store").read_text()
    return dict(line.split("=", 1) for line in text.splitlines() if "=" in line and not line.startswith("#"))


def run():
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="zb-sensor-revoke-"))
    ns = None
    try:
        r = subprocess.run([str(BRIDGE), "--init-nats", "operator", "--force", "--port", str(PORT),
                            "--http-port", "18262", "--ws-port", "18102"], cwd=tmp, capture_output=True, text=True)
        if r.returncode != 0:
            sys.exit(f"--init-nats operator failed: {r.stderr[-300:]}")
        conf = tmp / "zb-nats" / "nats-server.conf"
        conf.write_text(conf.read_text() + f"\nserver_name: sensor_revoke\nmqtt {{\n  port: {MQTT}\n}}\n")
        ns = subprocess.Popen(["nats-server", "-c", str(conf)], stdout=open(tmp / "ns.log", "w"), stderr=subprocess.STDOUT)
        for _ in range(50):
            if subprocess.run(["nc", "-z", "127.0.0.1", str(PORT)], capture_output=True).returncode == 0:
                break
            time.sleep(0.2)
        asyncio.run(main(tmp, ns))
    finally:
        if ns:
            ns.terminate()
            ns.wait(10)
        if failed and (tmp / "ns.log").exists():
            print((tmp / "ns.log").read_text()[-1500:])
        shutil.rmtree(tmp, ignore_errors=True)
    print("PASS" if not failed else f"FAIL ({failed})")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(run())

#!/usr/bin/env python3
"""The depot demo's cold chain: three simulated probes per truck over MQTT, and the service
that answers with the last ten minutes of them.

    temperatures.py --creds temperatures.creds --devices ./devices
    echo truck-2/temp-3 >> /tmp/zb-temperatures.silent    # that probe stops (one per line)

    MQTT  sensors/_default/<truck>/temp-1..3 ─▶ stream READINGS__default ─▶ the last 10 minutes, in memory
    query._default.temperatures {"after": <seq>}  ─▶  the readings after that one

Each truck is one MQTT device with its own credential, `<devices>/<truck>.creds`
(`bridge --mint-sensor --name truck-1`), which may publish as that truck only. The service
has a responder's (`bridge --mint-responder --name temperatures`): it answers the question
and reads the stream. What it answers was read back from the stream, never taken from the
simulation, so a real probe can replace a simulated one.

The target is a decision, so it lives in PostgreSQL: `shipment_settings.target`, written by
the page and followed here in a replica. A truck's air moves to its target in a few seconds,
and a probe reads up to 0.1 °C under it: -18.1 to -18.0 by default. A probe named in the
`--silent` file sends nothing, the file being read again at each reading.

It exits when its own readings stop coming back; the service manager starts it again.
"""
import argparse, asyncio, collections, json, math, os, pathlib, random, re, sys, tempfile, threading, time

import nats
import paho.mqtt.client as mqtt
from nats.js.api import ConsumerConfig, DeliverPolicy
from zebridge import ZeBridge

TENANT = "_default"
PROBES = ("temp-1", "temp-2", "temp-3")
TARGET = -18.0                   # °C: before the replica holds the shipment's own
PERIOD_S, HISTORY_S, SILENCE_S = 2.0, 600, 30


def jwt_of(creds: pathlib.Path) -> str:
    return re.search(r"-----BEGIN NATS USER JWT-----\s*(\S+)\s*------END", creds.read_text()).group(1)


def point_of(subject: str, data: bytes):
    """(truck, probe, value) of a reading, or None for what is not one of ours."""
    parts = subject.split(".")
    try:
        v = json.loads(data)["value"]
    except (KeyError, TypeError, ValueError):
        return None
    if len(parts) != 4 or parts[3] not in PROBES or type(v) not in (int, float) or not math.isfinite(v):
        return None
    return parts[2], parts[3], v


class Readings:
    """The last ten minutes, as the stream holds them."""

    def __init__(self):
        self.points = collections.deque()   # (stream seq, truck, probe, ms, value)
        self.lock = threading.Lock()
        self.last = time.monotonic()

    def add(self, seq, truck, probe, ms, value):
        with self.lock:
            self.points.append((seq, truck, probe, ms, value))
            while self.points[0][3] < ms - HISTORY_S * 1000:
                self.points.popleft()
            self.last = time.monotonic()

    def after(self, seq: int) -> dict:
        with self.lock:
            rows = [p[1:] for p in self.points if p[0] > seq]
            top = self.points[-1][0] if self.points else 0
        return {"seq": top, "now": int(time.time() * 1000),
                "columns": ["truck", "probe", "ms", "value"], "rows": rows}


async def follow(r: Readings, url: str, creds: str, inbox: str, history: int):
    nc = await nats.connect(url, user_credentials=creds, inbox_prefix=inbox.encode(), max_reconnect_attempts=-1)
    js, stream = nc.jetstream(), f"READINGS_{TENANT}"
    # From a sequence, not a time: nats-py cannot open an ordered consumer again after a NATS
    # restart when it was started at a time (it sends both, and the server refuses).
    state = (await js.stream_info(stream)).state
    sub = await js.subscribe(f"sensors.{TENANT}.>", stream=stream, ordered_consumer=True,
        config=ConsumerConfig(deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=max(1, state.first_seq, state.last_seq - history)))
    async for m in sub.messages:
        if p := point_of(m.subject, m.data):
            r.add(m.metadata.sequence.stream, p[0], p[1], int(m.metadata.timestamp.timestamp() * 1000), p[2])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--creds", required=True, help="a responder's creds (bridge --mint-responder --name temperatures)")
    ap.add_argument("--name", default="temperatures", help="the name in those creds")
    ap.add_argument("--devices", required=True, type=pathlib.Path, help="a folder of <truck>.creds (bridge --mint-sensor)")
    ap.add_argument("--url", default=os.environ.get("NATS_URL", "nats://127.0.0.1:4222"))
    ap.add_argument("--mqtt", default="127.0.0.1:1883")
    ap.add_argument("--db", default=os.path.join(tempfile.gettempdir(), "zb-temperatures.sqlite3"), help="the replica of `shipment_settings`")
    ap.add_argument("--silent", type=pathlib.Path, default=pathlib.Path(tempfile.gettempdir(), "zb-temperatures.silent"),
                    help="probes that send nothing, one '<truck>/<probe>' per line")
    a = ap.parse_args()

    host, port = a.mqtt.rsplit(":", 1)
    devices = {}
    for creds in sorted(a.devices.glob("*.creds")):
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"depot-{creds.stem}")
        c.username_pw_set("truck", jwt_of(creds))   # any user name: the JWT is the credential
        c.connect(host, int(port), keepalive=30)
        c.loop_start()                              # reconnects by itself
        devices[creds.stem] = c
    if not devices:
        sys.exit(f"no <truck>.creds in {a.devices}")

    r = Readings()
    history = int(len(devices) * len(PROBES) * HISTORY_S / PERIOD_S)
    reader = threading.Thread(target=lambda: asyncio.run(follow(r, a.url, a.creds, f"_INBOX.{a.name}", history)), daemon=True, name="follow")
    reader.start()

    # The tables it references too: a replica without them cannot apply a row.
    with ZeBridge(nats_url=a.url, creds_path=a.creds, ca_file=os.environ.get("NATS_TLS_CA"), db_path=a.db,
                  client_id=a.name, tables=["charge_points", "trucks", "shipment_settings"], heartbeat_ms=0) as zb:
        def temperatures(q, _tenant):
            after = q.get("after", 0) if isinstance(q, dict) else 0
            return r.after(after if type(after) is int else 0)

        zb.serve([TENANT], {"temperatures": temperatures}, queue="temperatures")
        print(f"{len(devices)} truck(s) over MQTT, answering query.{TENANT}.temperatures", flush=True)
        air = {}
        while reader.is_alive() and time.monotonic() - r.last < SILENCE_S:
            targets = {s["truck_id"]: s["target"] for s in zb.query("SELECT truck_id, target FROM shipment_settings WHERE deleted_at IS NULL")}
            silent = set(a.silent.read_text().split()) if a.silent.exists() else set()
            for truck, c in devices.items():
                target = targets.get(truck, TARGET)
                air[truck] = air.get(truck, target) + 0.25 * (target - air.get(truck, target))
                for probe in PROBES:
                    if f"{truck}/{probe}" in silent:
                        continue
                    value = round(air[truck] - random.uniform(0, 0.1), 3)
                    c.publish(f"sensors/{TENANT}/{truck}/{probe}", json.dumps({"value": value, "ts_ms": int(time.time() * 1000)}))
            time.sleep(PERIOD_S)
    sys.exit(f"no reading came back from READINGS_{TENANT} for {SILENCE_S} s")


if __name__ == "__main__":
    main()

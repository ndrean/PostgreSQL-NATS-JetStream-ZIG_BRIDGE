#!/usr/bin/env python3
"""A resent reading, archived by both archivers and read by the responder (examples/16-archive).

A gateway that buffers while offline resends what it could not confirm: over MQTT 3.1.1 nothing
marks a resend, so the stream holds the same (sensor, kind, sensor time) twice. The archive's
contract (examples/16-archive/README.md, "Count resent readings once"): the latest arrival wins,
within a flush in the file, across flushes in the reader.

For the Python archiver and the native one, each on its own tenant:

  D1 a reading resent before the flush (same sensor, kind and sensor time, another value): the file
     holds one row, the resend's value;
  D2 a reading resent after its flush: the second file holds it again, so the archive has it twice,
     and the responder's view counts it once, with the resend's value;
  D3 the two archivers write the same rows.

A reader that queries the Parquet files directly (DuckDB on S3) must deduplicate as the responder
does: `QUALIFY row_number() OVER (PARTITION BY sensor_id, kind, sensor_ts ORDER BY stream_seq DESC) = 1`.

Needs what archiver_native.py needs: nats-server, a local S3 on 127.0.0.1:8333 with its keys,
`zig build archiver readings-fetch`, and boto3 + duckdb in the venv.

Usage:  scripts/scenarios/.venv/bin/python scripts/scenarios/archive_duplicates.py
"""
import asyncio, json, pathlib, shutil, socket, subprocess, sys, tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "zb-python" / "src"))   # responder.py imports zebridge
import archiver_native as an  # noqa: E402  (sets S3_ENDPOINT and puts examples/16-archive on the path)
import common  # noqa: E402
import nats  # noqa: E402
import zb  # noqa: E402
from responder import Readings  # noqa: E402

N = 30            # readings per flush, over 3 sensors
KEY = ("s1", "temp", an.T0 + 1)   # the reading D2 resends
failed = 0


def check(label, cond):
    global failed
    (zb.ok if cond else zb.bad)(label)
    failed += not cond


async def publish(nc, tenant, sensor, ms, value):
    await nc.publish(f"sensors.{tenant}.{sensor}.temp", json.dumps({"value": value, "ts_ms": ms}).encode())


async def last_seq(js, tenant):
    return (await js.stream_info(common.stream_for(tenant))).state.last_seq


async def one_archiver(nc, js, tmp, name, archive):
    t = f"dup-{name}"
    await common.ensure_for_tests(js, t)
    await common.reset_tenant(js, t)

    for i in range(N):
        await publish(nc, t, f"s{i % 3}", an.T0 + i, float(i))
    await publish(nc, t, "s0", an.T0, 100.0)   # D1: resent before the flush, another value
    await nc.flush()
    await an.settle(js, t, N + 1)
    code, out, err = archive(t)
    m, rows = await an.archive_rows(nc, t)
    s0 = [r for r in rows if r[:3] == ("s0", "temp", an.T0)]
    check(f"D1 {name}: resent before the flush, the file holds it once (exit {code}, {len(s0)} row(s), value {s0 and s0[0][3]})",
          code == 0 and len(s0) == 1 and s0[0][3] == 100.0 and len(rows) == N)
    if code:
        print(out[-800:], err[-800:])

    await publish(nc, t, KEY[0], KEY[2], 200.0)   # D2: resent after its flush
    await nc.flush()
    await an.settle(js, t, N + 2)
    code, out, err = archive(t)
    m, rows = await an.archive_rows(nc, t)
    twice = [r for r in rows if r[:3] == KEY]
    r = Readings(tmp / name)
    r.manifest(m)
    seen = r.query("SELECT count(*), max(value) FILTER (WHERE sensor_id = ? AND epoch_ms(sensor_ts) = ?) FROM readings",
                   (KEY[0], KEY[2]))["rows"][0]
    check(f"D2 {name}: resent after its flush, the archive holds it twice ({len(twice)} rows in {len(m['files'])} files), "
          f"the responder counts {seen[0]} readings of {N} and reads the resend's value {seen[1]}",
          code == 0 and len(twice) == 2 and len(m["files"]) == 2 and seen[0] == N and seen[1] == 200.0)
    return sorted(r[:4] for r in rows)


async def main(tmp):
    srv = subprocess.Popen(["nats-server", "-js", "-p", str(an.PORT), "-sd", str(tmp / "js")],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", an.PORT), timeout=1).close()
                break
            except OSError:
                await asyncio.sleep(0.1)
        nc = await nats.connect(an.URL)
        js = nc.jetstream()
        py = await one_archiver(nc, js, tmp, "python", an.python_archiver)
        native = await one_archiver(nc, js, tmp, "native", an.native_archiver)
        check(f"D3 the two archivers write the same rows ({len(py)} and {len(native)})", py == native)
        await nc.close()
    finally:
        srv.terminate()
        srv.wait(10)


if __name__ == "__main__":
    if not an.ready():
        sys.exit(1)
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="zb-dup-"))
    try:
        asyncio.run(main(tmp))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("PASS" if not failed else f"FAIL ({failed})")
    sys.exit(1 if failed else 0)

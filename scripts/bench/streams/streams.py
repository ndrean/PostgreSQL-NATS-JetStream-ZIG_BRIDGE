"""How one nats-server holds N tenants' streams: create time, memory, reserved storage, restart time.

Each tenant gets what the bridge gives it (src/bridge.zig): CDC_<t> on cdc.<t>.>, READINGS_<t> on
sensors.<t>.> (discard old), and the generations object store gen-<t> (stream OBJ_gen-<t>). The server
is a private one (its own port, store and conf), so the crash-test stack on :4222 is untouched.

    python3 streams.py --tenants 1000 --cdc-mib 16 --readings-mib 8 --file-store-gib 30
    python3 streams.py --tenants 1000 --fill 100     # 100 small messages per CDC/READINGS stream first

Run on the scratch VPS, in a venv with nats-py. Deletes its store at the end unless --keep.
"""
import argparse, asyncio, json, os, pathlib, shutil, subprocess, sys, time, urllib.request

PORT, MON = 4322, 8322


def rss_mib(pid: int) -> float:
    for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) / 1024
    return 0.0


def jsz() -> dict:
    with urllib.request.urlopen(f"http://127.0.0.1:{MON}/jsz", timeout=10) as r:
        return json.load(r)


def start(binary: str, conf: pathlib.Path) -> tuple[subprocess.Popen, float]:
    """The server and the seconds until /healthz says JetStream has recovered every stream."""
    t0 = time.monotonic()
    p = subprocess.Popen([binary, "-c", str(conf)], stdout=subprocess.DEVNULL, stderr=open(conf.parent / "server.log", "a"))
    while True:
        if p.poll() is not None:
            sys.exit(f"🔴 nats-server exited ({p.returncode}): see {conf.parent / 'server.log'}")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{MON}/healthz", timeout=2) as r:
                if r.status == 200:
                    return p, time.monotonic() - t0
        except Exception:
            pass
        time.sleep(0.2)


def stop(p: subprocess.Popen) -> float:
    t0 = time.monotonic()
    p.terminate()
    p.wait(timeout=300)
    return time.monotonic() - t0


def report(label: str, p: subprocess.Popen, extra: str = ""):
    j = jsz()
    print(f"{label}: streams {j.get('streams')} · RSS {rss_mib(p.pid):.0f} MiB · reserved storage "
          f"{j.get('reserved_storage', 0) / 2**30:.1f} GiB of {j.get('config', {}).get('max_storage', 0) / 2**30:.1f} · "
          f"stored {j.get('storage', 0) / 2**20:.1f} MiB {extra}", flush=True)


async def create(n: int, cdc_bytes: int, readings_bytes: int, fill: int, p: subprocess.Popen):
    import nats
    from nats.js.api import DiscardPolicy, StorageType, StreamConfig, StoreCompression
    nc = await nats.connect(f"nats://127.0.0.1:{PORT}")
    js = nc.jetstream(timeout=30)
    dup = 120.0
    t0 = time.monotonic()
    for i in range(n):
        t = f"t{i:05d}"
        try:
            await js.add_stream(StreamConfig(name=f"CDC_{t}", subjects=[f"cdc.{t}.>"], max_age=1800.0, max_msgs=10_000_000,
                                             max_bytes=cdc_bytes, duplicate_window=dup, compression=StoreCompression.S2,
                                             allow_direct=True, storage=StorageType.FILE))
            await js.add_stream(StreamConfig(name=f"READINGS_{t}", subjects=[f"sensors.{t}.>"], max_age=86400.0,
                                             max_bytes=readings_bytes, discard=DiscardPolicy.OLD, duplicate_window=dup,
                                             compression=StoreCompression.S2, storage=StorageType.FILE))
            await js.create_object_store(f"gen-{t}")
        except Exception as e:
            print(f"🔴 tenant {i} ({t}) refused: {type(e).__name__} {getattr(e, 'description', None) or e}", flush=True)
            break
        for k in range(fill):
            await js.publish(f"cdc.{t}.items.insert", b'{"id":%d,"name":"row"}' % k)
            await js.publish(f"sensors.{t}.truck1.temp", b'{"c":-18.5,"ms":%d}' % k)
        if (i + 1) % 100 == 0:
            report(f"  {i + 1} tenants, {time.monotonic() - t0:.1f}s", p)
    print(f"created {i + 1} tenant(s) in {time.monotonic() - t0:.1f}s", flush=True)
    await nc.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tenants", type=int, default=1000)
    ap.add_argument("--cdc-mib", type=int, default=16)
    ap.add_argument("--readings-mib", type=int, default=8)
    ap.add_argument("--file-store-gib", type=int, default=30, help="the conf's max_file_store")
    ap.add_argument("--fill", type=int, default=0, help="messages per CDC and per READINGS stream")
    ap.add_argument("--dir", default=os.path.expanduser("~/streams-run"))
    ap.add_argument("--nats-server", default=shutil.which("nats-server") or "/usr/local/bin/nats-server")
    ap.add_argument("--keep", action="store_true", help="keep the store and conf afterwards")
    a = ap.parse_args()

    d = pathlib.Path(a.dir)
    if d.exists():
        sys.exit(f"🔴 {d} exists: a previous run's store; remove it or pass --dir")
    (d / "store").mkdir(parents=True)
    conf = d / "nats.conf"
    conf.write_text(f"""port: {PORT}
http: 127.0.0.1:{MON}
server_name: streams-bench
jetstream {{
  store_dir: "{d / 'store'}"
  max_file_store: {a.file_store_gib}GB
  max_memory_store: 256MB
  sync_interval: "5s"
  limits {{ default_max_consumers: 20000 }}
}}
""")
    need = a.tenants * (a.cdc_mib + a.readings_mib) / 1024
    print(f"{a.tenants} tenants × ({a.cdc_mib} + {a.readings_mib}) MiB = {need:.1f} GiB reserved, against max_file_store {a.file_store_gib} GiB", flush=True)

    p, up = start(a.nats_server, conf)
    try:
        report(f"empty server up in {up:.1f}s", p)
        asyncio.run(create(a.tenants, a.cdc_mib << 20, a.readings_mib << 20, a.fill, p))
        report("after creation", p)
        down = stop(p)
        p, up = start(a.nats_server, conf)
        report(f"restart: stopped in {down:.1f}s, healthy again in {up:.1f}s", p)
        time.sleep(30)
        report("30 s later", p, f"· store on disk {subprocess.run(['du', '-sh', str(d / 'store')], capture_output=True, text=True).stdout.split()[0]}")
    finally:
        stop(p)
        if not a.keep:
            shutil.rmtree(d)
            print(f"removed {d}")


if __name__ == "__main__":
    main()

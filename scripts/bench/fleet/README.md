# Fleet: how many devices one NATS server and one bridge carry

Simulated trucks in zones (tenants): every truck connected, each reporting its position every 10 s,
each change reaching the 100 trucks of its zone. `fleet.py` runs growing fleets and stops at the
first that does not keep up; its docstring says what each phase does.

## Run it

Needs Docker, `psql`, `nats-server` 2.15, Zig, and the scenarios' venv (`scripts/scenarios/.venv`).
Nothing of a shared stack is used: PostgreSQL and NATS are containers of its own, removed at the end.

```sh
git submodule update --init
zig build -Doptimize=ReleaseFast
caffeinate -i scripts/scenarios/.venv/bin/python scripts/bench/fleet/fleet.py --sizes 4000,8000,16000 --json fleet.json
```

Give Docker most of the memory first (OrbStack: Settings → System → Memory): by default it may get
half, and NATS needs about 0.5 MB a truck. `--per`, `--every` and `--load` change the fleet's shape.

## What it does not see

- The trucks open the consumers libzb opens and acknowledge as it does, but keep no replica: no
  first seed, no snapshot downloads, no writes of their own (the positions are UPDATEs in PostgreSQL).
- No TLS, no network delay, one run per size.
- The trucks share the machine with NATS: past a point the machine is the limit, not NATS.
  Their own CPU is printed for that.
- The projection is a straight line through small fleets. Locks and the single `CDC_PUBLIC` stream,
  which holds a consumer for every device, need not scale in a straight line.

## Measured

2026-12-17, 8-core Mac with 8 GB, 4 GB of it for Docker. 4,000 trucks, 40 zones:

| changes/s | deliveries/s | median | p95 | NATS |
| --- | --- | --- | --- | --- |
| 400 (the normal rate) | 40,000 | 185 ms | 305 ms | 1.3 cores, 2.1 GB |
| 800 | 80,000 | 200 ms | 430 ms | 1.9 cores, 2.2 GB |
| 1,600 | 151,000 | 830 ms | 1,445 ms | 2.5 cores, 2.3 GB |

All reconnected in 5 s; after a NATS restart under load the last was back in 15 s. Every truck got every change.

Consumer state on disk instead (`--consumer file`), 5,000 trucks in 50 zones on the same Mac: 1.9 s median
at 167 changes/s, and at 500 NATS stalled until the bridge exhausted its publish retries and stopped.

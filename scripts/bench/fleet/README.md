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

2026-12-18, M2 Pro with 16 GB, OrbStack with 11 GB and 10 CPUs. Every truck got every change unless the row says otherwise.

| trucks | connect | changes/s | deliveries/s | median | p95 | NATS |
| --- | --- | --- | --- | --- | --- | --- |
| 4,000 | 2.1 s | 400 | 40,000 | 165 ms | 260 ms | 0.84 cores, 2.1 GB |
| | | 800 | 80,000 | 170 ms | 255 ms | 1.17 cores, 2.3 GB |
| | | 1,600 | 160,000 | 190 ms | 280 ms | 1.24 cores, 2.4 GB |
| 8,000 | 4.1 s | 800 | 80,000 | 185 ms | 285 ms | 1.75 cores, 4.2 GB |
| | | 1,600 | 160,000 | 215 ms | 345 ms | 2.2 cores, 4.4 GB |
| | | 3,200 | 320,000 | 275 ms | 440 ms | 2.1 cores, 4.5 GB |
| 16,000 | 8.0 s | 1,600 | 160,000 | 415 ms | 730 ms | 2.6 cores, 7.4 GB |
| | | 3,200 | 158,000, all 160 zones short | 10.3 s | 15.4 s | 3.2 cores, 8.0 GB |

Reconnect of every truck: 4,000 in 2.0 s, 8,000 in 5.3 s. NATS restart under normal load: the last of 4,000 back after 6 s, of 8,000 after 27 s. At 16,000 the reconnect failed in the simulator, not in NATS: its one container ran out of local ports (`cannot assign requested address`, 8,209 times), so the restart phase did not run.

Per truck at the normal rate NATS holds about 450 to 520 KB and uses 0.16 to 0.22 cores per 1,000 trucks, flat from 4,000 to 16,000. The script's straight line to 80,000 trucks: 35 GB, 13 to 18 cores, 800,000 deliveries/s. A 4,000-truck customer runs with a wide margin on this machine; 16,000 is its limit at the normal rate, and doubling the rate there stalls deliveries at 160,000/s while NATS still has idle cores, a cause not found yet.

### 12,000 trucks and a NATS restart

Same machine, 120 zones. The live phases: 1,200 changes/s → 120,000 deliveries/s, median 240 ms, p95 455 ms (NATS 2.4 cores, 6.0 GB); 2,400/s → 240,000/s, p95 1.3 s; 4,800/s stalls near 300,000 deliveries/s, the ceiling 8,000 trucks also reached, with NATS at 2.5 cores.

The restart under normal load, in three runs:

| | consumer creations timed out | trucks back | the bridge |
| --- | --- | --- | --- |
| every device re-creates its consumers at once | 9,943 | 2,774 of 12,000 after 55 s | survived, by luck of timing |
| devices spread over a random 0–10 s | 0 | all, the last after 30 s | stopped: 5 publish retries spent in 3 s |
| the spread, and the bridge waits for NATS | 0 | all, the last after 35 s, every truck got every change | waited, 6 backoffs, no restart |

A NATS restart forgets every tail consumer (they live in its memory), so every device creates them again through the one JetStream API. Both clients now wait a random part of 10 s first (libzb `reconnect_spread_ms`, zb-client-ts `RECONNECT_SPREAD_MS`), and the simulator does the same. The bridge used to treat a NATS that is away during a multi-lane publish like one that refuses; it now waits for it, as it already did on the single-lane path and at startup. A fixed 10 s window means the rate of creations grows with the fleet: about 2,400/s here, 16,000/s at 80,000 trucks.

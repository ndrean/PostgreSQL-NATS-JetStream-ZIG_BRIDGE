# Hub storm kit

The whole hub on one server: PostgreSQL (the distribution's), nats-server with MQTT, and the bridge, mutation admission and the sweeper from the latest `zebridge` package. A second machine runs driver apps (real libzb clients, [../storm.py](../storm.py)) and MQTT gateways ([../mqtt/generator.sh](../mqtt/generator.sh)). Then nats-server is killed under all of them. It measures what the gateway-only storm ([../mqtt](../mqtt/README.md)) could not: the bridge, PostgreSQL and the apps' memory on NATS. A test tool for rented throwaway servers, never for a hub in use.

```sh
SERVER=debian@1.2.3.4 GEN=debian@5.6.7.8 APPS=3000 GATEWAYS=50000 storm/hub/run.sh
```

What it does, in order (every step is a script, no manual step):

1. Copies the kit to both machines and installs it: [hub.sh](hub.sh) `setup` on the server, emqtt-bench and the `zebridge` Python package (the server's version) on the generator.
2. `hub.sh init`: a new operator (`bridge --init-nats operator`), a database with the init SQL and the storm table ([../setup.sql](../setup.sql)), `APPS` invites, and one sensor JWT for every gateway, all in tenant `storm`. Then `hub.sh start`, which ends with `bridge --diagnose`.
3. All apps enroll at once at the bridge's `/enroll` (32 in parallel), timed.
4. The gateways connect, `RATE` a second.
5. The apps start cold together and seed. After `SETTLE` s, app 0 writes one marker a second for `MARKERS` s. `KILL_AFTER` s into them, nats-server is SIGKILLed and started again, and the script times everything coming back.

Results go to `results/<date>/`:
- `summary.txt`: each step's time; the apps' time to synced, marker latency and longest gap.
- `server.csv`: every 5 s, the machine, the network and each unit's CPU and memory (nats, bridge, admission, sweeper, PostgreSQL).
- `gen.csv`: the same on the generator.
- `apps.json`: every app's numbers.

The other settings are at the top of [run.sh](run.sh). `SERVER` and `GEN` may be the same machine, for a rehearsal.

The throwaway operator's secrets (invite codes, sensor JWT) go from server to generator through an ssh pipe, never into a file on the Mac. The services run as root, and `operator.store` stays on the server: a real hub follows [DEPLOYMENT](../../DEPLOYMENT.md).

## Rehearsal, 2026-12-25

On the scratch VPS (2 vCPU, 3.8 GB, Ubuntu 26.04, `EB_DIST=ubuntu24.04`), as both server and generator: `APPS=150 GATEWAYS=2000 RATE=500 SETTLE=40 MARKERS=60 KILL_AFTER=20`, about 4 minutes from start to results, no manual step.

| Step | Result |
| --- | --- |
| Enroll 150 apps | 9 s |
| 2,000 gateways | connected in 9 s |
| 150 apps, cold | all synced, median 6.7 s, slowest 7.7 s |
| SIGKILL nats-server, 2,154 connected | all back 6 s after it answered |
| Markers (60, each to 149 apps) | every app got them; longest gap per app median 7.7 s, slowest 12.7 s |

On the generator, an app takes about 9 MB (the Python process, 60 apps each): a 30 GB generator holds about 2,000 apps beside 50,000 plain gateways.

## Rented run, 2026-12-25

OVH Gravelines, Debian 13: the hub on a b3-32 (8 vCPU, 30 GB), bridge 0.3.7, PostgreSQL 17, nats-server 2.15.4; generators a b3-32 (2,200 apps and 50,000 gateways) and a b3-64 (5,000 apps). `APPS=2200 APPS2=5000 GATEWAYS=50000 SETTLE=180 MARKERS=240 KILL_AFTER=30 KILLS=2`.

| Step | Result |
| --- | --- |
| Enrollment, 7,200 apps (two generators, 32 in parallel each) | 204 s, 0 failed; bridge ≤ 35 % of a core, PostgreSQL ≤ 55 % |
| 50,000 gateways | connected in 59 s; nats-server 3.15 GB |
| 7,200 apps, cold | all synced (median 8–14 s); 718 Mbit/s out of the hub for ~20 s; nats-server ~5.8 GB (~0.37 MB per app) |
| SIGKILL nats-server, 57,204 connected | all back 36 s after it answered |
| Second SIGKILL, 11 s later | all back 23 s after it answered |
| Markers through admission, PostgreSQL and the bridge | every app got them; longest gap per app at most 32 s over both crashes |

The hub's machine peaked at 62 % CPU and 9.3 GB; nats-server at 7.0 GB, no slow consumers; the bridge at 263 MB. `CDC_PUBLIC` held 7,200 consumers before, between and after both crashes: a hub crash creates no new consumers (the apps keep theirs, JetStream restores them), so `default_max_consumers` is reached by a mass app restart, not by a hub crash. The b3-64 generator peaked at 60 of 61 GB (its marker writer wrote 142 of 240), so the apps' tail latencies are partly the generator's.

An app takes ~10.5 MB on a generator (the Python process): about 2,200 apps beside 50,000 gateways on a b3-32, 5,000 on a b3-64.

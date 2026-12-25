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

# MQTT gateway storm

Simulated BLE gateways (emqtt-bench) connect to a bare nats-server over MQTT, each with the same sensor JWT and its own client ID, and publish one reading every 30 s into a `READINGS_acme` stream. `run.sh` adds them in steps, then kills nats-server with SIGKILL and times how long they take to all reconnect. It runs plain MQTT first, then TLS. It is a test for two rented machines (server and generator), never for a server in use.

## Before the rental

```sh
zig build -Doptimize=ReleaseFast                 # the bridge, for --init-nats and --mint-sensor
storm/mqtt/prepare.sh storm/mqtt/bundle          # throwaway operator, sensor JWT, self-signed TLS pair
```

## The run

Both machines must be in the same region, on Ubuntu 24.04 or Debian 13, reachable with your SSH key, with passwordless `sudo`.

```sh
SERVER=ubuntu@<server ip> GEN=ubuntu@<generator ip> storm/mqtt/run.sh
```

- `SERVER_ADDR`: the address the generator dials. It defaults to the server's SSH address; use its private address if the two share a network.
- `STEPS`: the gateways added at each step. The default `5000 5000 10000 15000 15000` reaches 50,000. One generator address reaches at most about 64,000 gateways on one server port.
- `RATE`: new connections per second during the ramp (default 1000).
- `HOLD`: seconds held after each step (default 60).
- `MODES`: `plain tls` (default), or one of the two.
- `CPUS`, `MEM`: confine nats-server to a smaller machine's share, e.g. `CPUS=0-3 MEM=15G` for 4 vCPUs (systemd `AllowedCPUs`, `MemoryMax`). The kernel's network work still uses every core.

The results go to `storm/mqtt/results/<date>/`:
- `summary.txt`: one line per step and per storm;
- `server-<mode>.csv` and `gen-<mode>.csv`: one line every 5 s with machine CPU, memory and TCP sockets, plus nats-server's connections, memory, CPU, `in_msgs` and slow consumers.

## After the run

Delete both machines, `storm/mqtt/bundle` and the results you do not keep. The bundle holds the secrets of a test operator.

## Rehearsal, 2026-12-25

The scratch VPS (2 vCPU, 3.8 GB) ran as both server and generator, nats-server 2.15.4, 2,000 gateways:

| | Plain MQTT | TLS |
|---|---|---|
| nats-server memory at 2,000 gateways | 121 MB (about 60 KB each) | 138 MB (about 70 KB each) |
| All back after SIGKILL | 6 s after the kill | 14 s after the kill |

On the generator, each emqtt-bench process takes about 560 MB to start, plus about 60 KB per gateway.

## Rented run, 2026-12-25

Two OVH b3-32 (8 vCPU, 30 GB, Gravelines, Debian 13), one server and one generator, nats-server 2.15.4. "Capped" is the same server with nats-server confined to 4 CPUs and 15 GB (`CPUS=0-3 MEM=15G`), a stand-in for a b3-16 that is slightly optimistic: the kernel's network work still used all 8 cores.

| | Gateways | nats-server memory | nats-server CPU, peak | Server machine CPU, peak | All back after SIGKILL |
|---|---|---|---|---|---|
| Plain | 50,000 | 2.6 GB | 4.2 cores | 34 % | 35 s |
| Plain | 80,000 | 5.0 GB | 5.8 cores | 46 % | 36 s |
| Plain, capped | 80,000 | 4.9 GB | 3.4 cores | 35 % | 39 s |
| TLS (`STORM=clients`, 5,000/s) | 50,000 | 3.0–3.4 GB | 5.0 cores | 54 % | 30 s |
| TLS, capped | 50,000 | 4.3 GB | 3.4 cores | 44 % | 49,960 in about 45 s; 40 closed during the handshake and never retried |

- About 50–70 KB of nats-server memory per gateway. The ramp ran at 1,000 new connections a second with no failure.
- The generator reached 100 % CPU in every storm, so the storm times are partly the generator's.
- Things the tools needed that real gateways do not:
  - emqtt-bench 0.6.4 crashes a TLS client that reconnects (`badmatch {error,einval}` in `ssl:emulated_options`) and never restarts it: use `STORM=clients` for TLS.
  - Its TLS clients take about 300 KB each (18.5 GB at 50,000), so 80,000 over TLS needs two generators.
  - Past about 64,000 gateways, the generator needs a second source address: `ADDR6`, `GEN6` and `GEN4`. Without `GEN4`, the IPv4 gateways ran out of ports after the crash.
  - OVH declares the instances' IPv6 `/64` on-link but forwards only through its gateway, so each machine needs `ip -6 route replace <other>/128 via <gateway>` before IPv6 works between them.

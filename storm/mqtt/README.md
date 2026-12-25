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

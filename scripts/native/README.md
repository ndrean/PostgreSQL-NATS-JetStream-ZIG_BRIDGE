# Native (no-Docker) stack

PostgreSQL + NATS JetStream, run directly on the host — no Docker, no OrbStack/Docker Desktop VM.

Exists because that virtualization layer is not free: measured on this project, the same 2M-row burst went from ~67k events/s at ~100%+ bridge CPU under Docker to ~189k events/s at ~86% CPU natively — a ~3x difference attributable entirely to the VM's I/O virtualization, not to the bridge, the schema, or anything Docker-compose-specific in configuration. See README md's "measured throughput" section for the full comparison.

Configured identically to `docker-compose.full.yml`'s `postgres-primary` and the `nats-config-gen`/`nats-init` services — same PostgreSQL flags, same `nats-server.conf.template` rendering, same MUTATIONS/REQUESTS streams and KV buckets from `grammar.json` (the bridge creates and reconciles the CDC/INIT stream family itself at boot, from `zebridge_catalogue`) — so a native run and a Docker run differ only in the virtualization layer, nothing else.

> No Homebrew PostgreSQL, `nats-server` or `nsc` on this machine, or you only run the scenarios? [`scripts/dev`](../dev/README.md) starts the same stack in Docker Compose. This directory remains the one for speed measurements.

## Usage

```bash
scripts/native/up.sh      # idempotent: initializes on first run, just starts thereafter
scripts/native/down.sh    # stops both, leaves data in place (like `docker compose down`)
scripts/native/down.sh --clean   # also wipes postgres-data/ and nats-data/ (like `down -v`)
```

`up.sh` prints the `DATABASE_READER_URL`/`NATS_URL`/etc. to export once it's ready.

NATS runs in operator mode, as on a hub: `nats-server-jwt.conf` (TLS on the client port, the leaf listener on 7422, MQTT on 1883). Its credentials are minted by `jwt-bootstrap.sh` from `nsc-store/` into `creds/`. `up.sh` runs the bootstrap only when `creds/bridge.creds` is missing or was signed for another account (minting again on every start would add a signing key to the account each time), then points the env file's invite signing key at this store (`scripts/dev/enroll_key.py`). The bridge creates its streams and buckets at boot.

`ZB_NATS_PLAIN=1 scripts/native/up.sh` starts the older plain server instead (`nats-server.conf`, one nkey user, its streams created by `up.sh`), the one the earlier speed measurements ran on.

Each stack keeps its credentials beside its own `nsc` store: `scripts/native/creds/` here, `scripts/dev/state/creds/` for Compose, `scripts/linux/state/creds/` for the Linux stack. The scenarios read the folder of the stack they run on (`ZB_NATS_CONTAINER` or `ZB_JWT_STATE` set, else this one), so running one stack never replaces another's credentials.

⚠️ **`down.sh --clean` is destructive** — it deletes `postgres-data/` and `nats-data/` at the repo root, same as `docker compose down -v` deletes those volumes. Use it for a genuinely clean benchmark baseline (no leftover WAL retained by a stale replication slot, no accumulated JetStream data from a prior run) — never against a data directory holding anything you have not deliberately decided is disposable.

## What's committed vs. what isn't

`up.sh`, `down.sh` and `nats-server.conf` are committed. `nats-server.conf` is the *rendered* config (real values, not `${VAR}` placeholders) — safe to commit here because `.env.admin`/`.env.bridge`, which those values come from, are themselves already tracked in this repo with throwaway `_changeme` dev credentials; a rendered native config carries no more exposure than what is already there.

`postgres-data/`, `nats-data/`, and this directory's own `*.log`/`*.pid`/`seed.txt` are gitignored — runtime state, not configuration.

## Requirements

- `postgresql@18`, `nats-server`, `nats` and `nsc` (Homebrew: `brew install postgresql@18 nats-server nats-io/nats-tools/nats nats-io/nats-tools/nsc`)
- `jq`, `envsubst` (`brew install jq gettext`)
- Nothing listening on host ports 5432, 4222, 8222, 7422, 8080 or 1883 — if Docker's stack is also up, stop it first (`docker compose -f docker-compose.full.yml down`) since it publishes NATS on the same 4222.

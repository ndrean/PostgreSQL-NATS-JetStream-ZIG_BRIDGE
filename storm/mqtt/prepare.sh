#!/bin/sh
# On the Mac: a throwaway operator (bridge --init-nats), one sensor JWT shared by every simulated
# gateway (bridge --mint-sensor, name "storm", tenant "acme") and a self-signed TLS pair, into OUT.
# Everything in OUT is a secret of a test operator: delete OUT when the test is over.
set -eu
umask 077
BRIDGE=${BRIDGE:-$(cd "$(dirname "$0")/../.." && pwd)/zig-out/bin/bridge}
OUT=${1:?usage: prepare.sh OUT}
rm -rf "$OUT"
mkdir -p "$OUT/work"
cd "$OUT/work"
"$BRIDGE" --init-nats operator --force --port 4222 >/dev/null
"$BRIDGE" --mint-sensor --name storm --tenant acme --store zb-nats/operator.store \
  | sed -n '/BEGIN NATS USER JWT/{n;p;}' > ../sensor.jwt
test -s ../sensor.jwt
cp zb-nats/nats-server.conf ../nats-server.conf
cp zb-nats/creds/bridge.creds ../bridge.creds
cd .. && rm -rf work
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3 -subj /CN=storm \
  -keyout tls.key -out tls.crt 2>/dev/null
ls

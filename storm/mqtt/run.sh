#!/bin/sh
# From the Mac: simulated MQTT gateways against a bare nats-server, ramped by steps, then a crash of the
# server and the time until every gateway is back. Plain MQTT first, then TLS. Never on a server in use.
#
#   SERVER=ubuntu@1.2.3.4 GEN=ubuntu@5.6.7.8 storm/mqtt/run.sh
#
# SERVER_ADDR  the address the generator dials (default: SERVER's host; its private address if it has one)
# STEPS        gateways added at each step (default "5000 5000 10000 15000 15000": 50k)
# RATE         new connections per second during the ramp (default 1000)
# HOLD         seconds to hold after each step (default 60)
# MODES        "plain tls" (default), or one of them
# CPUS, MEM    confine nats-server, e.g. CPUS=0-3 MEM=15G for a 4-vCPU machine (default: the whole server)
# Results: storm/mqtt/results/<date>/{server,gen}-<mode>.csv and summary.txt
set -eu
H=$(cd "$(dirname "$0")" && pwd)
: "${SERVER:?}" "${GEN:?}"
ADDR=${SERVER_ADDR:-${SERVER#*@}}
STEPS=${STEPS:-5000 5000 10000 15000 15000}
RATE=${RATE:-1000}
HOLD=${HOLD:-60}
MODES=${MODES:-plain tls}
B=$H/bundle
R=$H/results/$(date +%Y%m%d-%H%M)
mkdir -p "$R"
say() { echo "$(date +%H:%M:%S) $*" | tee -a "$R/summary.txt"; }

[ -s "$B/sensor.jwt" ] || "$H/prepare.sh" "$B" >/dev/null
ssh "$SERVER" 'mkdir -p storm-mqtt && chmod 700 storm-mqtt'
ssh "$GEN" 'mkdir -p storm-mqtt && chmod 700 storm-mqtt'
scp -q "$H/server.sh" "$H/sample.py" "$B/nats-server.conf" "$B/bridge.creds" "$B/tls.crt" "$B/tls.key" "$SERVER:storm-mqtt/"
scp -q "$H/generator.sh" "$H/sample.py" "$B/sensor.jwt" "$GEN:storm-mqtt/"
ssh "$SERVER" 'sudo storm-mqtt/server.sh setup' | tee -a "$R/summary.txt"
ssh "$GEN" 'sudo storm-mqtt/generator.sh setup'

conns() { ssh "$SERVER" 'storm-mqtt/server.sh conns'; }
# wait until the server counts at least $1 connections, at most $2 s; print the seconds it took
reach() {
  t0=$(date +%s)
  while [ "$(conns)" -lt "$1" ]; do
    [ $(($(date +%s) - t0)) -ge "$2" ] && { echo "timeout"; return; }
    sleep 1
  done
  echo $(($(date +%s) - t0))
}

for mode in $MODES; do
  port=1883; [ "$mode" = tls ] && port=8883
  ssh "$SERVER" "sudo CPUS=${CPUS:-} MEM=${MEM:-} storm-mqtt/server.sh start $mode"
  ssh "$SERVER" "sudo systemd-run -q --unit storm-sample-server --collect python3 \$HOME/storm-mqtt/sample.py \$HOME/storm-mqtt/server-$mode.csv"
  ssh "$GEN" "sudo systemd-run -q --unit storm-sample-gen --collect python3 \$HOME/storm-mqtt/sample.py \$HOME/storm-mqtt/gen-$mode.csv"
  total=0; i=0
  for n in $STEPS; do
    i=$((i + 1))
    ssh "$GEN" "sudo storm-mqtt/generator.sh start $mode$i $ADDR $port $n $total $RATE $mode"
    total=$((total + n))
    took=$(reach "$total" $((n / RATE * 3 + 60)))
    say "$mode ramp: $total gateways connected (+$n in ${took} s), server: $(ssh "$SERVER" 'free -m | awk "/Mem/{print \$3}"') MB used"
    sleep "$HOLD"
  done
  say "$mode storm: SIGKILL nats-server with $(conns) connected"
  ssh "$SERVER" 'sudo storm-mqtt/server.sh kill'
  t0=$(date +%s)
  ssh "$SERVER" "sudo CPUS=${CPUS:-} MEM=${MEM:-} storm-mqtt/server.sh start $mode"
  took=$(reach "$total" 600)
  say "$mode storm: all $total back $took s after nats-server answered, $(($(date +%s) - t0)) s after the kill"
  sleep "$HOLD"
  ssh "$GEN" 'sudo storm-mqtt/generator.sh stop'
  ssh "$SERVER" 'sudo systemctl stop storm-sample-server'
  ssh "$GEN" 'sudo systemctl stop storm-sample-gen'
  scp -q "$SERVER:storm-mqtt/server-$mode.csv" "$R/"
  scp -q "$GEN:storm-mqtt/gen-$mode.csv" "$R/"
  ssh "$SERVER" 'sudo systemctl stop storm-nats'
done
say "done: $R"

#!/bin/sh
# From the Mac: the whole hub on SERVER (hub.sh), driver apps (real libzb clients, ../storm.py) and MQTT
# gateways (../mqtt/generator.sh) from GEN; then nats-server is killed under all of them, and timed back.
# Never on a server in use. SERVER and GEN may be the same machine (a rehearsal).
#
#   SERVER=debian@1.2.3.4 GEN=debian@5.6.7.8 storm/hub/run.sh
#
# SERVER_ADDR  the address the generator dials (default: SERVER's host)
# APPS         driver apps (default 1000): enrolled together, then started cold together
# GATEWAYS     MQTT gateways (default 20000, at most ~60000 from one address), RATE new ones a second (default 1000)
# SETTLE       seconds from the apps' start to their first marker (default 120): the cold seeds must be over
# MARKERS      seconds of markers (default 120), one write a second from app 0 through admission, PostgreSQL
#              and the bridge to every app; nats-server is SIGKILLed KILL_AFTER s into them (default 30)
# EB_DIST      the emqtt-bench build for a generator whose OS has none (e.g. ubuntu24.04 on Ubuntu 26.04)
# Results: storm/hub/results/<date>/{server,gen}.csv, apps.json, apps.log and summary.txt
set -eu
H=$(cd "$(dirname "$0")" && pwd)
M=$H/../mqtt
: "${SERVER:?}" "${GEN:?}"
ADDR=${SERVER_ADDR:-${SERVER#*@}}
APPS=${APPS:-1000} GATEWAYS=${GATEWAYS:-20000} RATE=${RATE:-1000}
SETTLE=${SETTLE:-120} MARKERS=${MARKERS:-120} KILL_AFTER=${KILL_AFTER:-30}
R=$H/results/$(date +%Y%m%d-%H%M)
mkdir -p "$R"
say() { echo "$(date +%H:%M:%S) $*" | tee -a "$R/summary.txt"; }
on() { h=$1; shift; ssh "$h" "cd storm-hub && $*"; }
conns() { on "$SERVER" 'sh hub.sh conns'; }
# wait until the server counts at least $1 connections, at most $2 s; print the seconds it took
reach() {
  t0=$(date +%s)
  while [ "$(conns)" -lt "$1" ]; do
    [ $(($(date +%s) - t0)) -ge "$2" ] && { echo "timeout"; return; }
    sleep 1
  done
  echo $(($(date +%s) - t0))
}
S=/sys/fs/cgroup/system.slice

# ── the kit on both sides ─────────────────────────────────────────────────────
for h in "$SERVER" "$GEN"; do ssh "$h" 'sudo systemctl stop storm-sample-server storm-sample-gen storm-apps storm-enroll "storm-gen-*" 2>/dev/null; mkdir -p storm-hub && chmod 700 storm-hub && sudo rm -f storm-hub/*.csv storm-hub/apps.json'; done
scp -q "$H/hub.sh" "$M/server.sh" "$M/sample.py" "$H/../setup.sql" "$SERVER:storm-hub/"
scp -q "$M/generator.sh" "$M/sample.py" "$H/../storm.py" "$GEN:storm-hub/"
on "$SERVER" 'sudo sh hub.sh setup' | tail -2 | tee -a "$R/summary.txt"
V=$(on "$SERVER" '/usr/bin/bridge --version' | awk '{print $2}')
on "$GEN" "sudo EB_DIST=${EB_DIST:-} sh generator.sh setup >/dev/null && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q python3-venv >/dev/null 2>&1 &&
  { [ -x venv/bin/python ] || python3 -m venv venv; } && venv/bin/pip install -q zebridge==$V"
on "$SERVER" "sudo sh hub.sh init $ADDR $APPS 2>/dev/null | tail -1 && sudo sh hub.sh start" | tee -a "$R/summary.txt"
# the throwaway operator's secrets go server → generator through this pipe, never into a file here
if [ "$SERVER" != "$GEN" ]; then
  on "$SERVER" 'sudo cat codes.txt' | on "$GEN" 'umask 077; cat > codes.txt'
  on "$SERVER" 'sudo cat sensor.jwt' | on "$GEN" 'umask 077; cat > sensor.jwt'
fi
on "$SERVER" "sudo systemd-run -q --unit storm-sample-server --collect python3 \$PWD/sample.py \$PWD/server.csv \
  bridge=$S/storm-bridge.service admission=$S/storm-admission.service \
  sweeper=$S/storm-sweeper.service 'pg=$S/**/postgresql@*.service'"
on "$GEN" "sudo systemd-run -q --unit storm-sample-gen --collect python3 \$PWD/sample.py \$PWD/gen.csv \
  enroll=$S/storm-enroll.service apps=$S/storm-apps.service 'gw=$S/storm-gen-*.service'"

# ── 1. every app enrolls at once ──────────────────────────────────────────────
say "enroll: $APPS apps through http://$ADDR:27434/enroll"
on "$GEN" "sudo rm -rf ids run /tmp/storm-enroll && sudo systemd-run -q --wait --unit storm-enroll --collect -p WorkingDirectory=\$PWD \
  \$PWD/venv/bin/python storm.py enroll codes.txt ids --bridge http://$ADDR:27434 --parallel 32 && sudo journalctl -u storm-enroll -o cat | tail -1" \
  | tee -a "$R/summary.txt"

# ── 2. the gateways ───────────────────────────────────────────────────────────
if [ "$GATEWAYS" -gt 0 ]; then
  on "$GEN" "sudo TENANT=storm sh generator.sh start gw $ADDR 1883 $GATEWAYS 0 $RATE plain"
  took=$(reach "$GATEWAYS" $((GATEWAYS / RATE * 3 + 60)))
  say "gateways: $GATEWAYS connected in $took s; server $(ssh "$SERVER" 'free -m | awk "/Mem/{print \$3}"') MB used"
fi

# ── 3. the apps start cold, then write markers; nats-server dies under all of it ──
base=$(conns)
t_launch=$(date +%s)
on "$GEN" "sudo systemd-run -q --unit storm-apps --collect -p LimitNOFILE=1048576 -p WorkingDirectory=\$PWD \
  \$PWD/venv/bin/python storm.py run ids $APPS --bridge http://$ADDR:27434 --settle $SETTLE --markers $MARKERS --json apps.json"
took=$(reach $((base + APPS)) $((SETTLE + 60)))
say "apps: $APPS connected ${took} s after their start; server $(ssh "$SERVER" 'free -m | awk "/Mem/{print \$3}"') MB used"
# storm.py starts its clients 3 + APPS/100 s after launch, the markers SETTLE s later
kill_at=$((t_launch + 3 + APPS / 100 + SETTLE + KILL_AFTER))
sleep $((kill_at - $(date +%s) > 0 ? kill_at - $(date +%s) : 0))
total=$(conns)
say "storm: SIGKILL nats-server with $total connected"
on "$SERVER" 'sudo sh hub.sh kill && sudo sh hub.sh start nats'
took=$(reach "$total" 600)
say "storm: all $total back $took s after nats-server answered"

# ── results ───────────────────────────────────────────────────────────────────
while on "$GEN" 'systemctl is-active -q storm-apps'; do sleep 5; done
on "$GEN" 'sudo journalctl -u storm-apps -o cat' | grep -v '^info(' | tee -a "$R/summary.txt" > /dev/null
on "$GEN" 'sudo journalctl -u storm-apps -o cat' > "$R/apps.log"
on "$GEN" 'sudo systemctl stop storm-sample-gen; sudo sh generator.sh stop'
on "$SERVER" 'sudo systemctl stop storm-sample-server'
on "$SERVER" 'cat server.csv' > "$R/server.csv"
on "$GEN" 'cat gen.csv' > "$R/gen.csv"
on "$GEN" 'sudo cat apps.json' > "$R/apps.json"
on "$SERVER" 'sudo sh hub.sh stop'
say "done: $R"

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
# KILLS        2: a second SIGKILL KILL2_GAP s (default 10) after everything is back from the first, while the first
#              storm's old consumers still linger: up to three per app on CDC_PUBLIC, against default_max_consumers
# GEN2, APPS2  a second generator and its apps (default: none): it enrolls and starts its apps with GEN's, and its
#              app 0 writes markers too (each generator times its own)
# EB_DIST      the emqtt-bench build for a generator whose OS has none (e.g. ubuntu24.04 on Ubuntu 26.04)
# Results: storm/hub/results/<date>/{server,gen,gen2}.csv, apps{,2}.json, apps{,2}.log and summary.txt
set -eu
H=$(cd "$(dirname "$0")" && pwd)
M=$H/../mqtt
: "${SERVER:?}" "${GEN:?}"
ADDR=${SERVER_ADDR:-${SERVER#*@}}
APPS=${APPS:-1000} GATEWAYS=${GATEWAYS:-20000} RATE=${RATE:-1000}
GEN2=${GEN2:-} APPS2=${APPS2:-0}
[ -n "$GEN2" ] || APPS2=0
ALL=$((APPS + APPS2))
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
# a generator's suffix in the results (k) and its share of the apps (lines first..last of codes.txt)
share() { if [ "$1" = "$GEN" ]; then k= first=1 last=$APPS; else k=2 first=$((APPS + 1)) last=$ALL; fi; }

# ── the kit on both sides ─────────────────────────────────────────────────────
for h in "$SERVER" "$GEN" $GEN2; do ssh "$h" 'sudo systemctl stop storm-sample-server storm-sample-gen storm-apps storm-enroll "storm-gen-*" 2>/dev/null; mkdir -p storm-hub && chmod 700 storm-hub && sudo rm -f storm-hub/*.csv storm-hub/apps.json'; done
scp -q "$H/hub.sh" "$M/server.sh" "$M/sample.py" "$H/../setup.sql" "$SERVER:storm-hub/"
for h in "$GEN" $GEN2; do scp -q "$M/generator.sh" "$M/sample.py" "$H/../storm.py" "$h:storm-hub/"; done
on "$SERVER" 'sudo sh hub.sh setup' | tail -2 | tee -a "$R/summary.txt"
V=$(on "$SERVER" '/usr/bin/bridge --version' | awk '{print $2}')
for h in "$GEN" $GEN2; do
  on "$h" "sudo EB_DIST=${EB_DIST:-} sh generator.sh setup >/dev/null && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q python3-venv >/dev/null 2>&1 &&
    { [ -x venv/bin/python ] || python3 -m venv venv; } && venv/bin/pip install -q zebridge==$V" &
done
wait
on "$SERVER" "sudo sh hub.sh init $ADDR $ALL 2>/dev/null | tail -1 && sudo sh hub.sh start" | tee -a "$R/summary.txt"
# the throwaway operator's secrets go server → generator through this pipe, never into a file here
for h in "$GEN" $GEN2; do
  share "$h"
  [ "$h" = "$SERVER" ] && [ -z "$GEN2" ] && continue   # a rehearsal on one machine: the files are already there
  on "$SERVER" "sudo sed -n '$first,${last}p' codes.txt" | on "$h" "sudo sh -c 'umask 077; cat > codes.txt'"
  on "$SERVER" 'sudo cat sensor.jwt' | on "$h" "sudo sh -c 'umask 077; cat > sensor.jwt'"
done
on "$SERVER" "sudo systemd-run -q --unit storm-sample-server --collect python3 \$PWD/sample.py \$PWD/server.csv \
  bridge=$S/storm-bridge.service admission=$S/storm-admission.service \
  sweeper=$S/storm-sweeper.service 'pg=$S/**/postgresql@*.service'"
for h in "$GEN" $GEN2; do
  on "$h" "sudo systemd-run -q --unit storm-sample-gen --collect python3 \$PWD/sample.py \$PWD/gen.csv \
    enroll=$S/storm-enroll.service apps=$S/storm-apps.service 'gw=$S/storm-gen-*.service'"
done

# ── 1. every app enrolls at once ──────────────────────────────────────────────
say "enroll: $ALL apps through http://$ADDR:27434/enroll"
for h in "$GEN" $GEN2; do
  on "$h" "sudo rm -rf ids run wlogs /tmp/storm-enroll && sudo mkdir wlogs && sudo systemd-run -q --wait --unit storm-enroll --collect -p WorkingDirectory=\$PWD \
    \$PWD/venv/bin/python storm.py enroll codes.txt ids --bridge http://$ADDR:27434 --parallel 32 && sudo journalctl -u storm-enroll -o cat | grep enrolled, | tail -1" \
    | sed "s/^/$h: /" | tee -a "$R/summary.txt" &
done
wait
say "enroll: done"

# ── 2. the gateways ───────────────────────────────────────────────────────────
if [ "$GATEWAYS" -gt 0 ]; then
  on "$GEN" "sudo TENANT=storm sh generator.sh start gw $ADDR 1883 $GATEWAYS 0 $RATE plain"
  took=$(reach "$GATEWAYS" $((GATEWAYS / RATE * 3 + 60)))
  say "gateways: $GATEWAYS connected in $took s; server $(ssh "$SERVER" 'free -m | awk "/Mem/{print \$3}"') MB used"
fi

# ── 3. the apps start cold, then write markers; nats-server dies under all of it ──
base=$(conns)
# one start for every generator: time for each to load its worker processes (about 1 s per 100 apps)
start_at=$(($(date +%s) + 15 + (APPS > APPS2 ? APPS : APPS2) / 100))
for h in "$GEN" $GEN2; do
  share "$h"
  on "$h" "sudo systemd-run -q --unit storm-apps --collect -p LimitNOFILE=1048576 -p WorkingDirectory=\$PWD \
    \$PWD/venv/bin/python storm.py run ids $((last - first + 1)) --bridge http://$ADDR:27434 --start-at $start_at \
    --settle $SETTLE --markers $MARKERS --json apps.json --worker-logs \$PWD/wlogs"
done
took=$(reach $((base + ALL)) $((start_at - $(date +%s) + SETTLE + 60)))
say "apps: $ALL connected ${took} s after their launch; server $(ssh "$SERVER" 'free -m | awk "/Mem/{print \$3}"') MB used"
kill_at=$((start_at + SETTLE + KILL_AFTER))
sleep $((kill_at - $(date +%s) > 0 ? kill_at - $(date +%s) : 0))
total=$(conns)
say "storm: SIGKILL nats-server with $total connected, $(on "$SERVER" 'sudo sh hub.sh consumers') consumers on CDC_PUBLIC"
on "$SERVER" 'sudo sh hub.sh kill && sudo sh hub.sh start nats'
took=$(reach "$total" 600)
say "storm: all $total back $took s after nats-server answered, $(on "$SERVER" 'sudo sh hub.sh consumers') consumers on CDC_PUBLIC"
if [ "${KILLS:-1}" -ge 2 ]; then
  sleep "${KILL2_GAP:-10}"
  say "storm 2: SIGKILL nats-server with $(conns) connected, $(on "$SERVER" 'sudo sh hub.sh consumers') consumers on CDC_PUBLIC"
  on "$SERVER" 'sudo sh hub.sh kill && sudo sh hub.sh start nats'
  took=$(reach "$total" 600)
  say "storm 2: all $total back $took s after nats-server answered, $(on "$SERVER" 'sudo sh hub.sh consumers') consumers on CDC_PUBLIC"
  sleep 20
  say "storm 2: $(on "$SERVER" 'sudo sh hub.sh consumers') consumers on CDC_PUBLIC 20 s later"
fi

# ── results ───────────────────────────────────────────────────────────────────
for h in "$GEN" $GEN2; do
  share "$h"
  while on "$h" 'systemctl is-active -q storm-apps'; do sleep 5; done
  on "$h" "sudo journalctl -u storm-apps -o cat --since @$((start_at - 120))" > "$R/apps$k.log"
  { echo "$h:"; grep -v '^info(' "$R/apps$k.log"
    echo "  worker logs: $(on "$h" "sudo cat wlogs/*.log | grep -c MaximumConsumers" || true) lines name MaximumConsumersLimit"; } >> "$R/summary.txt"
  on "$h" 'sudo systemctl stop storm-sample-gen; sudo sh generator.sh stop'
  on "$h" 'cat gen.csv' > "$R/gen$k.csv"
  on "$h" 'sudo cat apps.json' > "$R/apps$k.json"
done
on "$SERVER" 'sudo systemctl stop storm-sample-server'
on "$SERVER" 'cat server.csv' > "$R/server.csv"
on "$SERVER" 'sudo sh hub.sh stop'
say "done: $R"

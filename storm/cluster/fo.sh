#!/bin/sh
# From the Mac: a failover rehearsal on a three-member hub cluster (cluster.sh). a holds the slot; b
# runs a standby bridge; c holds PostgreSQL, the third NATS member and the apps (real libzb clients,
# ../storm.py). During the markers, a is powered off; the apps' longest gap is the failover time.
# Never on a hub in use.
#
#   A=debian@1.2.3.4 B=debian@5.6.7.8 C=ubuntu@9.9.9.9 storm/cluster/fo.sh prepare
#   A=… B=… C=… storm/cluster/fo.sh run
# A is the member that holds the slot (and is powered off), B the standby: after a first run, swap them.
#
# prepare   copies the kit, builds bridge-fo on a and b from this tree, a new database on c, a new
#           operator, the three NATS members, then the hub on a (the slot) and the standby on b
# run       APPS apps (default 50) enroll and start on c; MARKERS seconds of markers (default 900),
#           a powered off KILL_AFTER s into them (default 60). Results: storm/cluster/results/<date>/
set -eu
H=$(cd "$(dirname "$0")" && pwd)
: "${A:?}" "${B:?}" "${C:?}"
AI=${A#*@} BI=${B#*@} CI=${C#*@}
on() { h=$1; shift; ssh "$h" "cd zb-cluster && $*"; }
APPS=${APPS:-50} MARKERS=${MARKERS:-900} KILL_AFTER=${KILL_AFTER:-60} SETTLE=${SETTLE:-60}

case "${1:-}" in
prepare)
  for h in "$A" "$B" "$C"; do ssh "$h" 'mkdir -p zb-cluster && chmod 700 zb-cluster'; scp -q "$H/cluster.sh" "$H/../mqtt/server.sh" "$H/../setup.sql" "$H/../storm.py" "$h:zb-cluster/"; done
  # this tree's source, for bridge-fo (NATS_REPLICAS is not in a release yet)
  for h in "$A" "$B"; do
    (cd "$H/../.." && COPYFILE_DISABLE=1 tar --exclude .git --exclude '.zig-cache' --exclude 'zig-out' --exclude examples \
       --exclude "libzb/zig-pkg" --exclude 'zb-*' --exclude storm --exclude node_modules --exclude '.env*' -czf - .) | on "$h" 'rm -rf src && mkdir src && tar -xzf - -C src 2>/dev/null'
    on "$h" 'sudo sh cluster.sh setup >/dev/null && sudo sh cluster.sh build' | sed "s/^/$h: /" &
  done
  on "$C" "sudo sh cluster.sh db $AI $BI && { [ -x venv/bin/python ] || python3 -m venv venv; } && venv/bin/pip install -q zebridge==0.3.7" &
  wait
  on "$A" "sudo sh cluster.sh init $CI $AI $BI"
  # the throwaway identity a → b, c through this pipe, never into a file here
  for h in "$B" "$C"; do ssh "$A" 'sudo tar -C /etc -cf - zb-cluster' | ssh "$h" 'sudo rm -rf /etc/zb-cluster && sudo tar -C /etc -xf -'; done
  on "$A" 'sudo sh cluster.sh render-sql' | on "$C" "sudo sh cluster.sh sql $APPS"
  for m in a:"$A" b:"$B" c:"$C"; do on "${m#*:}" "sudo sh cluster.sh conf ${m%%:*} $AI $BI $CI && sudo sh cluster.sh start nats"; done
  sleep 5
  on "$A" 'sudo sh cluster.sh start'
  sleep 15
  on "$B" 'sudo sh cluster.sh start'
  sleep 5
  on "$C" 'sudo sh cluster.sh status'
  ;;
run)
  R=$H/results/$(date +%Y%m%d-%H%M)
  mkdir -p "$R"
  say() { echo "$(date +%H:%M:%S) $*" | tee -a "$R/summary.txt"; }
  say "enroll: $APPS apps through http://$AI:27434/enroll"
  on "$C" "sudo sh cluster.sh invites $APPS && sudo chown \$(id -un) codes.txt && rm -rf ids run wlogs && mkdir wlogs && venv/bin/python storm.py enroll codes.txt ids --bridge http://$AI:27434 --parallel 8 2>&1 | grep enrolled, | tail -1" | tee -a "$R/summary.txt"
  start_at=$(($(date +%s) + 10))
  on "$C" "sudo systemd-run -q --unit fo-apps --collect -p WorkingDirectory=\$PWD -p User=\$(id -un) \
    \$PWD/venv/bin/python storm.py run ids $APPS --bridge http://$AI:27434 --start-at $start_at \
    --settle $SETTLE --markers $MARKERS --json apps.json --worker-logs \$PWD/wlogs"
  kill_at=$((start_at + SETTLE + KILL_AFTER))
  sleep $((kill_at - $(date +%s) > 0 ? kill_at - $(date +%s) : 0))
  on "$C" 'sudo sh cluster.sh status' >> "$R/summary.txt"
  say "power off a ($AI)"
  on "$A" 'sudo sh cluster.sh poweroff' || true
  t0=$(date +%s)
  # the slot passes to b once PostgreSQL drops a's walsender (wal_sender_timeout)
  while ! on "$C" 'sudo sh cluster.sh status' | grep -q "from $BI"; do
    [ $(($(date +%s) - t0)) -ge 1200 ] && { say "the slot did not reach b in 1200 s"; break; }
    sleep 2
  done
  say "slot held by b $(($(date +%s) - t0)) s after the power-off"
  on "$C" 'sudo sh cluster.sh status' >> "$R/summary.txt"
  while on "$C" 'systemctl is-active -q fo-apps'; do sleep 5; done
  on "$C" "sudo journalctl -u fo-apps -o cat --since @$((start_at - 30))" > "$R/apps.log"
  grep -v '^info(' "$R/apps.log" >> "$R/summary.txt" || true
  on "$C" 'cat apps.json' > "$R/apps.json"
  on "$C" 'tar -czf - wlogs' > "$R/wlogs.tgz"
  say "done: $R"
  ;;
*) echo "usage: A=… B=… C=… fo.sh prepare | run" >&2; exit 2 ;;
esac

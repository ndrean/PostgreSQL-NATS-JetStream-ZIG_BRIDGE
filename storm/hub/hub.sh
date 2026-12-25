#!/bin/sh
# The whole hub on one machine, for a storm: PostgreSQL, nats-server (clients on 4222, MQTT on 1883),
# the bridge, mutation admission and the sweeper. On the server under test, as root, from the folder
# run.sh copied (beside it: server.sh, setup.sql, sample.py). Never on a hub in use.
#
#   setup          kernel limits, nats-server and the nats CLI (server.sh setup), PostgreSQL, the zebridge .deb
#   init ADDR N    a new operator, database and storm table (setup.sql); N invites into codes.txt and one
#                  sensor JWT (tenant storm) into sensor.jwt. ADDR: the address clients are told to dial
#   start [nats]   nats-server, then (without `nats`) admission, the bridge and the sweeper
#   kill           SIGKILL nats-server, as a crash
#   conns          the server's connection count
#   consumers      the consumers on CDC_PUBLIC (one per app, and a reconnect leaves the old one for 2 minutes)
#   stop           every unit started here
#
# shortcut: a throwaway stack — operator.store stays on this machine and the services run as root;
# a real hub follows DEPLOYMENT.md (users, operator.store offline, TLS).
set -eu
D=$(cd "$(dirname "$0")" && pwd)
E=/etc/storm-hub
B=/usr/bin/bridge   # not iproute2's /sbin/bridge
DB=storm PUB=zb_pub SLOT=zb_storm
UNITS="storm-sweeper storm-bridge storm-admission storm-nats"
# as the postgres user, which cannot read this folder: files go in on stdin
pg() { PGOPTIONS="-c client_min_messages=warning" runuser -u postgres -- psql -X -q -v ON_ERROR_STOP=1 "$@"; }
unit() {
  name=$1; shift
  systemctl stop "$name" 2>/dev/null || true
  systemctl reset-failed "$name" 2>/dev/null || true
  systemd-run -q --unit "$name" --collect -p LimitNOFILE=4000000 \
    -p EnvironmentFile=$E/.env.nats -p EnvironmentFile=$E/.env.bridge "$@"
}

case "$1" in
setup)
  sh "$D/server.sh" setup
  export DEBIAN_FRONTEND=noninteractive
  # the latest release, also over an older one
  curl -fsSL https://packages.zebridge.eu/zebridge.gpg > /usr/share/keyrings/zebridge.gpg
  echo "deb [signed-by=/usr/share/keyrings/zebridge.gpg] https://packages.zebridge.eu stable main" \
    > /etc/apt/sources.list.d/zebridge.list
  apt-get update -q >/dev/null
  apt-get install -y -q postgresql openssl zebridge >/dev/null
  pg -c "ALTER SYSTEM SET wal_level = logical" -c "ALTER SYSTEM SET max_connections = 200" \
     -c "ALTER SYSTEM SET max_slot_wal_keep_size = '10GB'" -c "ALTER SYSTEM SET wal_sender_timeout = '300s'"
  systemctl restart postgresql
  $B --version
  runuser -u postgres -- psql -XAtc "SHOW server_version"
  ;;
init)
  ADDR=${2:?ADDR} N=${3:?N}
  sh "$0" stop
  umask 077
  pg -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '$SLOT'" \
     -c "DROP DATABASE IF EXISTS $DB" -c "DROP ROLE IF EXISTS zb_reader, zb_writer" -c "CREATE DATABASE $DB" >/dev/null
  rm -rf $E && mkdir -p $E
  $B --init-nats operator --dir $E --port 4222 >/dev/null 2>&1
  case $ADDR in *:*) host="[$ADDR]" ;; *) host=$ADDR ;; esac
  cat > $E/.env.bridge <<EOF
DATABASE_READER_URL=postgres://zb_reader:$(openssl rand -hex 16)@127.0.0.1:5432/$DB
DATABASE_WRITER_URL=postgres://zb_writer:$(openssl rand -hex 16)@127.0.0.1:5432/$DB
BRIDGE_CDC_PUBLICATION=$PUB
BRIDGE_CDC_SLOT=$SLOT
GENERATIONS_ENABLED=1
BRIDGE_BIND=0.0.0.0
ENROLL_NATS_URL=nats://$host:4222
MUTATION_ADMISSION=1
NATS_ACCOUNT_CONF=$E/nats-server.conf
EOF
  set -a; . $E/.env.bridge; set +a
  $B --init-sql | pg -d $DB >/dev/null
  pg -d $DB -c "SELECT step, status FROM public.zebridge_create_publication('$PUB')" >/dev/null
  pg -d $DB -v pub=$PUB < "$D/setup.sql" >/dev/null
  pg -d $DB -At -c "SELECT zebridge_invite('storm-' || lpad(i::text, 5, '0'), 'storm', interval '1 day')
                    FROM generate_series(1, $N) AS i" > "$D/codes.txt"
  $B --mint-sensor --name storm --tenant storm --store $E/operator.store | sed -n '/BEGIN NATS USER JWT/{n;p;}' > "$D/sensor.jwt"
  test -s "$D/sensor.jwt"
  echo "init: $(wc -l < "$D/codes.txt") invites, clients dial $host"
  ;;
start)
  { sed -e 's#^http_port: .*#http: "127.0.0.1:8222"#' $E/nats-server.conf
    echo 'server_name: storm'
    echo 'max_connections: 200000'
    printf 'mqtt {\n  host: "::"\n  port: 1883\n}\n'
  } > $E/run.conf
  unit storm-nats /usr/local/bin/nats-server -c $E/run.conf
  for _ in $(seq 1 100); do curl -fs http://127.0.0.1:8222/healthz >/dev/null && break; sleep 0.2; done
  [ "${2:-}" = nats ] && exit 0
  unit storm-admission -p Restart=on-failure $B --mutation-ingress
  unit storm-bridge -p Restart=on-failure $B
  unit storm-sweeper -p Restart=on-failure /usr/bin/bridge_sweeper
  for _ in $(seq 1 150); do curl -fs http://127.0.0.1:27434/status >/dev/null && break; sleep 0.2; done
  sleep 3   # a bridge that cannot reach PostgreSQL still answers /status before it exits
  ( set -a; . $E/.env.nats; . $E/.env.bridge; set +a; $B --diagnose 2>&1 ) | grep -E "DIAGNOSE|🔴" | tail -8
  ;;
kill)
  systemctl kill -s KILL storm-nats
  while systemctl is-active -q storm-nats; do sleep 0.1; done
  ;;
conns)
  curl -fs http://127.0.0.1:8222/varz | python3 -c 'import json,sys; print(json.load(sys.stdin)["connections"])' 2>/dev/null || echo 0
  ;;
consumers)
  nats --creds $E/creds/bridge.creds -s nats://127.0.0.1:4222 stream info CDC_PUBLIC -j 2>/dev/null |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["consumer_count"])' 2>/dev/null || echo "?"
  ;;
stop)
  for u in $UNITS; do systemctl stop "$u" 2>/dev/null || true; done
  ;;
*) echo "usage: hub.sh setup | init ADDR N | start [nats] | kill | conns | consumers | stop" >&2; exit 2 ;;
esac

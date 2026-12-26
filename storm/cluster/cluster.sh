#!/bin/sh
# One member of a three-member hub cluster, for a failover rehearsal. As root, from the folder fo.sh
# copied (beside it: server.sh, setup.sql). Members a and b run nats-server, mutation admission, the
# bridge (built from this tree: bridge-fo, NATS_REPLICAS) and the sweeper; c runs nats-server and
# PostgreSQL. Never on a hub in use.
#
#   setup            kernel limits, nats-server, the nats CLI, the zebridge .deb (sweeper), build tools
#   build            compile the shipped source (./src) into /usr/local/bin/bridge-fo
#   db A_IP B_IP     (c) PostgreSQL listens for a and b only, over TLS
#   init C A B       (a) a new operator, route password and .env.bridge whose database is on C
#   render-sql       (a) the init SQL for .env.bridge's roles, on stdout (it holds their passwords)
#   sql N            (c) a new database from the init SQL on stdin, storm_items, N invites into codes.txt
#   invites N        (c) N new invites into codes.txt
#   conf SELF IP...  this member's nats-server conf (SELF: a, b or c; IPs: a b c in that order)
#   start [nats]     nats-server, then (without `nats`) admission, the bridge and the sweeper
#   status           (c) who holds the slot; the stream leaders and their replicas
#   poweroff         power the machine off at once: no clean close of any connection
#   stop             every unit started here
#
# shortcut: a throwaway stack — operator.store sits on a, services run as root, NATS has no TLS;
# a real cluster follows DEPLOYMENT.md (TLS on client and route ports, operator.store offline).
set -eu
D=$(cd "$(dirname "$0")" && pwd)
E=/etc/zb-cluster
B=/usr/local/bin/bridge-fo
DB=storm PUB=zb_pub SLOT=zb_fo
UNITS="fo-sweeper fo-bridge fo-admission fo-nats"
pg() { PGOPTIONS="-c client_min_messages=warning" runuser -u postgres -- psql -X -q -v ON_ERROR_STOP=1 "$@"; }
unit() {
  name=$1; shift
  systemctl stop "$name" 2>/dev/null || true
  systemctl reset-failed "$name" 2>/dev/null || true
  systemd-run -q --unit "$name" --collect -p LimitNOFILE=1000000 \
    -p EnvironmentFile=$E/.env.nats -p EnvironmentFile=$E/.env.bridge -p EnvironmentFile=$E/.env.member "$@"
}

case "$1" in
setup)
  sh "$D/server.sh" setup
  export DEBIAN_FRONTEND=noninteractive
  curl -fsSL https://packages.zebridge.eu/zebridge.gpg > /usr/share/keyrings/zebridge.gpg
  echo "deb [signed-by=/usr/share/keyrings/zebridge.gpg] https://packages.zebridge.eu stable main" \
    > /etc/apt/sources.list.d/zebridge.list
  apt-get update -q >/dev/null
  apt-get install -y -q zebridge libpq-dev libzstd-dev xz-utils postgresql-client >/dev/null
  if [ ! -x /opt/zig/zig ]; then
    mkdir -p /opt/zig
    curl -fsSL https://ziglang.org/download/0.17.1/zig-x86_64-linux-0.17.1.tar.xz | tar -xJ -C /opt/zig --strip-components 1
  fi
  /opt/zig/zig version
  ;;
build)
  cd "$D/src" && /opt/zig/zig build -Doptimize=ReleaseFast >/dev/null
  install -m 755 zig-out/bin/bridge $B
  $B --version
  ;;
db)
  A=${2:?A_IP} BIP=${3:?B_IP}
  hba=$(pg -At -c "SHOW hba_file")
  sed -i '/# zb-cluster/d' "$hba"
  for ip in $A $BIP; do echo "hostssl $DB zb_reader,zb_writer $ip/32 scram-sha-256 # zb-cluster" >> "$hba"; done
  pg -c "ALTER SYSTEM SET listen_addresses = '*'" -c "ALTER SYSTEM SET wal_level = logical"
  systemctl restart postgresql
  pg -At -c "SHOW listen_addresses" -c "SHOW wal_sender_timeout" -c "SHOW ssl"
  ;;
init)
  C=${2:?C} A=${3:?A} BIP=${4:?B}
  sh "$0" stop
  umask 077
  rm -rf $E && mkdir -p $E
  $B --init-nats operator --dir $E --port 4222 >/dev/null 2>&1
  openssl rand -hex 24 > $E/.route
  cat > $E/.env.bridge <<EOF
DATABASE_READER_URL=postgres://zb_reader:$(openssl rand -hex 16)@$C:5432/$DB?sslmode=require
DATABASE_WRITER_URL=postgres://zb_writer:$(openssl rand -hex 16)@$C:5432/$DB?sslmode=require
BRIDGE_CDC_PUBLICATION=$PUB
BRIDGE_CDC_SLOT=$SLOT
GENERATIONS_ENABLED=1
BRIDGE_BIND=0.0.0.0
ENROLL_NATS_URL=nats://$A:4222,nats://$BIP:4222,nats://$C:4222
MUTATION_ADMISSION=1
NATS_REPLICAS=3
NATS_ACCOUNT_CONF=$E/nats-server.conf
EOF
  echo "init: database on $C, clients get a, b, c"
  ;;
render-sql)
  set -a; . $E/.env.bridge; set +a
  $B --init-sql
  ;;
sql)
  N=${2:?N}
  pg -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '$SLOT'" \
     -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c "DROP ROLE IF EXISTS zb_reader, zb_writer" -c "CREATE DATABASE $DB" >/dev/null
  pg -d $DB >/dev/null   # the init SQL, on stdin
  pg -d $DB -c "SELECT step, status FROM public.zebridge_create_publication('$PUB')" >/dev/null
  pg -d $DB -v pub=$PUB < "$D/setup.sql" >/dev/null
  sh "$0" invites "$N"
  ;;
invites)
  # fresh codes each time: a code is spent once redeemed, even by an app that then failed
  pg -d $DB -At -c "SELECT zebridge_invite('fo-$(date +%s)-' || lpad(i::text, 5, '0'), 'storm', interval '1 day')
                    FROM generate_series(1, ${2:?N}) AS i" > "$D/codes.txt"
  echo "invites: $(wc -l < "$D/codes.txt")"
  ;;
conf)
  SELF=${2:?SELF} A=${3:?A} BIP=${4:?B} C=${5:?C}
  pw=$(cat $E/.route)
  routes=""
  for ip in $A $BIP $C; do routes="$routes \"nats-route://route:$pw@$ip:6222\","; done
  umask 077
  { sed -e 's#^http_port: .*#http: "127.0.0.1:8222"#' $E/nats-server.conf
    echo "server_name: $SELF"
    echo 'max_connections: 100000'
    printf 'cluster {\n  name: zbc\n  listen: "0.0.0.0:6222"\n  no_advertise: true\n'
    printf '  authorization { user: route, password: "%s" }\n  routes: [%s ]\n}\n' "$pw" "$routes"
  } > $E/run.conf
  # this member's NATS first, then the two others: the bridge, admission and the sweeper fail over
  case $SELF in a) o="$BIP $C" ;; b) o="$A $C" ;; *) o="$A $BIP" ;; esac
  set -- $o
  echo "NATS_URL=nats://127.0.0.1:4222,nats://$1:4222,nats://$2:4222" > $E/.env.member
  echo "conf: $SELF"
  ;;
start)
  unit fo-nats "$(command -v nats-server)" -c $E/run.conf
  for _ in $(seq 1 100); do curl -fs http://127.0.0.1:8222/healthz >/dev/null && break; sleep 0.2; done
  [ "${2:-}" = nats ] && exit 0
  unit fo-admission -p Restart=always -p RestartSec=2 $B --mutation-ingress
  # always: the standby's bridge exits while the other holds the slot, and tries again 2 s later
  unit fo-bridge -p Restart=always -p RestartSec=2 $B
  unit fo-sweeper -p Restart=always -p RestartSec=2 /usr/bin/bridge_sweeper
  ;;
status)
  pg -At -d $DB -c "SELECT 'slot ' || slot_name || ' active=' || active || coalesce(' from ' || host(r.client_addr), '')
                    FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON r.pid = s.active_pid WHERE slot_name = '$SLOT'"
  nats --creds $E/creds/bridge.creds -s nats://127.0.0.1:4222 stream report 2>/dev/null | grep -vE '^\s*$' || true
  ;;
poweroff)
  sync
  nohup sh -c 'sleep 1; echo o > /proc/sysrq-trigger' >/dev/null 2>&1 &
  echo "poweroff in 1 s"
  ;;
stop)
  for u in $UNITS; do systemctl stop "$u" 2>/dev/null || true; done
  ;;
*) echo "usage: cluster.sh setup | build | db A B | init C A B | render-sql | sql N | conf SELF A B C | start [nats] | status | poweroff | stop" >&2; exit 2 ;;
esac

#!/bin/sh
# The sweeper's lock after its machine dies. Two sweepers, one database: the first holds the lock, the
# second idles. The first is then frozen and its TCP connection made to drop every packet (nftables on
# the loopback), as a powered-off machine does: no reset, no close. The lock lives in the first one's
# PostgreSQL session, so the second can sweep only once PostgreSQL gives that session up.
#
#   H1  with the init SQL's keepalives on the writer role (30 s + 3 x 10 s): the second sweeper holds
#       the lock within 120 s
#   H2  control, the same role without them: still the first's after 150 s (the OS default is 2 h)
#
# As root, on a Linux machine with PostgreSQL and the zebridge .deb (the scratch VPS), from the folder
# holding this script and ../setup.sql:   sudo sh sweeper_handover.sh
# It makes and drops its own database (zb_swh), roles and nftables table. Never on a hub in use.
set -eu
D=$(cd "$(dirname "$0")" && pwd)
DB=zb_swh R=zb_swh_r W=zb_swh_w T=zbswh
LOCK="locktype = 'advisory' AND classid = 23106 AND objid = 1 AND objsubid = 2"
pg() { PGOPTIONS="-c client_min_messages=warning" runuser -u postgres -- psql -X -q -At -v ON_ERROR_STOP=1 "$@"; }
holder() { pg -d $DB -c "SELECT pid FROM pg_locks WHERE $LOCK AND granted"; }
fails=0
check() { if [ "$2" = ok ]; then echo "  ✓ $1"; else echo "  ✗ $1"; fails=$((fails + 1)); fi; }

cleanup() {
  nft delete table inet $T 2>/dev/null || true
  for u in zb-swh-1 zb-swh-2; do systemctl kill -s CONT $u 2>/dev/null || true; systemctl stop $u 2>/dev/null || true; done
  pg -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c "DROP ROLE IF EXISTS $R, $W" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

umask 077
pw_r=$(openssl rand -hex 16) pw_w=$(openssl rand -hex 16)
export DATABASE_READER_URL="postgres://$R:$pw_r@127.0.0.1:5432/$DB" DATABASE_WRITER_URL="postgres://$W:$pw_w@127.0.0.1:5432/$DB"
pg -c "CREATE DATABASE $DB"
/usr/bin/bridge --init-sql | pg -d $DB >/dev/null
pg -d $DB -c "SELECT step FROM public.zebridge_create_publication('zb_swh_pub')" >/dev/null
pg -d $DB -v pub=zb_swh_pub < "$D/../setup.sql" >/dev/null   # storm_items: a tombstone table to sweep

sweeper() {   # $1: 1 or 2
  systemctl reset-failed zb-swh-$1 2>/dev/null || true
  systemd-run -q --unit zb-swh-$1 --collect -E DATABASE_WRITER_URL="$DATABASE_WRITER_URL" \
    -E GC_THRESHOLD_MS=3600000 -E GC_INTERVAL_MS=5000 /usr/bin/bridge_sweeper
}
wait_holder() {   # until someone holds the lock, at most $1 s
  for _ in $(seq 1 "$1"); do [ -n "$(holder)" ] && return; sleep 1; done
}

run() {   # $1: label, $2: seconds allowed; sets took: the seconds until the second sweeper holds the lock, or empty
  sweeper 1; wait_holder 30
  first=$(holder)
  sweeper 2; sleep 8
  [ "$(holder)" = "$first" ] && journalctl -u zb-swh-2 -o cat | grep -q "another sweeper holds" &&
    check "$1: the second sweeper idles while the first holds the lock" ok || check "$1: the second sweeper idles" no
  port=$(pg -c "SELECT client_port FROM pg_stat_activity WHERE pid = $first")
  # the first one's machine is gone: frozen, and every packet to its socket lost
  nft add table inet $T
  nft add chain inet $T in '{ type filter hook input priority -10; }'
  nft add rule inet $T in iifname lo tcp dport "$port" drop
  systemctl kill -s STOP zb-swh-1
  t0=$(date +%s) took=
  while [ $(($(date +%s) - t0)) -lt "$2" ]; do
    h=$(holder)
    if [ -n "$h" ] && [ "$h" != "$first" ]; then took=$(($(date +%s) - t0)); break; fi
    sleep 2
  done
  nft delete table inet $T
  systemctl kill -s CONT zb-swh-1; systemctl stop zb-swh-1 zb-swh-2
  pg -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$DB'" >/dev/null
  sleep 2
}

echo "H1 keepalives on the writer role: $(pg -d $DB -c "SELECT array_to_string(setconfig, ' ') FROM pg_db_role_setting s JOIN pg_roles r ON r.oid = s.setrole WHERE rolname = '$W'")"
run H1 120
case $took in '') check "H1: the second sweeper did not get the lock within 120 s" no ;;
  *) check "H1: the second sweeper holds the lock $took s after the first one's machine died" ok ;; esac

pg -c "ALTER ROLE $W RESET tcp_keepalives_idle" -c "ALTER ROLE $W RESET tcp_keepalives_interval" -c "ALTER ROLE $W RESET tcp_keepalives_count"
run H2 150
case $took in '') check "H2 control, no keepalives: the dead sweeper still holds the lock after 150 s" ok ;;
  *) check "H2 control: the lock moved after $took s without keepalives (the test proves nothing)" no ;; esac

[ $fails -eq 0 ] && echo PASS || { echo "FAIL ($fails)"; exit 1; }

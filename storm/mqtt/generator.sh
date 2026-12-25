#!/bin/sh
# On the load generator, as root, from the folder run.sh copied:
#   setup                                        kernel limits and emqtt-bench
#   start NAME HOST PORT COUNT FIRST RATE MODE [SRC]  COUNT gateways numbered from FIRST, connecting at RATE/s
#                                                (MODE plain|tls; SRC a local IPv6 to dial an IPv6 HOST from),
#                                                each publishing one reading every 30 s and reconnecting
#   stop                                         every gateway started here
# TENANT: the tenant of the sensor JWT (default acme), the second token of the topic
set -eu
D=$(cd "$(dirname "$0")" && pwd)
EB=0.6.4

case "$1" in
setup)
  # 1024-65535: about 64k connections from one address to one server port
  sysctl -qw net.ipv4.ip_local_port_range="1024 65535" fs.nr_open=4194304
  if [ ! -x "$D/bench/bin/emqtt_bench" ]; then
    mkdir -p "$D/bench"
    . /etc/os-release   # the builds are per distribution: ubuntu24.04, debian13, ...; EB_DIST picks one for another
    curl -fsSL "https://github.com/emqx/emqtt-bench/releases/download/$EB/emqtt-bench-$EB-${EB_DIST:-$ID$VERSION_ID}-amd64.tar.gz" | tar xz -C "$D/bench"
  fi
  ;;
start)
  name=$2 host=$3 port=$4 count=$5 first=$6 rate=$7
  ssl=""; [ "${8:-}" = tls ] && ssl="-S"
  # shortcut: the JWT is in argv (emqtt-bench has no other way); it belongs to a throwaway operator on a throwaway machine
  systemd-run -q --unit "storm-gen-$name" --collect -p LimitNOFILE=4000000 \
    "$D/bench/bin/emqtt_bench" pub -h "$host" -p "$port" -V 4 $ssl -c "$count" -n "$first" -R "$rate" \
    --prefix "gw" --shortids -u storm -P "$(cat "$D/sensor.jwt")" -t "sensors/${TENANT:-acme}/storm/%i/temp" \
    -m '{"value":4.2}' -I 30000 --num-retry-connect 1000 --reconnect 1000 ${9:+--ifaddr $9}
  ;;
stop)
  systemctl stop 'storm-gen-*' 2>/dev/null || true
  ;;
*) echo "usage: generator.sh setup | start NAME HOST PORT COUNT FIRST RATE [tls] | stop" >&2; exit 2 ;;
esac

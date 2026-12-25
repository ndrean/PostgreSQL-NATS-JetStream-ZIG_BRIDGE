#!/bin/sh
# On the server under test, as root, from the folder run.sh copied:
#   setup              kernel limits, nats-server and the nats CLI
#   start plain|tls    nats-server with MQTT on 1883 (plain) or 8883 (TLS), and the stream READINGS_acme;
#                      CPUS=0-3 MEM=15G confine it to those CPUs and that memory (a smaller machine)
#   kill               SIGKILL nats-server, as a crash
#   conns              the server's connection count
set -eu
D=$(cd "$(dirname "$0")" && pwd)
V=2.15.4
CLI=0.5.2
nats_cli() { nats --creds "$D/bridge.creds" -s nats://127.0.0.1:4222 "$@"; }

case "$1" in
setup)
  sysctl -qw net.core.somaxconn=65535 net.ipv4.tcp_max_syn_backlog=65535 net.core.netdev_max_backlog=65535 fs.nr_open=4194304
  if ! nats-server --version 2>/dev/null | grep -q "v$V"; then
    curl -fsSL "https://github.com/nats-io/nats-server/releases/download/v$V/nats-server-v$V-linux-amd64.tar.gz" | tar xz -C /tmp
    install "/tmp/nats-server-v$V-linux-amd64/nats-server" /usr/local/bin/
  fi
  if ! command -v nats >/dev/null; then
    curl -fsSL -o /tmp/natscli.zip "https://github.com/nats-io/natscli/releases/download/v$CLI/nats-$CLI-linux-amd64.zip"
    python3 -m zipfile -e /tmp/natscli.zip /tmp/natscli
    install "/tmp/natscli/nats-$CLI-linux-amd64/nats" /usr/local/bin/
  fi
  nats-server --version
  ;;
start)
  systemctl stop storm-nats 2>/dev/null || true
  systemctl reset-failed storm-nats 2>/dev/null || true
  mkdir -p /var/lib/storm-nats
  { sed -e 's#store_dir: .*#store_dir: "/var/lib/storm-nats"#' -e 's#^http_port: .*#http: "127.0.0.1:8222"#' "$D/nats-server.conf"
    echo 'server_name: storm'
    echo 'max_connections: 200000'
    if [ "$2" = tls ]; then
      printf 'mqtt {\n  host: "::"\n  port: 8883\n  tls {\n    cert_file: "%s/tls.crt"\n    key_file: "%s/tls.key"\n  }\n}\n' "$D" "$D"
    else
      printf 'mqtt {\n  host: "::"\n  port: 1883\n}\n'
    fi
  } > "$D/run.conf"
  systemd-run -q --unit storm-nats --collect -p LimitNOFILE=4000000 ${CPUS:+-p AllowedCPUs=$CPUS} ${MEM:+-p MemoryMax=$MEM} \
    /usr/local/bin/nats-server -c "$D/run.conf"
  for _ in $(seq 1 100); do curl -fs http://127.0.0.1:8222/healthz >/dev/null && break; sleep 0.2; done
  nats_cli stream info READINGS_acme >/dev/null 2>&1 ||
    nats_cli stream add READINGS_acme --subjects 'sensors.acme.>' --storage file --retention limits \
      --max-age 1h --discard old --replicas 1 --defaults >/dev/null
  ;;
kill)
  systemctl kill -s KILL storm-nats
  while systemctl is-active -q storm-nats; do sleep 0.1; done
  ;;
conns)
  curl -fs http://127.0.0.1:8222/varz | python3 -c 'import json,sys; print(json.load(sys.stdin)["connections"])' 2>/dev/null || echo 0
  ;;
*) echo "usage: server.sh setup | start plain|tls | kill | conns" >&2; exit 2 ;;
esac

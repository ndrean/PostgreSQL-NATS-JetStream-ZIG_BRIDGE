#!/usr/bin/env python3
"""Every 5 s, one CSV line: the machine's CPU and memory, its TCP sockets, and nats-server's own
figures when it answers on 127.0.0.1:8222 (the server; empty columns on the generator).

Usage: sample.py OUT.csv
"""
import json, sys, time, urllib.request


def cpu():
    v = [int(x) for x in open("/proc/stat").readline().split()[1:]]
    return sum(v), v[3] + v[4]   # total, idle + iowait


def meminfo():
    m = dict(l.split(":") for l in open("/proc/meminfo"))
    return (int(m["MemTotal"].split()[0]) - int(m["MemAvailable"].split()[0])) // 1024


def tcp_inuse():
    for l in open("/proc/net/sockstat"):
        if l.startswith("TCP:"):
            return int(l.split()[2])


out = open(sys.argv[1], "a")
if out.tell() == 0:
    out.write("ts,cpu_pct,mem_used_mb,tcp_inuse,load1,nats_conns,nats_mem_mb,nats_cpu_pct,in_msgs,slow_consumers\n")
prev = cpu()
while True:
    time.sleep(5)
    now = cpu()
    busy = 100 * (1 - (now[1] - prev[1]) / max(1, now[0] - prev[0]))
    prev = now
    try:
        v = json.load(urllib.request.urlopen("http://127.0.0.1:8222/varz", timeout=3))
        nats = f"{v['connections']},{v['mem'] // 1048576},{v['cpu']},{v['in_msgs']},{v['slow_consumers']}"
    except Exception:
        nats = ",,,,"
    load = open("/proc/loadavg").read().split()[0]
    out.write(f"{time.time():.0f},{busy:.0f},{meminfo()},{tcp_inuse()},{load},{nats}\n")
    out.flush()

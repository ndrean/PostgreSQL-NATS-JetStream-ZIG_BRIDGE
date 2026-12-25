#!/usr/bin/env python3
"""Every 5 s, one CSV line: the machine's CPU and memory, its TCP sockets, and nats-server's own
figures when it answers on 127.0.0.1:8222 (the server; empty columns on the generator), the
network in and out (Mbit/s, every interface but lo), and for each NAME=GLOB the CPU (% of one core)
and memory of the systemd units whose cgroup directories match GLOB (summed).

Usage: sample.py OUT.csv [NAME=GLOB ...]
  e.g. bridge=/sys/fs/cgroup/system.slice/storm-bridge.service
       pg='/sys/fs/cgroup/system.slice/**/postgresql@*.service'
"""
import glob, json, sys, time, urllib.request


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


def net():
    rx = tx = 0
    for l in open("/proc/net/dev").readlines()[2:]:
        name, v = l.split(":", 1)
        if name.strip() != "lo":
            v = v.split()
            rx, tx = rx + int(v[0]), tx + int(v[8])
    return rx, tx


def group(pattern):
    usec = mem = 0
    for d in glob.glob(pattern, recursive=True):
        try:
            usec += int(open(f"{d}/cpu.stat").readline().split()[1])
            mem += int(open(f"{d}/memory.current").read())
        except OSError:
            pass
    return usec, mem // 1048576


groups = [a.split("=", 1) for a in sys.argv[2:]]
out = open(sys.argv[1], "a")
if out.tell() == 0:
    out.write("ts,cpu_pct,mem_used_mb,tcp_inuse,load1,nats_conns,nats_mem_mb,nats_cpu_pct,in_msgs,slow_consumers,rx_mbit,tx_mbit"
              + "".join(f",{n}_cpu_pct,{n}_mem_mb" for n, _ in groups) + "\n")
prev, prev_net, t_prev = cpu(), net(), time.time()
prev_g = [group(g)[0] for _, g in groups]
while True:
    time.sleep(5)
    now, now_net, t = cpu(), net(), time.time()
    busy = 100 * (1 - (now[1] - prev[1]) / max(1, now[0] - prev[0]))
    dt = t - t_prev
    rates = f"{(now_net[0] - prev_net[0]) * 8 / dt / 1e6:.1f},{(now_net[1] - prev_net[1]) * 8 / dt / 1e6:.1f}"
    cols = ""
    for k, (_, g) in enumerate(groups):
        usec, mem = group(g)
        cols += f",{max(0, usec - prev_g[k]) / dt / 1e4:.0f},{mem}"   # 0 once the unit has ended
        prev_g[k] = usec
    prev, prev_net, t_prev = now, now_net, t
    try:
        v = json.load(urllib.request.urlopen("http://127.0.0.1:8222/varz", timeout=3))
        nats = f"{v['connections']},{v['mem'] // 1048576},{v['cpu']},{v['in_msgs']},{v['slow_consumers']}"
    except Exception:
        nats = ",,,,"
    load = open("/proc/loadavg").read().split()[0]
    out.write(f"{time.time():.0f},{busy:.0f},{meminfo()},{tcp_inuse()},{load},{nats},{rates}{cols}\n")
    out.flush()

#!/usr/bin/env python3
"""1 Hz sampler: system CPU + selected /metrics values of each service process -> CSV. Usage: sampler.py out.csv port[,port...] seconds"""
import sys, time, urllib.request, re, os

out, ports, secs = sys.argv[1], [int(p) for p in sys.argv[2].split(',')], int(sys.argv[3])
KEYS = ['sis4_process_cpu_seconds_total', 'sis4_inflight', 'sis4_db_pool_active', 'sis4_db_pool_waiting', 'sis4_queue_backlog',
        'sis4_jvm_threads', 'sis4_jvm_heap_used_bytes', 'sis4_provider_calls_total',
        'sis4_bulkhead_in_use{name="db"}', 'sis4_bulkhead_rejected_total{name="db"}',
        'sis4_breaker_state{name="db"}', 'sis4_breaker_state{name="redis"}', 'sis4_breaker_state{name="provider"}',
        'sis4_worker_sent_total', 'sis4_worker_parked_total', 'sis4_worker_failed_total', 'sis4_stale_served_total',
        'sis4_cache_hits_total', 'sis4_cache_misses_total',
        'sis4_breaker_opened_total{name="db"}', 'sis4_breaker_opened_total{name="redis"}', 'sis4_breaker_opened_total{name="provider"}', 'sis4_breaker_rejected_total{name="db"}', 'sis4_breaker_rejected_total{name="redis"}']

def group_cpu():
    g = {'pg': 0.0, 'redis': 0.0, 'gen': 0.0, 'svc': 0.0}
    tick = os.sysconf('SC_CLK_TCK')
    for pid in os.listdir('/proc'):
        if not pid.isdigit(): continue
        try:
            st = open(f'/proc/{pid}/stat').read(); comm = st[st.index('(') + 1:st.rindex(')')]
            f = st[st.rindex(')') + 2:].split(); t = (int(f[11]) + int(f[12])) / tick
            if comm == 'postgres': g['pg'] += t
            elif comm == 'redis-server': g['redis'] += t
            elif comm == 'java':
                cmd = open(f'/proc/{pid}/cmdline').read()
                if 'LoadGen' in cmd: g['gen'] += t
                elif 'sis4.Main' in cmd: g['svc'] += t
        except Exception: pass
    return g

def cpu():
    f = open('/proc/stat').readline().split()[1:]
    v = list(map(int, f)); idle = v[3] + v[4]; return sum(v), idle

def scrape(port):
    try:
        txt = urllib.request.urlopen(f'http://127.0.0.1:{port}/metrics', timeout=0.8).read().decode()
    except Exception:
        return {}
    d = {}
    for line in txt.splitlines():
        k, _, v = line.rpartition(' ')
        if k in KEYS: d[k] = v
    return d

with open(out, 'w') as w:
    w.write('t,sys_cpu_pct,pg_cpu_s,redis_cpu_s,loadgen_cpu_s,svc_cpu_s,port,' + ','.join(KEYS) + '\n')
    pt, pi = cpu(); t0 = time.time()
    for s in range(secs):
        time.sleep(max(0, t0 + s + 1 - time.time()))
        t, i = cpu(); busy = 100.0 * (1 - (i - pi) / max(1, t - pt)); pt, pi = t, i
        g = group_cpu()
        for p in ports:
            m = scrape(p)
            w.write(f'{s+1},{busy:.1f},{g["pg"]:.2f},{g["redis"]:.2f},{g["gen"]:.2f},{g["svc"]:.2f},{p},' + ','.join(m.get(k, '') for k in KEYS) + '\n')
        w.flush()

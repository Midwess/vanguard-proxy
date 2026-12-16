"""Runs the SEC execution-model benchmark (2026-12-17-sec-execution-model.md).

Usage: SECMODEL=<release secmodel> LOADGEN=<release vanguard-loadgen> OUT=<dir> \
       python3 -I 2026-12-17-sec-execution-model.py [CONNECTIONS]
Three rounds; each runs every variant once, rotating the order. CPU time is the server
process's `ps` cputime over a 5 s measured load after a 1 s warmup.
"""
import subprocess, time, re, sys, json, os, socket
SRV = os.environ["SECMODEL"]
LG = os.environ["LOADGEN"]
OUT = os.environ["OUT"]
URL = "http://127.0.0.1:19400/"
variants = [("local x1", ["local", "1"]), ("sec x1", ["sec", "1"]), ("hop 1io+1sec", ["hop", "1", "1"]),
            ("local x4", ["local", "4"]), ("sec x4", ["sec", "4"]), ("hop 4io+4sec", ["hop", "4", "4"])]
def cputime(pid):
    out = subprocess.run(["ps", "-o", "cputime=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    parts = out.split(":"); secs = 0.0
    for p in parts: secs = secs * 60 + float(p)
    return secs
def wait_port():
    for _ in range(100):
        try: socket.create_connection(("127.0.0.1", 19400), 0.1).close(); return
        except OSError: time.sleep(0.05)
    raise SystemExit("server did not start")
def load(duration, conns):
    out = subprocess.run([LG, "--url", URL, "--connections", str(conns), "--duration", str(duration), "--warmup", "0"],
                         capture_output=True, text=True).stdout
    g = lambda k: int(re.search(rf"\b{k}=(\d+)", out).group(1))
    return dict(requests=g("requests"), errors=g("errors"), rps=g("rps"), p50=g("p50"), p99=g("p99"))
results = []
conns = int(sys.argv[1]) if len(sys.argv) > 1 else 32
for rnd in range(3):
    order = variants[rnd:] + variants[:rnd]
    for name, args in order:
        p = subprocess.Popen([SRV] + args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            wait_port(); load(1, conns)
            c0 = cputime(p.pid); r = load(5, conns); c1 = cputime(p.pid)
            r.update(name=name, round=rnd + 1, cpu_s=round(c1 - c0, 2), cpu_us_per_req=round((c1 - c0) * 1e6 / max(r["requests"], 1), 2),
                     load=os.getloadavg()[0])
            results.append(r); print(json.dumps(r), flush=True)
        finally:
            p.kill(); p.wait(); time.sleep(0.5)
json.dump(results, open(f"{OUT}/results-{conns}.json", "w"))

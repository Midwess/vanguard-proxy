#!/usr/bin/env python3
"""Upstream connection churn with only idle connections counted against the pool total.

The `churn` phase of 2026-12-17-connection-capacity.py (one origin with 128 and 256
requests in flight to a 200 ms upstream), run natively on macOS, plus a `mixed` shape: 256
requests in flight to the slow origin while 8 connections send to a second, fast origin.
New upstream connections are counted per upstream from `vanguard-loadgen serve`'s
`accepted=` counter, so the mixed shape reports the fast origin's churn on its own.

Runs on macOS or Linux against release builds, one directory per build under --bins, each
holding `vanguard-proxy` and `migrate`; the first build named in --builds also holds
`vanguard-loadgen`. All builds share one empty database.

  python3 -I 2026-12-17-pool-idle-total.py --bins DIR --db postgres://user:pass@host:port/db \\
      --out DIR [--rounds 3] --builds a,b migrate register churn
  python3 -I 2026-12-17-pool-idle-total.py summarize OUT

CPU is the gateway's user plus system time from `ps -o time` (10 ms resolution, so a
5 s run at 600 requests a second resolves about 3 microseconds per request), and RSS is
`ps -o rss`.
"""
import argparse
import json
import os
import re
import resource
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

PROXY, ADMIN, REGISTRAR_PROXY = 18000, 18001, 18900
FAST_UPSTREAM, SLOW_UPSTREAM = 19000, 19001
HEADERS = ["authorization: Bearer bench", "origin: https://app.example"]


class Run:
    def __init__(self, args):
        self.args = args
        self.builds = args.builds.split(",")
        self.loadgen = os.path.join(args.bins, self.builds[0], "vanguard-loadgen")
        self.results = open(os.path.join(args.out, "results.jsonl"), "a")
        self.log = open(os.path.join(args.out, "run.log"), "a")
        self.children = []

    def say(self, *parts):
        line = " ".join(str(p) for p in parts)
        print(line, flush=True)
        self.log.write(line + "\n")
        self.log.flush()

    def record(self, **fields):
        fields["at"] = round(time.time(), 1)
        fields["loadavg"] = [round(value, 2) for value in os.getloadavg()]
        self.results.write(json.dumps(fields) + "\n")
        self.results.flush()

    def spawn(self, argv, env=None, log=None):
        out = open(os.path.join(self.args.out, log), "a") if log else subprocess.DEVNULL
        process = subprocess.Popen(argv, env=dict(os.environ, **(env or {})), stdout=out,
                                   stderr=subprocess.STDOUT)
        self.children.append(process)
        return process

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(10)
            except subprocess.TimeoutExpired:
                process.kill()

    def cleanup(self):
        for child in self.children:
            self.stop(child)

    @staticmethod
    def cpu_us(pid):
        text = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True,
                              text=True).stdout.strip()
        parts = [float(part) for part in text.replace("-", ":").split(":")]
        seconds = 0.0
        for part in parts:
            seconds = seconds * 60 + part
        return seconds * 1e6

    @staticmethod
    def rss_kb(pid):
        return int(subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True,
                                  text=True).stdout.strip() or 0)

    @staticmethod
    def http(method, url, body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(url, data=data, method=method)
        if data is not None:
            request.add_header("content-type", "application/json")
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status
        except urllib.error.HTTPError as error:
            return error.code
        except OSError:
            return 0

    def wait_for(self, check, what, seconds=60):
        deadline = time.time() + seconds
        while time.time() < deadline:
            if check():
                return
            time.sleep(0.05)
        raise RuntimeError(f"timed out waiting for {what}")

    def upstreams(self):
        self.fast = self.spawn([self.loadgen, "serve", "--listen", f"127.0.0.1:{FAST_UPSTREAM}",
                                "--body-bytes", "256"], log="fast.log")
        self.slow = self.spawn([self.loadgen, "serve", "--listen", f"127.0.0.1:{SLOW_UPSTREAM}",
                                "--body-bytes", "256", "--delay-ms", "200"], log="slow.log")
        time.sleep(0.5)

    def accepted(self, log):
        """An upstream's running count of accepted connections."""
        lines = open(os.path.join(self.args.out, log)).read().strip().splitlines()
        for line in reversed(lines):
            match = re.search(r"accepted=(\d+)", line)
            if match:
                return int(match.group(1))
        return 0

    def gateway(self, build):
        env = {"DATABASE_URL": self.args.db, "RUST_LOG": "warn",
               "VANGUARD_PROXY_ADDR": f"127.0.0.1:{PROXY}", "VANGUARD_ADMIN_ENABLED": "false",
               "VANGUARD_PROXY_WORKERS": "1", "VANGUARD_MAX_CONNECTIONS": "1024"}
        process = self.spawn([os.path.join(self.args.bins, build, "vanguard-proxy")], env=env,
                             log=f"gateway-{build}.log")
        self.wait_for(lambda: process.poll() is None
                      and self.http("GET", f"http://127.0.0.1:{PROXY}/fast") == 200,
                      what=f"gateway {build}")
        return process

    def loadgen_run(self, url, connections, seconds):
        argv = [self.loadgen, "--url", url, "--connections", str(connections),
                "--duration", str(seconds), "--warmup", "0"]
        for header in HEADERS:
            argv += ["--header", header]
        return subprocess.run(argv, capture_output=True, text=True).stdout

    @staticmethod
    def parse(out):
        result = {}
        for key in ("requests", "errors", "rps", "p50", "p99"):
            match = re.search(rf"\b{key}=(\d+)", out)
            result[key] = int(match.group(1)) if match else None
        return result

    def phase_migrate(self):
        out = subprocess.run([os.path.join(self.args.bins, self.builds[0], "migrate"), "up"],
                             env=dict(os.environ, DATABASE_URL=self.args.db),
                             capture_output=True, text=True)
        self.say("migrate", out.returncode, out.stderr.strip()[-200:])

    def phase_register(self):
        registrar = self.spawn([os.path.join(self.args.bins, self.builds[0], "vanguard-proxy")], env={
            "DATABASE_URL": self.args.db, "RUST_LOG": "warn",
            "VANGUARD_PROXY_ADDR": f"127.0.0.1:{REGISTRAR_PROXY}",
            "VANGUARD_ADMIN_ADDR": f"127.0.0.1:{ADMIN}", "VANGUARD_PROXY_WORKERS": "1"},
            log="registrar.log")
        self.wait_for(lambda: self.http("GET", f"http://127.0.0.1:{ADMIN}/healthz") == 200, "admin")
        for service, port, prefix in (("bench-fast", FAST_UPSTREAM, "fast"),
                                      ("bench-slow", SLOW_UPSTREAM, "slow")):
            route = {"name": prefix, "path_prefix": f"/{prefix}", "strip_path": False,
                     "listeners": ["proxy"], "replica_groups": [{"name": "g"}]}
            status = self.http("PUT", f"http://127.0.0.1:{ADMIN}/services/{service}/replicas/{service}-r", {
                "version": "1.0.0", "rules": {"routes": [route]},
                "replica": {"detect_ip": False, "url": f"http://127.0.0.1:{port}/", "groups": ["g"]}})
            self.say("register", service, status)
        time.sleep(1.5)
        self.stop(registrar)

    def phase_churn(self):
        p = f"http://127.0.0.1:{PROXY}"
        shapes = [("slow-128", [(f"{p}/slow", 128)]), ("slow-256", [(f"{p}/slow", 256)]),
                  ("mixed", [(f"{p}/slow", 256), (f"{p}/fast", 8)])]
        for round_ in range(1, self.args.rounds + 1):
            for build in rotate(self.builds, round_):
                gateway = self.gateway(build)
                for shape, loads in shapes:
                    self.together(loads, 1)
                    cpu, fast, slow = (self.cpu_us(gateway.pid), self.accepted("fast.log"),
                                       self.accepted("slow.log"))
                    outs = self.together(loads, 5)
                    time.sleep(1.2)
                    results = [self.parse(out) for out in outs]
                    requests = sum(result["requests"] or 0 for result in results)
                    record = {
                        "rps": [result["rps"] for result in results],
                        "errors": sum(result["errors"] or 0 for result in results),
                        "cpu_us": round((self.cpu_us(gateway.pid) - cpu) / requests, 2) if requests else None,
                        "new_slow": self.accepted("slow.log") - slow,
                        "new_fast": self.accepted("fast.log") - fast,
                        "rss_kb": self.rss_kb(gateway.pid),
                    }
                    self.record(phase="churn", round=round_, build=build, shape=shape, **record)
                    self.say("churn", round_, build, shape, json.dumps(record))
                self.stop(gateway)

    def together(self, loads, seconds):
        outs = [None] * len(loads)

        def run(index, url, connections):
            outs[index] = self.loadgen_run(url, connections, seconds)

        threads = [threading.Thread(target=run, args=(index, url, connections))
                   for index, (url, connections) in enumerate(loads)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        return outs


def rotate(items, seed):
    items = list(items)
    shift = seed % len(items)
    return items[shift:] + items[:shift]


def spread(values, digits=0):
    values = [value for value in values if value is not None]
    if not values:
        return "-"
    fmt = f"{{:,.{digits}f}}"
    median = fmt.format(statistics.median(values))
    low, high = fmt.format(min(values)), fmt.format(max(values))
    return median if low == high else f"{median} ({low}–{high})"


def summarize(paths):
    rows = []
    for path in paths:
        rows += [json.loads(line) for line in open(os.path.join(path, "results.jsonl"))]
    print("| Shape | Build | rps | New slow-origin connections per second | "
          "New fast-origin connections per second | CPU µs per request | RSS KB |")
    print("|---|---|---|---|---|---|---|")
    for shape in dict.fromkeys(r["shape"] for r in rows):
        for build in dict.fromkeys(r["build"] for r in rows):
            rs = [r for r in rows if r["shape"] == shape and r["build"] == build]
            if not rs:
                continue
            rps = " + ".join(spread([r["rps"][i] for r in rs]) for i in range(len(rs[0]["rps"])))
            print(f"| `{shape}` | `{build}` | {rps} | {spread([r['new_slow'] / 5 for r in rs])} | "
                  f"{spread([r['new_fast'] / 5 for r in rs])} | {spread([r['cpu_us'] for r in rs], 2)} | "
                  f"{spread([r['rss_kb'] for r in rs])} |")


def main():
    if sys.argv[1:2] == ["summarize"]:
        summarize(sys.argv[2:])
        return
    parser = argparse.ArgumentParser()
    parser.add_argument("--bins", required=True)
    parser.add_argument("--db", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--builds", required=True)
    parser.add_argument("phases", nargs="+")
    args = parser.parse_args()
    os.makedirs(args.out, exist_ok=True)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(10240, hard), hard))
    run = Run(args)
    try:
        run.upstreams()
        run.say("start", time.strftime("%Y-%m-%dT%H:%M:%S"), "cpus", os.cpu_count(),
                "phases", args.phases, "builds", run.builds)
        for phase in args.phases:
            run.say("phase", phase, time.strftime("%H:%M:%S"))
            getattr(run, f"phase_{phase}")()
        run.say("done", time.strftime("%H:%M:%S"))
    finally:
        run.cleanup()


if __name__ == "__main__":
    main()

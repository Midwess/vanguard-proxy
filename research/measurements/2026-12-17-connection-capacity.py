#!/usr/bin/env python3
"""Connection capacity: memory per idle client connection at 128, 1,024 and 4,096 open
connections, CPU per request, the burst, and upstream connection churn.

Runs on Linux (see 2026-12-17-connection-capacity.sh) against release builds, one
directory per build under --bins, each holding `vanguard-proxy` and `migrate`; the first
build named in --builds also holds `vanguard-loadgen`. All builds share one database,
migrated by the `migrate` phase; the `register` phase registers the configuration once.

  python3 -I 2026-12-17-connection-capacity.py --bins DIR --db postgres://user:pass@host:port/db \
      --out DIR [--rounds 3] --builds a,b,... PHASE...

PHASE: migrate register conns cpu burst churn. Results go to OUT/results.jsonl;
`python3 -I 2026-12-17-connection-capacity.py summarize OUT...` prints the tables.

Memory is read from /proc/<pid>/status (VmRSS, RssAnon, RssFile, VmHWM) and smaps_rollup
(Pss, Pss_Anon). CPU is the sum of the gateway's threads' schedstat run time. A build whose
name starts with `pre` serves at most 128 connections per listener (no
VANGUARD_MAX_CONNECTIONS); it is measured up to 128.
"""
import argparse
import json
import os
import re
import resource
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request

PROXY, TLS, ADMIN, REGISTRAR_PROXY = 18000, 18443, 18001, 18900
UPSTREAM, SLOW_UPSTREAM, CLOSING_UPSTREAM = 19000, 19001, 19002
COUNTS = (128, 1024, 4096)
HEADERS = ["authorization: Bearer bench", "origin: https://app.example"]


class Run:
    def __init__(self, args):
        self.args = args
        self.builds = args.builds.split(",")
        self.loadgen = os.path.join(args.bins, self.builds[0], "vanguard-loadgen")
        self.certs = os.path.join(args.out, "certs")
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
        fields["loadavg"] = open("/proc/loadavg").read().split()[:3]
        self.results.write(json.dumps(fields) + "\n")
        self.results.flush()

    def spawn(self, argv, env=None, log=None, stdout=None):
        full = dict(os.environ)
        full.update(env or {})
        out = stdout or (open(os.path.join(self.args.out, log), "a") if log else subprocess.DEVNULL)
        process = subprocess.Popen(argv, env=full, stdout=out, stderr=subprocess.STDOUT, text=True)
        self.children.append(process)
        return process

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def cleanup(self):
        for process in self.children:
            self.stop(process)

    @staticmethod
    def memory(pid):
        fields = {}
        for line in open(f"/proc/{pid}/status"):
            key, _, value = line.partition(":")
            if key in ("VmRSS", "RssAnon", "RssFile", "VmHWM"):
                fields[key] = int(value.split()[0])
        for line in open(f"/proc/{pid}/smaps_rollup"):
            key, _, value = line.partition(":")
            if key in ("Pss", "Pss_Anon"):
                fields[key] = int(value.split()[0])
        return fields

    @staticmethod
    def cpu_ns(pid):
        total = 0
        for tid in os.listdir(f"/proc/{pid}/task"):
            try:
                total += int(open(f"/proc/{pid}/task/{tid}/schedstat").read().split()[0])
            except (FileNotFoundError, ProcessLookupError):
                pass
        return total

    @staticmethod
    def established(port):
        count = 0
        for table in ("/proc/net/tcp", "/proc/net/tcp6"):
            for line in open(table).readlines()[1:]:
                parts = line.split()
                if parts[3] == "01" and int(parts[1].split(":")[1], 16) == port:
                    count += 1
        return count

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

    def certificates(self):
        if os.path.exists(os.path.join(self.certs, "tls.crt")):
            return
        os.makedirs(self.certs, exist_ok=True)
        c = self.certs
        sh = lambda cmd: subprocess.run(cmd, shell=True, check=True, capture_output=True)
        sh(f"openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 7 "
           f"-keyout {c}/ca.key -out {c}/ca.crt -subj /CN=bench-ca "
           f"-addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign")
        sh(f"openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes "
           f"-keyout {c}/tls.key -out {c}/tls.csr -subj /CN=gateway.test")
        open(f"{c}/leaf.ext", "w").write(
            "subjectAltName=DNS:gateway.test\nbasicConstraints=CA:FALSE\n"
            "keyUsage=digitalSignature\nextendedKeyUsage=serverAuth\n")
        sh(f"openssl x509 -req -in {c}/tls.csr -CA {c}/ca.crt -CAkey {c}/ca.key "
           f"-CAcreateserial -out {c}/tls.crt -days 7 -extfile {c}/leaf.ext")

    def upstreams(self):
        self.upstream_out = open(os.path.join(self.args.out, "upstream.log"), "a")
        self.upstream = self.spawn([self.loadgen, "serve", "--listen", f"127.0.0.1:{UPSTREAM}",
                                    "--body-bytes", "256"], stdout=self.upstream_out)
        self.slow = self.spawn([self.loadgen, "serve", "--listen", f"127.0.0.1:{SLOW_UPSTREAM}",
                                "--body-bytes", "256", "--delay-ms", "200"], log="slow.log")
        self.closing = self.spawn([self.loadgen, "serve", "--listen", f"127.0.0.1:{CLOSING_UPSTREAM}",
                                   "--body-bytes", "256", "--close"], log="closing.log")
        time.sleep(0.5)

    def gateway(self, build, workers=1, tls=False, extra_env=None):
        env = {"DATABASE_URL": self.args.db, "RUST_LOG": "warn",
               "VANGUARD_PROXY_ADDR": f"127.0.0.1:{PROXY}", "VANGUARD_ADMIN_ENABLED": "false",
               "VANGUARD_PROXY_WORKERS": str(workers)}
        if not build.startswith("pre"):
            env["VANGUARD_MAX_CONNECTIONS"] = str(2 * max(COUNTS) + 256)
        if tls:
            env.update({"VANGUARD_TLS_ENABLED": "true", "VANGUARD_TLS_ADDR": f"127.0.0.1:{TLS}",
                        "VANGUARD_TLS_CERT": f"{self.certs}/tls.crt",
                        "VANGUARD_TLS_KEY": f"{self.certs}/tls.key"})
        env.update(extra_env or {})
        process = self.spawn([os.path.join(self.args.bins, build, "vanguard-proxy")], env=env,
                             log=f"gateway-{build}.log")
        self.wait_for(lambda: process.poll() is None
                      and self.http("GET", f"http://127.0.0.1:{PROXY}/plain") == 200,
                      what=f"gateway {build}")
        return process

    def loadgen_run(self, args, seconds):
        argv = [self.loadgen] + args + ["--duration", str(seconds), "--warmup", "0"]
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

    def accepted(self):
        """Every upstream's running count of accepted connections, summed."""
        total = 0
        for log in ("upstream.log", "slow.log", "closing.log"):
            lines = open(os.path.join(self.args.out, log)).read().strip().splitlines()
            for line in reversed(lines):
                match = re.search(r"accepted=(\d+)", line)
                if match:
                    total += int(match.group(1))
                    break
        return total

    # ---- phases ----
    def phase_migrate(self):
        out = subprocess.run([os.path.join(self.args.bins, self.builds[0], "migrate"), "up"],
                             env=dict(os.environ, DATABASE_URL=self.args.db),
                             capture_output=True, text=True)
        self.say("migrate", out.returncode, out.stdout.strip()[-200:], out.stderr.strip()[-200:])

    def phase_register(self):
        registrar = self.spawn([os.path.join(self.args.bins, self.builds[0], "vanguard-proxy")], env={
            "DATABASE_URL": self.args.db, "RUST_LOG": "warn",
            "VANGUARD_PROXY_ADDR": f"127.0.0.1:{REGISTRAR_PROXY}",
            "VANGUARD_ADMIN_ADDR": f"127.0.0.1:{ADMIN}", "VANGUARD_PROXY_WORKERS": "1"},
            log="registrar.log")
        self.wait_for(lambda: self.http("GET", f"http://127.0.0.1:{ADMIN}/healthz") == 200, "admin")
        for service, url, prefix in (("bench", f"http://127.0.0.1:{UPSTREAM}/", "plain"),
                                     ("bench-grpc", f"grpc://127.0.0.1:{UPSTREAM}/", "grpc"),
                                     ("bench-slow", f"http://127.0.0.1:{SLOW_UPSTREAM}/", "slow"),
                                     ("bench-close", f"http://127.0.0.1:{CLOSING_UPSTREAM}/", "close")):
            route = {"name": prefix, "path_prefix": f"/{prefix}", "strip_path": False,
                     "listeners": ["proxy", "proxy_tls"], "replica_groups": [{"name": "g"}]}
            status = self.http("PUT", f"http://127.0.0.1:{ADMIN}/services/{service}/replicas/{service}-r", {
                "version": "1.0.0", "rules": {"routes": [route]},
                "replica": {"detect_ip": False, "url": url, "groups": ["g"]}})
            self.say("register", service, status)
        time.sleep(1.5)
        self.stop(registrar)

    def kinds(self):
        return {"h1": (f"http://127.0.0.1:{PROXY}/plain", []),
                "h2c": (f"http://127.0.0.1:{PROXY}/plain", ["--http2"]),
                "https": (f"https://gateway.test:{TLS}/plain",
                          ["--ca", f"{self.certs}/ca.crt", "--connect", f"127.0.0.1:{TLS}"])}

    def phase_conns(self):
        """Idle keep-alive connections, each after one request, one worker, TLS on."""
        for round_ in range(1, self.args.rounds + 1):
            for build in rotate(self.builds, round_):
                for kind, (url, extra) in self.kinds().items():
                    gateway = self.gateway(build, tls=True)
                    self.loadgen_run(["--url", url, "--connections", "32"] + extra, 1)
                    time.sleep(3)
                    samples, held = {0: self.memory(gateway.pid)}, {}
                    port = TLS if kind == "https" else PROXY
                    counts = (128,) if build.startswith("pre") else COUNTS
                    for count in counts:
                        holder = subprocess.Popen(
                            [self.loadgen, "--url", url, "--connections", str(count), "--hold", "4"] + extra,
                            stdout=subprocess.PIPE, text=True)
                        line = holder.stdout.readline().strip()
                        time.sleep(1)
                        samples[count] = self.memory(gateway.pid)
                        held[count] = {"loadgen": line, "established": self.established(port)}
                        holder.wait()
                        time.sleep(3)
                    samples["drained"] = self.memory(gateway.pid)
                    self.record(phase="conns", round=round_, build=build, kind=kind,
                                samples=samples, held=held)
                    self.say("conns", round_, build, kind, {n: s["VmRSS"] for n, s in samples.items()},
                             {n: h["established"] for n, h in held.items()})
                    self.stop(gateway)

    def phase_cpu(self):
        """CPU per request at saturation of one worker; the same plans as the cost budget."""
        p = f"http://127.0.0.1:{PROXY}"
        plans = [("plain", ["--url", f"{p}/plain", "--connections", "32"]),
                 ("h2c-plain", ["--url", f"{p}/plain", "--http2", "--connections", "4", "--streams", "8"]),
                 ("grpc", ["--url", f"{p}/grpc", "--http2", "--connections", "4", "--streams", "8"]),
                 ("https", ["--url", f"https://gateway.test:{TLS}/plain", "--connections", "32",
                            "--ca", f"{self.certs}/ca.crt", "--connect", f"127.0.0.1:{TLS}"]),
                 ("plain-c1", ["--url", f"{p}/plain", "--connections", "1"])]
        for round_ in range(1, self.args.rounds + 1):
            for build in rotate(self.builds, round_):
                gateway = self.gateway(build, tls=True)
                for name, args in plans:
                    self.loadgen_run(args, 1)
                    before, accepted = self.cpu_ns(gateway.pid), self.accepted()
                    result = self.parse(self.loadgen_run(args, 5))
                    time.sleep(1.2)
                    result["cpu_us"] = (round((self.cpu_ns(gateway.pid) - before) / 1e3 / result["requests"], 2)
                                        if result["requests"] else None)
                    result["new_upstream"] = self.accepted() - accepted
                    self.record(phase="cpu", round=round_, build=build, path=name, **result)
                    self.say("cpu", round_, build, name, "rps", result["rps"], "cpu_us", result["cpu_us"],
                             "p50", result["p50"], "p99", result["p99"], "err", result["errors"],
                             "new_upstream", result["new_upstream"])
                self.stop(gateway)

    def phase_burst(self):
        """The 2026-12-15 burst at one worker: ready, peak, 1 s and 8 s after it drains."""
        p = f"http://127.0.0.1:{PROXY}"
        for round_ in range(1, self.args.rounds + 1):
            for build in rotate(self.builds, round_):
                gateway = self.gateway(build)
                time.sleep(3)
                samples, runs = {"ready": self.memory(gateway.pid)}, {}
                for name, args in (("h1", ["--url", f"{p}/plain", "--connections", "32"]),
                                   ("h2c", ["--url", f"{p}/grpc", "--http2", "--connections", "4", "--streams", "8"]),
                                   ("slow", ["--url", f"{p}/slow", "--connections", "128"])):
                    runs[name] = self.parse(self.loadgen_run(args, 5))
                for wait, label in ((1, "drain_1s"), (2, "drain_3s"), (5, "drain_8s")):
                    time.sleep(wait)
                    samples[label] = self.memory(gateway.pid)
                self.record(phase="burst", round=round_, build=build, samples=samples, runs=runs)
                self.say("burst", round_, build, "ready", samples["ready"]["VmRSS"], "peak",
                         samples["drain_8s"]["VmHWM"], "1s", samples["drain_1s"]["VmRSS"], "8s",
                         samples["drain_8s"]["VmRSS"], {k: (v["rps"], v["errors"]) for k, v in runs.items()})
                self.stop(gateway)

    def phase_churn(self):
        """New upstream connections and CPU per request with more requests in flight to one
        origin than its pool keeps idle (32, 128 and 256 connections to the 200 ms upstream),
        and with a new upstream connection for every request (`/close`, 1 and 32)."""
        p = f"http://127.0.0.1:{PROXY}"
        shapes = [(f"slow-{n}", f"{p}/slow", n) for n in (32, 128, 256)]
        shapes += [(f"close-{n}", f"{p}/close", n) for n in (1, 32)]
        for round_ in range(1, self.args.rounds + 1):
            for build in rotate(self.builds, round_):
                gateway = self.gateway(build)
                for shape, url, connections in shapes:
                    args = ["--url", url, "--connections", str(connections)]
                    self.loadgen_run(args, 1)
                    before, accepted = self.cpu_ns(gateway.pid), self.accepted()
                    result = self.parse(self.loadgen_run(args, 5))
                    time.sleep(1.2)
                    result["cpu_us"] = (round((self.cpu_ns(gateway.pid) - before) / 1e3 / result["requests"], 2)
                                        if result["requests"] else None)
                    result["new_upstream"] = self.accepted() - accepted
                    result["memory"] = self.memory(gateway.pid)
                    self.record(phase="churn", round=round_, build=build, shape=shape, **result)
                    self.say("churn", round_, build, shape, "rps", result["rps"], "cpu_us",
                             result["cpu_us"], "new_upstream", result["new_upstream"], "err", result["errors"],
                             "rss", result["memory"]["VmRSS"])
                self.stop(gateway)


def rotate(items, seed):
    items = list(items)
    shift = seed % len(items)
    return items[shift:] + items[:shift]


def spread(values, digits=0):
    values = [v for v in values if v is not None]
    if not values:
        return "-"
    fmt = f"{{:,.{digits}f}}"
    return f"{fmt.format(statistics.median(values))} ({fmt.format(min(values))}–{fmt.format(max(values))})"


def slope(points):
    """Least-squares slope of (x, y)."""
    xs, ys = zip(*points)
    mx, my = statistics.mean(xs), statistics.mean(ys)
    return sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x in xs)


def summarize(paths):
    rows = []
    for path in paths:
        for line in open(os.path.join(path, "results.jsonl")):
            rows.append(json.loads(line))
    conns = [r for r in rows if r["phase"] == "conns"]
    if conns:
        print("## Idle connections (KB VmRSS, KB = 1,024 bytes; per connection = growth from 0 to N, over N)")
        for kind in ("h1", "h2c", "https"):
            for build in sorted({r["build"] for r in conns}):
                rs = [r for r in conns if r["build"] == build and r["kind"] == kind]
                if not rs:
                    continue
                keys = [k for k in ("0", "128", "1024", "4096", "drained") if k in rs[0]["samples"]]
                cells = [spread([r["samples"][k]["VmRSS"] for r in rs]) for k in keys]
                per = {}
                for n in ("128", "1024", "4096"):
                    if n in rs[0]["samples"]:
                        per[n] = spread([(r["samples"][n]["VmRSS"] - r["samples"]["0"]["VmRSS"]) / int(n)
                                         for r in rs], 1)
                pss = spread([(r["samples"][keys[-2]]["Pss_Anon"] - r["samples"]["0"]["Pss_Anon"]) / int(keys[-2])
                              for r in rs], 1)
                est = [r["held"][k]["established"] for r in rs for k in r["held"]]
                print(f"| {kind} | {build} | " + " | ".join(f"{k}: {c}" for k, c in zip(keys, cells))
                      + f" | KB per connection {per} | anonymous PSS per connection at the most {pss} | established {sorted(set(est))}")
    cpu = [r for r in rows if r["phase"] == "cpu"]
    if cpu:
        print("## CPU per request (µs), rps, p50/p99 µs, new upstream connections")
        for path in dict.fromkeys(r["path"] for r in cpu):
            for build in sorted({r["build"] for r in cpu}):
                rs = [r for r in cpu if r["build"] == build and r["path"] == path]
                if rs:
                    print(f"| {path} | {build} | {spread([r['cpu_us'] for r in rs], 2)} | {spread([r['rps'] for r in rs])} | "
                          f"{spread([r['p50'] for r in rs])} / {spread([r['p99'] for r in rs])} | "
                          f"{spread([r['new_upstream'] for r in rs])} | errors {sum(r['errors'] or 0 for r in rs)} |")
    burst = [r for r in rows if r["phase"] == "burst"]
    if burst:
        print("## Burst (KB VmRSS)")
        for build in sorted({r["build"] for r in burst}):
            rs = [r for r in burst if r["build"] == build]
            print(f"| {build} | {spread([r['samples']['ready']['VmRSS'] for r in rs])} | "
                  f"{spread([r['samples']['drain_8s']['VmHWM'] for r in rs])} | "
                  f"{spread([r['samples']['drain_1s']['VmRSS'] for r in rs])} | "
                  f"{spread([r['samples']['drain_8s']['VmRSS'] for r in rs])} | "
                  f"errors {sum(v['errors'] or 0 for r in rs for v in r['runs'].values())} |")
    churn = [r for r in rows if r["phase"] == "churn"]
    if churn:
        print("## Upstream connection churn")
        for shape in dict.fromkeys(r["shape"] for r in churn):
            for build in sorted({r["build"] for r in churn}):
                rs = [r for r in churn if r["build"] == build and r["shape"] == shape]
                if rs:
                    print(f"| {shape} | {build} | {spread([r['rps'] for r in rs])} | "
                          f"{spread([r['new_upstream'] / 5 for r in rs], 1)} /s | {spread([r['cpu_us'] for r in rs], 2)} | "
                          f"{spread([r['memory']['VmRSS'] for r in rs])} | errors {sum(r['errors'] or 0 for r in rs)} |")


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
    # 4,096 client sockets in the load generator and as many in the gateway.
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(65536, hard) if hard != resource.RLIM_INFINITY else 65536, hard))
    run = Run(args)
    try:
        run.certificates()
        run.upstreams()
        run.say("start", time.strftime("%Y-%m-%dT%H:%M:%S"), "cpus", os.cpu_count(), "nofile",
                resource.getrlimit(resource.RLIMIT_NOFILE), "phases", args.phases, "builds", run.builds)
        for phase in args.phases:
            run.say("phase", phase, time.strftime("%H:%M:%S"))
            getattr(run, f"phase_{phase}")()
        run.say("done", time.strftime("%H:%M:%S"))
    finally:
        run.cleanup()


if __name__ == "__main__":
    main()

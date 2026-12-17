#!/usr/bin/env python3
"""proxy-workers-per-core tasks 2.1-2.3: what every path costs in RAM and CPU.

Runs on Linux (the record used a Debian bookworm container, see
2026-12-17-cost-budget.sh), against release builds of two or three revisions:

  base   the branch start (aaa0411), its own database
  new    this change, its own database
  new-s  this change with ring at opt-level "s" (signing comparison), new's database

Every build directory holds `vanguard-proxy` and `migrate`; `new` also holds
`vanguard-loadgen` (with `--hold`) and the SDK's `approve` example. Each database must be
migrated by its build and otherwise empty: this script registers what it measures.

Usage (inside Linux):
  python3 -I 2026-12-17-cost-budget.py --bins DIR --db postgres://user:pass@host:port \
      --out DIR [--rounds 3] PHASE...
PHASE is one or more of: smoke idle instances routes connections burst decay paths
scaling. Results are
appended to OUT/results.jsonl, one JSON object per measurement;
`python3 -I 2026-12-17-cost-budget.py summarize OUT...` prints the tables from them.

Measures, per process, from /proc: VmRSS, RssAnon, RssFile, VmHWM (status), Pss,
Pss_Anon, Pss_File (smaps_rollup), and CPU time as the sum of every thread's
schedstat run time (nanoseconds). CPU per request = gateway CPU time over a measured
load run / requests answered in it. Every load run is preceded by a 1 s warmup run on
the same connections' shape, and measured for 5 s without warmup, so CPU and request
counts cover the same window.
"""
import argparse
import json
import os
import re
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

PROXY, TLS, ADMIN, REGISTRAR_PROXY = 18000, 18443, 18001, 18900
UPSTREAM, SLOW_UPSTREAM, PROVIDER = 19000, 19001, 19100
HEADERS = ["authorization: Bearer bench", "origin: https://app.example"]
XFF_1 = "203.0.113.7"
XFF_16 = "203.0.113.7" + ", 127.0.0.2" * 15
TRUSTED = "127.0.0.1,127.0.0.2"
PLUGINS = [
    {"name": "correlation-id", "config": {"echo_downstream": True}},
    {"name": "cors", "config": {"origins": ["https://app.example"]}},
    {"name": "ip-restriction", "config": {"allow": ["127.0.0.1", "::1"]}},
    {"name": "request-size-limiting", "config": {"allowed_payload_size": 128}},
    {"name": "rate-limiting", "config": {"second": 1000000000}},
    {"name": "request-transformer", "config": {"add": {"headers": ["x-added:yes"]}}},
    {"name": "response-transformer", "config": {"add": {"headers": ["x-added:yes"]}}},
]
DATABASES = {"base": "cost_base", "new": "cost_new", "new-s": "cost_new", "arc": "cost_new"}
ROUTE_DATABASES = {"base": "cost_base_routes", "new": "cost_new_routes"}


class Run:
    def __init__(self, args):
        self.args = args
        self.bins = args.bins
        self.out = args.out
        self.loadgen = os.path.join(self.bins, "new", "vanguard-loadgen")
        self.certs = os.path.join(self.out, "certs")
        self.results = open(os.path.join(self.out, "results.jsonl"), "a")
        self.log = open(os.path.join(self.out, "run.log"), "a")
        self.children = []

    # ---- bookkeeping ----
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

    def spawn(self, argv, env=None, log=None):
        full = dict(os.environ)
        full.update(env or {})
        out = open(os.path.join(self.out, log), "a") if log else subprocess.DEVNULL
        process = subprocess.Popen(argv, env=full, stdout=out, stderr=subprocess.STDOUT)
        self.children.append(process)
        return process

    def stop(self, process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def cleanup(self):
        for process in self.children:
            self.stop(process)

    # ---- /proc ----
    @staticmethod
    def memory(pid):
        fields = {}
        for line in open(f"/proc/{pid}/status"):
            key, _, value = line.partition(":")
            if key in ("VmRSS", "RssAnon", "RssFile", "VmHWM", "Threads"):
                fields[key] = int(value.split()[0])
        for line in open(f"/proc/{pid}/smaps_rollup"):
            key, _, value = line.partition(":")
            if key in ("Pss", "Pss_Anon", "Pss_File"):
                fields[key] = int(value.split()[0])
        return fields

    @staticmethod
    def cpu(pid):
        """Run time in ns per thread, keyed `name/tid` (`comm` is cut to 15 bytes, so every
        `vanguard-proxy-N` worker reads `vanguard-proxy-`)."""
        threads = {}
        for tid in os.listdir(f"/proc/{pid}/task"):
            try:
                name = open(f"/proc/{pid}/task/{tid}/comm").read().strip()
                ns = int(open(f"/proc/{pid}/task/{tid}/schedstat").read().split()[0])
            except (FileNotFoundError, ProcessLookupError):
                continue
            threads[f"{name}/{tid}"] = ns
        return threads

    @staticmethod
    def established(port):
        """Established TCP connections whose local port is `port` (server side)."""
        count = 0
        for table in ("/proc/net/tcp", "/proc/net/tcp6"):
            for line in open(table).readlines()[1:]:
                parts = line.split()
                if parts[3] == "01" and int(parts[1].split(":")[1], 16) == port:
                    count += 1
        return count

    # ---- HTTP helpers ----
    @staticmethod
    def http(method, url, body=None, timeout=10):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(url, data=data, method=method)
        if data is not None:
            request.add_header("content-type", "application/json")
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                text = response.read()
                return response.status, (json.loads(text) if text else None)
        except urllib.error.HTTPError as error:
            return error.code, error.read().decode(errors="replace")
        except OSError as error:
            return 0, str(error)

    def status(self, path, port=PROXY, headers=()):
        request = urllib.request.Request(f"http://127.0.0.1:{port}{path}")
        for header in headers:
            name, _, value = header.partition(":")
            request.add_header(name.strip(), value.strip())
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                response.read()
                return response.status
        except urllib.error.HTTPError as error:
            return error.code
        except OSError:
            return 0

    def wait_for(self, check, seconds=60, what="condition"):
        deadline = time.time() + seconds
        while time.time() < deadline:
            if check():
                return True
            time.sleep(0.05)
        raise RuntimeError(f"timed out waiting for {what}")

    # ---- processes ----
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
        self.upstream = self.spawn([self.loadgen, "serve", "--listen", f"127.0.0.1:{UPSTREAM}",
                                    "--body-bytes", "256"], log="upstream.log")
        self.slow = self.spawn([self.loadgen, "serve", "--listen", f"127.0.0.1:{SLOW_UPSTREAM}",
                                "--body-bytes", "256", "--delay-ms", "200"], log="slow.log")
        time.sleep(0.5)

    def database(self, name):
        return f"{self.args.db}/{name}"

    def registrar(self, build, database):
        """An admin-enabled gateway of `build` that only takes registrations."""
        process = self.spawn([os.path.join(self.bins, build, "vanguard-proxy")], env={
            "DATABASE_URL": self.database(database), "RUST_LOG": "warn",
            "VANGUARD_PROXY_ADDR": f"127.0.0.1:{REGISTRAR_PROXY}",
            "VANGUARD_ADMIN_ADDR": f"127.0.0.1:{ADMIN}", "VANGUARD_PROXY_WORKERS": "1",
        }, log=f"registrar-{build}.log")
        self.wait_for(lambda: self.http("GET", f"http://127.0.0.1:{ADMIN}/healthz")[0] == 200,
                      what="registrar")
        return process

    def gateway(self, build, workers, database, tls=False, trusted=False, ready="/plain",
                port=PROXY, extra_env=None):
        """A proxy-only gateway; returns (process, startup seconds)."""
        env = {"DATABASE_URL": self.database(database), "RUST_LOG": "warn",
               "VANGUARD_PROXY_ADDR": f"127.0.0.1:{port}", "VANGUARD_ADMIN_ENABLED": "false"}
        if workers is not None:
            env["VANGUARD_PROXY_WORKERS"] = str(workers)
        if tls:
            env.update({"VANGUARD_TLS_ENABLED": "true", "VANGUARD_TLS_ADDR": f"127.0.0.1:{TLS}",
                        "VANGUARD_TLS_CERT": f"{self.certs}/tls.crt",
                        "VANGUARD_TLS_KEY": f"{self.certs}/tls.key"})
        if trusted:
            env["VANGUARD_TRUSTED_IPS"] = TRUSTED
        env.update(extra_env or {})
        started = time.time()
        process = self.spawn([os.path.join(self.bins, build, "vanguard-proxy")], env=env,
                             log=f"gateway-{build}.log")
        self.wait_for(lambda: process.poll() is None
                      and self.status(ready, port=port, headers=HEADERS) == 200,
                      what=f"gateway {build} serving {ready}")
        return process, time.time() - started

    # ---- registration ----
    def register_new(self, service, replica, url, rules, group="g"):
        status, body = self.http("PUT", f"http://127.0.0.1:{ADMIN}/services/{service}/replicas/{replica}", {
            "version": "1.0.0", "rules": rules,
            "replica": {"detect_ip": False, "url": url, "groups": [group]}})
        if status not in (200, 201):
            raise RuntimeError(f"registering {service}: {status} {body}")

    def register_base(self, service, routes, url, plugins=None):
        admin = f"http://127.0.0.1:{ADMIN}"
        status, body = self.http("PUT", f"{admin}/services/{service}", {"routes": routes})
        if status not in (200, 201):
            raise RuntimeError(f"registering {service}: {status} {body}")
        # Replica groups belong to one route each at this revision.
        groups = [group["id"] for route in body["routes"] for group in route["replica_groups"]]
        status, body = self.http("PUT", f"{admin}/services/{service}/replicas/{ulid(service)}", {
            "detect_ip": False, "url": url, "group_ids": groups})
        if status not in (200, 201):
            raise RuntimeError(f"replica of {service}: {status} {body}")
        for route, plugin in plugins or []:
            status, body = self.http("POST", f"{admin}/services/{service}/routes/{route}/plugins", plugin)
            if status not in (200, 201, 409):
                raise RuntimeError(f"plugin {plugin['name']} on {service}: {status} {body}")

    @staticmethod
    def route(name, prefix=None, plugins=None, middleware=None):
        route = {"name": name, "path_prefix": prefix or f"/{name}", "strip_path": False,
                 "listeners": ["proxy", "proxy_tls"], "replica_groups": [{"name": "g"}]}
        if plugins is not None:
            route["plugins"] = plugins
        if middleware is not None:
            route["middleware"] = middleware
        return route

    def bench_config(self, build):
        """The small configuration every phase but `routes` uses."""
        up, slow = f"http://127.0.0.1:{UPSTREAM}/", f"http://127.0.0.1:{SLOW_UPSTREAM}/"
        grpc, based = f"grpc://127.0.0.1:{UPSTREAM}/", f"http://127.0.0.1:{UPSTREAM}/base/"
        if build == "base":
            self.register_base("bench", [self.route("plain"), self.route("all")], up,
                               plugins=[("all", p) for p in PLUGINS])
            self.register_base("bench-grpc", [self.route("grpc")], grpc)
            self.register_base("bench-based", [self.route("based")], based)
            self.register_base("bench-slow", [self.route("slow")], slow)
            return None
        provider = self.spawn([os.path.join(self.bins, "new", "approve")], env={
            "VANGUARD_ADMIN_URL": f"http://127.0.0.1:{ADMIN}",
            "VANGUARD_CALLBACK_ADDR": f"127.0.0.1:{PROVIDER}", "VANGUARD_SERVICE": "bench-mw",
            "VANGUARD_REPLICA_ID": "approve", "VANGUARD_PROVIDED": "m1,m2,m3,m4"},
            log="approve.log")
        self.wait_for(lambda: self.http("GET", f"http://127.0.0.1:{ADMIN}/services/bench-mw")[0] == 200,
                      what="middleware provider registration")
        self.register_new("bench", "bench-r", up, {"routes": [
            self.route("plain"), self.route("all", plugins=PLUGINS),
            self.route("mw1", middleware=["m1"]), self.route("mw2", middleware=["m1", "m2"]),
            self.route("mw4", middleware=["m1", "m2", "m3", "m4"])]})
        self.register_new("bench-grpc", "bench-grpc-r", grpc, {"routes": [self.route("grpc")]})
        self.register_new("bench-based", "bench-based-r", based, {"routes": [self.route("based")]})
        self.register_new("bench-slow", "bench-slow-r", slow, {"routes": [self.route("slow")]})
        return provider

    def smoke(self, build, paths):
        codes = {path: self.status(path, headers=HEADERS) for path in paths}
        self.say("smoke", build, codes)
        return codes

    # ---- load ----
    def loadgen_run(self, args, seconds):
        argv = [self.loadgen] + args + ["--duration", str(seconds), "--warmup", "0"]
        for header in HEADERS:
            argv += ["--header", header]
        process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        out, _ = process.communicate()
        return out

    @staticmethod
    def parse(out):
        result = {}
        for key in ("requests", "errors", "rps"):
            match = re.search(rf"\b{key}=(\d+)", out)
            result[key] = int(match.group(1)) if match else None
        for key in ("p50", "p90", "p99"):
            match = re.search(rf"\b{key}=(\d+)", out)
            result[key] = int(match.group(1)) if match else None
        match = re.search(r"statuses (.*)", out)
        result["statuses"] = match.group(1).strip() if match else out.strip()[-200:]
        return result

    def load(self, gateway, url, connections, streams=1, http2=False, extra=(), seconds=5):
        """A 1 s warmup, then `seconds` measured; returns the parsed result with CPU."""
        args = ["--url", url, "--connections", str(connections)]
        if http2:
            args += ["--http2", "--streams", str(streams)]
        if url.startswith("https"):
            args += ["--ca", f"{self.certs}/ca.crt", "--connect", f"127.0.0.1:{TLS}"]
        args += list(extra)
        self.loadgen_run(args, 1)
        before = self.cpu(gateway.pid)
        upstream_before = sum(self.cpu(self.upstream.pid).values())
        usage_before = os.times()
        out = self.loadgen_run(args, seconds)
        usage_after = os.times()
        after = self.cpu(gateway.pid)
        upstream_after = sum(self.cpu(self.upstream.pid).values())
        result = self.parse(out)
        threads = {name: (after.get(name, 0) - before.get(name, 0)) / 1e6 for name in after}
        gateway_ms = sum(threads.values())
        result["gateway_cpu_ms"] = round(gateway_ms, 1)
        result["worker_cpu_ms"] = {k: round(v, 1) for k, v in sorted(threads.items())
                                   if k.startswith("vanguard-proxy-/")}
        result["loadgen_cpu_ms"] = round(1000 * ((usage_after.children_user - usage_before.children_user)
                                                + (usage_after.children_system - usage_before.children_system)), 1)
        result["upstream_cpu_ms"] = round((upstream_after - upstream_before) / 1e6, 1)
        result["cpu_us_per_request"] = (round(1000 * gateway_ms / result["requests"], 2)
                                        if result["requests"] else None)
        return result

    # ---- phases ----
    def prepare_bench(self):
        """Registers the small configuration in each build's database once."""
        marker = os.path.join(self.out, "bench-registered")
        if os.path.exists(marker):
            return
        for build in ("base", "new"):
            registrar = self.registrar(build, DATABASES[build])
            provider = self.bench_config(build)
            time.sleep(1.5)
            if provider:
                self.stop(provider)
            self.stop(registrar)
        open(marker, "w").write("ok\n")

    def with_provider(self):
        """The middleware provider runs (registered with the `new` registrar) for `new` builds."""
        registrar = self.registrar("new", DATABASES["new"])
        provider = self.bench_config("new")
        return registrar, provider

    def phase_smoke(self):
        """Every path answers as expected on every build before anything is measured."""
        registrar, provider = self.with_provider()
        try:
            for build in ("base", "new", "new-s"):
                gateway, startup = self.gateway(build, 1, DATABASES[build], tls=True)
                paths = ["/plain", "/grpc", "/nomatch", "/all", "/based", "/slow"]
                if build != "base":
                    paths += ["/mw1", "/mw2", "/mw4"]
                codes = self.smoke(build, paths)
                https = self.parse(self.loadgen_run(
                    ["--url", f"https://gateway.test:{TLS}/plain", "--connections", "1",
                     "--ca", f"{self.certs}/ca.crt", "--connect", f"127.0.0.1:{TLS}"], 1))
                grpc = self.parse(self.loadgen_run(
                    ["--url", f"http://127.0.0.1:{PROXY}/grpc", "--http2", "--connections", "1"], 1))
                self.record(phase="smoke", build=build, codes=codes, startup_s=round(startup, 3),
                            https=https["statuses"], h2c_grpc=grpc["statuses"])
                self.say("smoke", build, "https", https["statuses"], "h2c", grpc["statuses"])
                self.stop(gateway)
        finally:
            self.stop(provider)
            self.stop(registrar)

    def phase_idle(self):
        """Idle RSS/PSS at ready and 3 s after a short load that reaches every worker."""
        for round_ in range(1, self.args.rounds + 1):
            for workers in (1, 2, 4, 8, 16, 32):
                for build in order(("base", "new"), round_ + workers):
                    gateway, startup = self.gateway(build, workers, DATABASES[build],
                                                    trusted=build == "new")
                    time.sleep(3)
                    ready = self.memory(gateway.pid)
                    # 128 connections: every worker accepts some (the budget is divided).
                    self.loadgen_run(["--url", f"http://127.0.0.1:{PROXY}/plain",
                                      "--connections", "128"], 2)
                    time.sleep(1)
                    drain_1s = self.memory(gateway.pid)
                    time.sleep(2)
                    warm = self.memory(gateway.pid)
                    self.record(phase="idle", round=round_, build=build, workers=workers,
                                startup_s=round(startup, 3), ready=ready, drain_1s=drain_1s,
                                warm=warm)
                    self.say("idle", round_, build, workers, "ready", ready["VmRSS"],
                             "drain+1s", drain_1s["VmRSS"], "warm", warm["VmRSS"], "pss", warm["Pss"])
                    self.stop(gateway)

    def phase_routes(self):
        """Idle memory and startup with 100, 1,000 and 10,000 services (one route and one
        replica each), at 1 and 4 workers."""
        registered = {"base": 0, "new": 0}
        for size in (100, 1000, 10000):
            for build in ("base", "new"):
                registrar = self.registrar(build, ROUTE_DATABASES[build])
                started = time.time()

                def one(index, build=build):
                    service = f"r{index:05d}"
                    route = self.route(service)
                    if build == "base":
                        self.register_base(service, [route], f"http://127.0.0.1:{UPSTREAM}/")
                    else:
                        self.register_new(service, f"{service}-r", f"http://127.0.0.1:{UPSTREAM}/",
                                          {"routes": [route]})

                with ThreadPoolExecutor(8) as pool:
                    list(pool.map(one, range(registered[build] + 1, size + 1)))
                self.say("registered", build, size, f"in {time.time() - started:.1f} s")
                registered[build] = size
                self.stop(registrar)
            last = f"/r{size:05d}"
            for round_ in range(1, self.args.rounds + 1):
                for workers in (1, 4):
                    for build in order(("base", "new"), round_ + workers):
                        gateway, startup = self.gateway(build, workers, ROUTE_DATABASES[build],
                                                        ready=last)
                        time.sleep(3)
                        ready = self.memory(gateway.pid)
                        self.loadgen_run(["--url", f"http://127.0.0.1:{PROXY}{last}",
                                          "--connections", "128"], 2)
                        time.sleep(3)
                        warm = self.memory(gateway.pid)
                        self.record(phase="routes", round=round_, build=build, workers=workers,
                                    routes=size, startup_s=round(startup, 3), ready=ready, warm=warm)
                        self.say("routes", size, round_, build, workers, f"startup {startup:.2f}s",
                                 "ready", ready["VmRSS"], "warm", warm["VmRSS"], "pss", warm["Pss"])
                        self.stop(gateway)

    def over_budget(self, count=200):
        """Opens `count` HTTP/1.1 connections at once and sends a request on each; returns
        how many were answered within 2 s."""
        import selectors
        selector = selectors.DefaultSelector()
        sockets = []
        for _ in range(count):
            s = socket.create_connection(("127.0.0.1", PROXY))
            s.sendall(b"GET /plain HTTP/1.1\r\nhost: bench\r\n\r\n")
            s.setblocking(False)
            selector.register(s, selectors.EVENT_READ)
            sockets.append(s)
        answered, deadline = set(), time.time() + 2
        while len(answered) < count and time.time() < deadline:
            for key, _ in selector.select(timeout=0.1):
                if key.fileobj.recv(65536):
                    answered.add(key.fileobj)
                    selector.unregister(key.fileobj)
        for s in sockets:
            s.close()
        return len(answered)

    def phase_connections(self):
        """Gateway memory with 32, 64 and 128 idle keep-alive client connections, each after
        one request: HTTP/1.1, h2c and HTTPS (HTTP/1.1), one worker."""
        kinds = {"h1": (f"http://127.0.0.1:{PROXY}/plain", []),
                 "h2c": (f"http://127.0.0.1:{PROXY}/plain", ["--http2"]),
                 "https": (f"https://gateway.test:{TLS}/plain",
                           ["--ca", f"{self.certs}/ca.crt", "--connect", f"127.0.0.1:{TLS}"])}
        for round_ in range(1, self.args.rounds + 1):
            for build in order(("base", "new"), round_):
                for kind, (url, extra) in kinds.items():
                    gateway, _ = self.gateway(build, 1, DATABASES[build], tls=True)
                    self.loadgen_run(["--url", url, "--connections", "32"] + extra, 1)
                    time.sleep(3)
                    samples = {0: self.memory(gateway.pid)}
                    held = {}
                    port = TLS if kind == "https" else PROXY
                    for count in (32, 64, 128):
                        argv = [self.loadgen, "--url", url, "--connections", str(count),
                                "--hold", "6"] + extra
                        holder = subprocess.Popen(argv, stdout=subprocess.PIPE, text=True)
                        line = holder.stdout.readline()
                        time.sleep(1)
                        samples[count] = self.memory(gateway.pid)
                        held[count] = {"loadgen": line.strip(), "established": self.established(port)}
                        holder.wait()
                        time.sleep(3)
                    self.record(phase="connections", round=round_, build=build, kind=kind,
                                samples=samples, held=held)
                    self.say("connections", round_, build, kind,
                             {n: s["VmRSS"] for n, s in samples.items()},
                             {n: h["established"] for n, h in held.items()})
                    if kind == "h1" and round_ == 1:
                        answered = self.over_budget()
                        self.record(phase="connection_budget", build=build, opened=200,
                                    answered_within_2s=answered)
                        self.say("budget", build, "answered", answered, "of 200")
                    self.stop(gateway)

    def phase_instances(self):
        """Proportional set size per instance when 1, 2 or 4 one-worker gateways run from the
        same binary on one kernel: file-backed pages (the binary) are shared between them."""
        for round_ in range(1, self.args.rounds + 1):
            for count in (1, 2, 4):
                for build in order(("base", "new"), round_ + count):
                    gateways = [self.gateway(build, 1, DATABASES[build], trusted=build == "new",
                                             port=PROXY + 10 * index)[0] for index in range(count)]
                    for index in range(count):
                        self.loadgen_run(["--url", f"http://127.0.0.1:{PROXY + 10 * index}/plain",
                                          "--connections", "32"], 1)
                    time.sleep(3)
                    samples = [self.memory(g.pid) for g in gateways]
                    self.record(phase="instances", round=round_, build=build, instances=count,
                                samples=samples)
                    self.say("instances", round_, build, count, "Pss", [m["Pss"] for m in samples],
                             "Pss_File", [m["Pss_File"] for m in samples],
                             "VmRSS", [m["VmRSS"] for m in samples])
                    for g in gateways:
                        self.stop(g)

    def burst(self, build, workers, extra_env=None):
        """Runs the 2026-12-15 burst against a fresh gateway; returns (samples, runs)."""
        gateway, _ = self.gateway(build, workers, DATABASES[build], trusted=build == "new",
                                  extra_env=extra_env)
        time.sleep(3)
        samples = {"ready": self.memory(gateway.pid)}
        runs = {}
        for name, args in (
                ("h1", ["--url", f"http://127.0.0.1:{PROXY}/plain", "--connections", "32"]),
                ("h2c", ["--url", f"http://127.0.0.1:{PROXY}/grpc", "--http2",
                         "--connections", "4", "--streams", "8"]),
                ("slow", ["--url", f"http://127.0.0.1:{PROXY}/slow", "--connections", "128"])):
            runs[name] = self.parse(self.loadgen_run(args, 5))
            samples[f"after_{name}"] = self.memory(gateway.pid)
        for wait, label in ((1, "drain_1s"), (2, "drain_3s"), (5, "drain_8s")):
            time.sleep(wait)
            samples[label] = self.memory(gateway.pid)
        self.stop(gateway)
        return samples, runs

    def phase_burst(self):
        """The 2026-12-15 burst at 1 and 4 workers: peak and 1 s after drain."""
        for round_ in range(1, self.args.rounds + 1):
            for workers in (1, 4):
                for build in order(("base", "new"), round_ + workers):
                    samples, runs = self.burst(build, workers)
                    self.record(phase="burst", round=round_, build=build, workers=workers,
                                samples=samples, runs=runs)
                    self.say("burst", round_, build, workers, "ready", samples["ready"]["VmRSS"],
                             "peak", samples["drain_8s"]["VmHWM"], "drain+1s",
                             samples["drain_1s"]["VmRSS"], "drain+8s", samples["drain_8s"]["VmRSS"],
                             {k: (v["rps"], v["errors"]) for k, v in runs.items()})

    def phase_decay(self):
        """The burst on `new`, one worker, with jemalloc's page decay as built (Hero's `lean`:
        1,000 ms) and overridden at run time through `_RJEM_MALLOC_CONF`."""
        settings = {"lean": None, "decay0": {"_RJEM_MALLOC_CONF": "dirty_decay_ms:0,muzzy_decay_ms:0"},
                    "decay250": {"_RJEM_MALLOC_CONF": "dirty_decay_ms:250,muzzy_decay_ms:0"}}
        for round_ in range(1, self.args.rounds + 1):
            for name in order(tuple(settings), round_):
                samples, runs = self.burst("new", 1, settings[name])
                self.record(phase="decay", round=round_, build="new", setting=name,
                            samples=samples, runs=runs)
                self.say("decay", round_, name, "ready", samples["ready"]["VmRSS"], "peak",
                         samples["drain_8s"]["VmHWM"], "drain+1s", samples["drain_1s"]["VmRSS"],
                         "drain+8s", samples["drain_8s"]["VmRSS"],
                         {k: (v["rps"], v["errors"]) for k, v in runs.items()})

    def phase_paths(self):
        """CPU per request, throughput and latency per path, one worker."""
        p = f"http://127.0.0.1:{PROXY}"
        common = [("plain", f"{p}/plain", False), ("grpc", f"{p}/grpc", True),
                  ("https", f"https://gateway.test:{TLS}/plain", False),
                  ("404", f"{p}/nomatch", False), ("plugins7", f"{p}/all", False),
                  ("basepath", f"{p}/based", False)]
        xff = [("xff1", f"{p}/plain", False, XFF_1), ("xff16", f"{p}/plain", False, XFF_16)]
        middleware = [(f"mw{n}", f"{p}/mw{n}", False) for n in (1, 2, 4)]
        plans = {
            "base": [(c + (None,)) for c in common] + xff,
            "new": [(c + (None,)) for c in common] + [(m + (None,)) for m in middleware],
            "new-trusted": xff,
            "new-s": [("plain", f"{p}/plain", False, None), ("mw4", f"{p}/mw4", False, None)],
        }
        registrar, provider = self.with_provider()
        try:
            for round_ in range(1, self.args.rounds + 1):
                for plan in order(tuple(plans), round_):
                    build = "new" if plan == "new-trusted" else plan
                    gateway, _ = self.gateway(build, 1, DATABASES[build], tls=True,
                                              trusted=plan == "new-trusted")
                    for name, url, http2, header in plans[plan]:
                        extra = ["--header", f"x-forwarded-for: {header}"] if header else []
                        shapes = [("c1", 1, 1)] + ([("c4x8", 4, 8)] if http2 else [("c32", 32, 1)])
                        for shape, connections, streams in shapes:
                            result = self.load(gateway, url, connections, streams, http2, extra)
                            self.record(phase="paths", round=round_, build=plan, path=name,
                                        shape=shape, **result)
                            self.say("path", round_, plan, name, shape, "rps", result["rps"],
                                     "cpu_us", result["cpu_us_per_request"], "p50", result["p50"],
                                     "p99", result["p99"], "err", result["errors"], result["statuses"])
                    self.record(phase="paths_memory", round=round_, build=plan,
                                memory=self.memory(gateway.pid))
                    self.stop(gateway)
        finally:
            self.stop(provider)
            self.stop(registrar)

    def phase_scaling(self):
        """Plain HTTP/1.1 (64 connections) and h2c (16 x 8 streams) at 1, 2, 4 and 8 workers."""
        p = f"http://127.0.0.1:{PROXY}"
        for round_ in range(1, self.args.rounds + 1):
            for workers in (1, 2, 4, 8):
                for build in order(tuple(self.args.builds.split(",")), round_ + workers):
                    gateway, _ = self.gateway(build, workers, DATABASES[build])
                    for name, url, connections, streams, http2 in (
                            ("h1", f"{p}/plain", 64, 1, False), ("h2c", f"{p}/grpc", 16, 8, True)):
                        result = self.load(gateway, url, connections, streams, http2)
                        self.record(phase="scaling", round=round_, build=build, workers=workers,
                                    protocol=name, **result)
                        self.say("scale", round_, build, workers, name, "rps", result["rps"],
                                 "cpu_us", result["cpu_us_per_request"], "p50", result["p50"],
                                 "p99", result["p99"], "loadgen_ms", result["loadgen_cpu_ms"],
                                 "upstream_ms", result["upstream_cpu_ms"],
                                 "workers_ms", list(result["worker_cpu_ms"].values()))
                    self.stop(gateway)


def order(items, seed):
    """Rotates `items` so each round starts with a different build."""
    shift = seed % len(items)
    return items[shift:] + items[:shift]


def ulid(service):
    """A valid, stable ULID per service name (Crockford base32, 26 characters)."""
    alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
    number = int.from_bytes(service.encode()[-11:].rjust(11, b"\0"), "big")
    digits = ""
    for _ in range(17):
        digits = alphabet[number % 32] + digits
        number //= 32
    return "01JBENCH0" + digits


# ---- summary ----
def spread(values, digits=0):
    """`median (min-max)` of the values."""
    values = [v for v in values if v is not None]
    if not values:
        return "-"
    fmt = lambda v: f"{v:,.{digits}f}"
    if len(values) == 1:
        return fmt(values[0])
    return f"{fmt(statistics.median(values))} ({fmt(min(values))}-{fmt(max(values))})"


def slope(points):
    """Least-squares slope of (x, y) points."""
    n = len(points)
    mx = sum(x for x, _ in points) / n
    my = sum(y for _, y in points) / n
    den = sum((x - mx) ** 2 for x, _ in points)
    return sum((x - mx) * (y - my) for x, y in points) / den if den else float("nan")


def summarize(paths):
    """COST_EXCLUDE="start-end,..." (Unix seconds) drops measurements that ended in a window
    when something else was known to load the host."""
    windows = [tuple(float(t) for t in w.split("-"))
               for w in os.environ.get("COST_EXCLUDE", "").split(",") if w]
    rows = []
    for path in paths:
        for line in open(os.path.join(path, "results.jsonl")):
            row = json.loads(line)
            if any(start <= row["at"] <= end for start, end in windows):
                continue
            rows.append(row)
    pick = lambda phase, **keys: [r for r in rows if r.get("phase") == phase
                                   and all(r.get(k) == v for k, v in keys.items())]
    builds = ("base", "new")
    if pick("idle"):
        print("## idle (KB): ready VmRSS | ready Pss | drain+1s VmRSS | warm VmRSS | warm Pss | warm RssAnon | startup s")
        for build in builds:
            for workers in sorted({r["workers"] for r in pick("idle", build=build)}):
                rs = pick("idle", build=build, workers=workers)
                print(build, workers, "|", spread([r["ready"]["VmRSS"] for r in rs]), "|",
                      spread([r["ready"]["Pss"] for r in rs]), "|",
                      spread([r["drain_1s"]["VmRSS"] for r in rs]), "|",
                      spread([r["warm"]["VmRSS"] for r in rs]), "|",
                      spread([r["warm"]["Pss"] for r in rs]), "|",
                      spread([r["warm"]["RssAnon"] for r in rs]), "|",
                      spread([r["startup_s"] for r in rs], 2))
            for sample in ("ready", "drain_1s", "warm"):
                for upto in (8, 32):
                    points = [(r["workers"], r[sample]["VmRSS"]) for r in pick("idle", build=build)
                              if r["workers"] <= upto]
                    pss = [(r["workers"], r[sample]["Pss"]) for r in pick("idle", build=build)
                           if r["workers"] <= upto]
                    print(f"  {build} per-worker slope {sample} 1-{upto}: VmRSS {slope(points):.0f} KB, Pss {slope(pss):.0f} KB")
    if pick("instances"):
        print("## instances (KB per instance, warm): Pss | Pss_Anon | Pss_File | VmRSS")
        for build in builds:
            for count in (1, 2, 4):
                ms = [m for r in pick("instances", build=build, instances=count) for m in r["samples"]]
                print(build, count, "|", " | ".join(spread([m[k] for m in ms])
                                                    for k in ("Pss", "Pss_Anon", "Pss_File", "VmRSS")))
    if pick("routes"):
        print("## routes (KB): ready VmRSS | warm VmRSS | warm Pss | warm RssAnon | startup s")
        for build in builds:
            for workers in (1, 4):
                for size in (100, 1000, 10000):
                    rs = pick("routes", build=build, workers=workers, routes=size)
                    print(build, workers, size, "|", spread([r["ready"]["VmRSS"] for r in rs]), "|",
                          spread([r["warm"]["VmRSS"] for r in rs]), "|",
                          spread([r["warm"]["Pss"] for r in rs]), "|",
                          spread([r["warm"]["RssAnon"] for r in rs]), "|",
                          spread([r["startup_s"] for r in rs], 2))
                points = [(r["routes"], r["warm"]["RssAnon"]) for r in pick("routes", build=build, workers=workers)]
                print(f"  {build} w{workers} per-route slope (RssAnon, warm): {1024 * slope(points):.0f} bytes")
    if pick("connections"):
        print("## connections (KB VmRSS at 0/32/64/128 held) and per-connection slope")
        for build in builds:
            for kind in ("h1", "h2c", "https"):
                rs = pick("connections", build=build, kind=kind)
                cells = [spread([r["samples"][str(n)]["VmRSS"] for r in rs]) for n in (0, 32, 64, 128)]
                slopes = [slope([(n, r["samples"][str(n)]["VmRSS"]) for n in (0, 32, 64, 128)]) for r in rs]
                anon = [slope([(n, r["samples"][str(n)]["RssAnon"]) for n in (0, 32, 64, 128)]) for r in rs]
                held = [r["held"][str(128)]["established"] for r in rs]
                print(build, kind, "|", " | ".join(cells), "| KB/conn VmRSS", spread(slopes, 1),
                      "RssAnon", spread(anon, 1), "| established@128", held)
        for r in pick("connection_budget"):
            print("budget", r["build"], r["answered_within_2s"], "of", r["opened"])
    if pick("burst"):
        print("## burst (KB): ready | peak VmHWM | drain+1s | drain+3s | drain+8s | Pss drain+1s | rps h1/h2c/slow")
        for build in builds:
            for workers in (1, 4):
                rs = pick("burst", build=build, workers=workers)
                print(build, workers, "|", spread([r["samples"]["ready"]["VmRSS"] for r in rs]), "|",
                      spread([r["samples"]["drain_8s"]["VmHWM"] for r in rs]), "|",
                      spread([r["samples"]["drain_1s"]["VmRSS"] for r in rs]), "|",
                      spread([r["samples"]["drain_3s"]["VmRSS"] for r in rs]), "|",
                      spread([r["samples"]["drain_8s"]["VmRSS"] for r in rs]), "|",
                      spread([r["samples"]["drain_1s"]["Pss"] for r in rs]), "|",
                      " / ".join(spread([r["runs"][k]["rps"] for r in rs]) for k in ("h1", "h2c", "slow")),
                      "errors", sum(r["runs"][k]["errors"] or 0 for r in rs for k in r["runs"]))
    if pick("decay"):
        print("## decay (KB, new, 1 worker): ready | peak | drain+1s | drain+3s | drain+8s | rps h1/h2c/slow")
        for setting in ("lean", "decay250", "decay0"):
            rs = pick("decay", setting=setting)
            print(setting, "|", " | ".join(spread([r["samples"][k]["VmRSS" if k != "peak" else "VmHWM"]
                                                   for r in rs]) for k in ("ready",)), "|",
                  spread([r["samples"]["drain_8s"]["VmHWM"] for r in rs]), "|",
                  " | ".join(spread([r["samples"][k]["VmRSS"] for r in rs])
                             for k in ("drain_1s", "drain_3s", "drain_8s")), "|",
                  " / ".join(spread([r["runs"][k]["rps"] for r in rs]) for k in ("h1", "h2c", "slow")))
    if pick("paths"):
        print("## paths: rps | cpu us/request | p50 | p99 | errors")
        for path in ("plain", "grpc", "https", "404", "plugins7", "basepath", "mw1", "mw2", "mw4", "xff1", "xff16"):
            for shape in ("c1", "c32", "c4x8"):
                for build in ("base", "new", "new-trusted", "new-s"):
                    rs = pick("paths", build=build, path=path, shape=shape)
                    if rs:
                        print(path, shape, build, "|", spread([r["rps"] for r in rs]), "|",
                              spread([r["cpu_us_per_request"] for r in rs], 2), "|",
                              spread([r["p50"] for r in rs]), "|", spread([r["p99"] for r in rs]), "|",
                              sum(r["errors"] or 0 for r in rs), [r["statuses"] for r in rs][:1])
    if pick("scaling"):
        print("## scaling: rps | cpu us/request | p50 | p99 | loadgen cpu share | worker cpu ms (median round)")
        for protocol in ("h1", "h2c"):
            for build in sorted({r["build"] for r in pick("scaling")}):
                for workers in (1, 2, 4, 8):
                    rs = pick("scaling", build=build, workers=workers, protocol=protocol)
                    if not rs:
                        continue
                    total = [(r["gateway_cpu_ms"] + r["loadgen_cpu_ms"] + r["upstream_cpu_ms"]) / 5000 for r in rs]
                    mid = sorted(rs, key=lambda r: r["rps"])[len(rs) // 2]
                    print(protocol, build, workers, "|", spread([r["rps"] for r in rs]), "|",
                          spread([r["cpu_us_per_request"] for r in rs], 2), "|",
                          spread([r["p50"] for r in rs]), "|", spread([r["p99"] for r in rs]), "|",
                          "loadgen", spread([r["loadgen_cpu_ms"] / 5000 for r in rs], 2), "cores; gateway",
                          spread([r["gateway_cpu_ms"] / 5000 for r in rs], 2), "; upstream",
                          spread([r["upstream_cpu_ms"] / 5000 for r in rs], 2), "; all", spread(total, 2),
                          "|", list(mid["worker_cpu_ms"].values()))


def main():
    if sys.argv[1:2] == ["summarize"]:
        summarize(sys.argv[2:])
        return
    parser = argparse.ArgumentParser()
    parser.add_argument("--bins", required=True)
    parser.add_argument("--db", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--rounds", type=int, default=3)
    # `scaling` only: the builds to compare (an `arc` directory holds a scratch experiment
    # on `new`'s database).
    parser.add_argument("--builds", default="base,new")
    parser.add_argument("phases", nargs="+")
    args = parser.parse_args()
    os.makedirs(args.out, exist_ok=True)
    run = Run(args)
    try:
        run.certificates()
        run.upstreams()
        run.say("start", time.strftime("%Y-%m-%dT%H:%M:%S"), "cpus", os.cpu_count(),
                "phases", args.phases)
        run.prepare_bench()
        for phase in args.phases:
            run.say("phase", phase, time.strftime("%H:%M:%S"))
            run.record(phase="marker", name=phase)
            getattr(run, f"phase_{phase}")()
        run.say("done", time.strftime("%H:%M:%S"))
    finally:
        run.cleanup()


if __name__ == "__main__":
    main()

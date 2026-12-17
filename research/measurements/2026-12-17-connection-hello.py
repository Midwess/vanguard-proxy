"""Connection hello against per-request signing: CPU per request, new upstream connections
(hellos) per second under steady and bursty load, CPU per new connection, and memory.

Runs inside Linux, like `2026-12-17-cost-budget.py`, whose `Run` class it reuses (loaded
from the file next to this one). Two builds, each in BINS/<build>/ with `vanguard-proxy`,
`migrate` and the SDK's `approve` example of the same revision:

- `head`: `1dfbe19`, every request and callback signed with `Vanguard-Signature`;
- `hello`: the connection hello (signed once per new upstream connection) and plain
  `vanguard-*` headers. BINS/hello/ also holds `vanguard-loadgen`, whose `serve` skips a
  PROXY v2 header and prints `accepted=N hellos=M` every second;
- `presign` (optional, `--builds presign,hello`): `46a5c10`, the commit before
  gateway signing, whose `approve` example neither registers nor verifies; the script
  registers its provider.

Each build has its own database (hello_head, hello_hello, hello_presign), created empty;
the `migrate` phase migrates them. Usage:

  python3 -I 2026-12-17-connection-hello.py --bins BINS --db postgres://u:p@host:port \\
      --out OUT [--rounds 3] PHASE...
  python3 -I 2026-12-17-connection-hello.py summarize OUT...

PHASE is one or more of: migrate paths close connrate memory.
"""
import argparse
import importlib.util
import json
import os
import re
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "cost_budget", os.path.join(HERE, "2026-12-17-cost-budget.py"))
cost = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cost)

PROXY, TLS, ADMIN, PROVIDER = cost.PROXY, cost.TLS, cost.ADMIN, cost.PROVIDER
UPSTREAM, SLOW_UPSTREAM, CLOSING_UPSTREAM = cost.UPSTREAM, cost.SLOW_UPSTREAM, 19002
BUILDS = ("head", "hello")
DATABASES = {"head": "hello_head", "hello": "hello_hello", "presign": "hello_presign"}


class HelloRun(cost.Run):
    def __init__(self, args):
        super().__init__(args)
        self.loadgen = os.path.join(self.bins, "hello", "vanguard-loadgen")
        global BUILDS
        BUILDS = tuple(args.builds.split(","))

    def upstreams(self):
        super().upstreams()
        self.closing = self.spawn([self.loadgen, "serve", "--listen", f"127.0.0.1:{CLOSING_UPSTREAM}",
                                   "--body-bytes", "256", "--close"], log="closing.log")
        time.sleep(0.3)

    @staticmethod
    def counters(log):
        """The last `accepted=N hellos=M` an upstream printed."""
        found = (0, 0)
        for line in open(log):
            match = re.match(r"accepted=(\d+) hellos=(\d+)", line)
            if match:
                found = (int(match.group(1)), int(match.group(2)))
        return found

    def upstream_counters(self, log="upstream.log"):
        # The upstream prints at most once a second.
        time.sleep(1.1)
        return self.counters(os.path.join(self.out, log))

    def provider(self, build):
        """The build's own middleware provider, registered with the build's registrar."""
        registrar = self.registrar(build, DATABASES[build])
        provider = self.spawn([os.path.join(self.bins, build, "approve")], env={
            "VANGUARD_ADMIN_URL": f"http://127.0.0.1:{ADMIN}",
            "VANGUARD_CALLBACK_ADDR": f"127.0.0.1:{PROVIDER}", "VANGUARD_SERVICE": "bench-mw",
            "VANGUARD_REPLICA_ID": "approve", "VANGUARD_PROVIDED": "m1"},
            log=f"approve-{build}.log")
        if build == "presign":
            # This revision's example serves `approve` and registers nothing.
            self.register_new("bench-mw", "approve", f"http://127.0.0.1:{PROVIDER}/", {
                "provided_middleware": [{"name": "approve", "path": "/_vanguard/middleware/approve",
                                         "replica_groups": [{"name": "g", "priority": 0}]}]})
        self.wait_for(lambda: self.http("GET", f"http://127.0.0.1:{ADMIN}/services/bench-mw")[0] == 200,
                      what="middleware provider registration")
        return registrar, provider

    def prepare_bench(self):
        marker = os.path.join(self.out, self.args.marker)
        if os.path.exists(marker) or "migrate" in self.args.phases:
            return
        up = f"http://127.0.0.1:{UPSTREAM}/"
        for build in BUILDS:
            registrar, provider = self.provider(build)
            chain = ["approve"] if build == "presign" else ["m1"]
            self.register_new("bench", "bench-r", up, {"routes": [
                self.route("plain"), self.route("mw1", middleware=chain)]})
            self.register_new("bench-grpc", "bench-grpc-r", f"grpc://127.0.0.1:{UPSTREAM}/",
                              {"routes": [self.route("grpc")]})
            self.register_new("bench-slow", "bench-slow-r", f"http://127.0.0.1:{SLOW_UPSTREAM}/",
                              {"routes": [self.route("slow")]})
            self.register_new("bench-close", "bench-close-r", f"http://127.0.0.1:{CLOSING_UPSTREAM}/",
                              {"routes": [self.route("close")]})
            time.sleep(1.5)
            self.stop(provider)
            self.stop(registrar)
        open(marker, "w").write("ok\n")

    # ---- phases ----
    def phase_migrate(self):
        for build in BUILDS:
            out = subprocess.run([os.path.join(self.bins, build, "migrate"), "up"],
                                 env=dict(os.environ, DATABASE_URL=self.database(DATABASES[build])),
                                 capture_output=True, text=True)
            self.say("migrate", build, out.returncode, out.stdout[-300:], out.stderr[-300:])

    def phase_paths(self):
        """CPU per request, throughput and latency, one worker, each build with its own
        middleware provider; the upstream's new connections during each measured run."""
        p = f"http://127.0.0.1:{PROXY}"
        plan = [("plain", f"{p}/plain", False), ("grpc", f"{p}/grpc", True),
                ("https", f"https://gateway.test:{TLS}/plain", False),
                ("404", f"{p}/nomatch", False), ("mw1", f"{p}/mw1", False)]
        for round_ in range(1, self.args.rounds + 1):
            for build in cost.order(BUILDS, round_):
                registrar, provider = self.provider(build)
                try:
                    gateway, _ = self.gateway(build, 1, DATABASES[build], tls=True)
                    for name, url, http2 in plan:
                        shapes = [("c1", 1, 1)] + ([("c4x8", 4, 8)] if http2 else [("c32", 32, 1)])
                        for shape, connections, streams in shapes:
                            before = self.upstream_counters()
                            result = self.load(gateway, url, connections, streams, http2)
                            after = self.upstream_counters()
                            result["upstream_accepted"] = after[0] - before[0]
                            result["upstream_hellos"] = after[1] - before[1]
                            self.record(phase="paths", round=round_, build=build, path=name,
                                        shape=shape, **result)
                            self.say("path", round_, build, name, shape, "rps", result["rps"],
                                     "cpu_us", result["cpu_us_per_request"], "p50", result["p50"],
                                     "p99", result["p99"], "err", result["errors"],
                                     "accepted", result["upstream_accepted"], result["statuses"])
                    self.record(phase="paths_memory", round=round_, build=build,
                                memory=self.memory(gateway.pid))
                    self.stop(gateway)
                finally:
                    self.stop(provider)
                    self.stop(registrar)

    def phase_close(self):
        """Every request on a new upstream connection (the upstream answers `Connection:
        close`): the CPU a new connection costs each build, hello included."""
        url = f"http://127.0.0.1:{PROXY}/close"
        for round_ in range(1, self.args.rounds + 1):
            for build in cost.order(BUILDS, round_):
                gateway, _ = self.gateway(build, 1, DATABASES[build])
                for shape, connections in (("c1", 1), ("c32", 32)):
                    before = self.upstream_counters("closing.log")
                    result = self.load(gateway, url, connections)
                    after = self.upstream_counters("closing.log")
                    result["upstream_accepted"] = after[0] - before[0]
                    result["upstream_hellos"] = after[1] - before[1]
                    self.record(phase="close", round=round_, build=build, shape=shape, **result)
                    self.say("close", round_, build, shape, "rps", result["rps"], "cpu_us",
                             result["cpu_us_per_request"], "accepted", result["upstream_accepted"],
                             "hellos", result["upstream_hellos"], "err", result["errors"])
                self.stop(gateway)

    def phase_connrate(self):
        """New upstream connections per second: steady load, bursts with idle gaps longer
        and shorter than the pool's 500 ms idle timeout, and more concurrent requests than
        the 64 idle connections an origin keeps."""
        p = f"http://127.0.0.1:{PROXY}"
        for round_ in range(1, self.args.rounds + 1):
            for build in cost.order(BUILDS, round_):
                gateway, _ = self.gateway(build, 1, DATABASES[build])
                cases = []
                # Steady: 5 s of keep-alive load after a 1 s warmup.
                for name, args in (("steady-h1-c32", ["--url", f"{p}/plain", "--connections", "32"]),
                                   ("steady-h2c-4x8", ["--url", f"{p}/grpc", "--http2",
                                                       "--connections", "4", "--streams", "8"]),
                                   ("steady-slow-c128", ["--url", f"{p}/slow", "--connections", "128"])):
                    log = "slow.log" if "slow" in name else "upstream.log"
                    self.loadgen_run(args, 1)
                    before = self.upstream_counters(log)
                    out = self.parse(self.loadgen_run(args, 5))
                    after = self.upstream_counters(log)
                    cases.append((name, 5, out, after[0] - before[0], after[1] - before[1]))
                # Bursts: 0.5 s of 64 connections, then idle; five cycles.
                for gap in (1.5, 0.3):
                    name = f"burst-h1-c64-gap{int(gap * 1000)}ms"
                    args = ["--url", f"{p}/plain", "--connections", "64"]
                    self.loadgen_run(args, 1)
                    time.sleep(gap)
                    before = self.upstream_counters()
                    # `upstream_counters` sleeps 1.1 s; the gap before the first burst is that.
                    started = time.time()
                    total = {"requests": 0, "errors": 0}
                    for _ in range(5):
                        result = self.parse(self.loadgen_run(args, 0.5))
                        total["requests"] += result["requests"] or 0
                        total["errors"] += result["errors"] or 0
                        time.sleep(gap)
                    elapsed = time.time() - started
                    after = self.upstream_counters()
                    cases.append((name, elapsed, total, after[0] - before[0], after[1] - before[1]))
                for name, seconds, result, accepted, hellos in cases:
                    self.record(phase="connrate", round=round_, build=build, case=name,
                                seconds=round(seconds, 2), requests=result["requests"],
                                errors=result["errors"], accepted=accepted, hellos=hellos)
                    self.say("connrate", round_, build, name, "requests", result["requests"],
                             "accepted", accepted, "hellos", hellos, "in", round(seconds, 1), "s")
                self.stop(gateway)

    def phase_memory(self):
        """The 2026-12-15 burst at 1 and 4 workers (no TLS): ready, peak, after drain."""
        for round_ in range(1, self.args.rounds + 1):
            for workers in (1, 4):
                for build in cost.order(BUILDS, round_ + workers):
                    samples, runs = self.burst(build, workers)
                    self.record(phase="memory", round=round_, build=build, workers=workers,
                                samples=samples, runs=runs)
                    self.say("memory", round_, build, workers, "ready", samples["ready"]["VmRSS"],
                             "peak", samples["drain_8s"]["VmHWM"], "drain+1s",
                             samples["drain_1s"]["VmRSS"], "drain+8s", samples["drain_8s"]["VmRSS"],
                             {k: (v["rps"], v["errors"]) for k, v in runs.items()})

    def burst(self, build, workers, extra_env=None):
        gateway, _ = self.gateway(build, workers, DATABASES[build], extra_env=extra_env)
        time.sleep(3)
        samples = {"ready": self.memory(gateway.pid)}
        runs = {}
        p = f"http://127.0.0.1:{PROXY}"
        for name, args in (("h1", ["--url", f"{p}/plain", "--connections", "32"]),
                           ("h2c", ["--url", f"{p}/grpc", "--http2", "--connections", "4", "--streams", "8"]),
                           ("slow", ["--url", f"{p}/slow", "--connections", "128"])):
            runs[name] = self.parse(self.loadgen_run(args, 5))
            samples[f"after_{name}"] = self.memory(gateway.pid)
        for wait, label in ((1, "drain_1s"), (2, "drain_3s"), (5, "drain_8s")):
            time.sleep(wait)
            samples[label] = self.memory(gateway.pid)
        self.stop(gateway)
        return samples, runs


def summarize(paths):
    rows = []
    for path in paths:
        rows += [json.loads(line) for line in open(os.path.join(path, "results.jsonl"))]
    pick = lambda phase, **keys: [r for r in rows if r.get("phase") == phase
                                   and all(r.get(k) == v for k, v in keys.items())]
    spread = cost.spread
    present = {r.get("build") for r in rows}
    builds = [b for b in ("presign", "head", "hello") if b in present]
    loads = [float(r["loadavg"][0]) for r in rows if "loadavg" in r]
    if loads:
        print(f"## container 1-minute load average: median {statistics.median(loads):.1f}, "
              f"{min(loads):.1f}-{max(loads):.1f} over {len(loads)} records")
    if pick("paths"):
        print("## paths: rps | cpu us/request | p50 | p99 | upstream connections accepted | errors")
        for path in ("plain", "grpc", "https", "404", "mw1"):
            for shape in ("c1", "c32", "c4x8"):
                for build in builds:
                    rs = pick("paths", build=build, path=path, shape=shape)
                    if rs:
                        print(path, shape, build, "|", spread([r["rps"] for r in rs]), "|",
                              spread([r["cpu_us_per_request"] for r in rs], 2), "|",
                              spread([r["p50"] for r in rs]), "|", spread([r["p99"] for r in rs]), "|",
                              [r["upstream_accepted"] for r in rs], "|",
                              sum(r["errors"] or 0 for r in rs), [r["statuses"] for r in rs][:1])
        for build in builds:
            rs = pick("paths_memory", build=build)
            print("paths memory", build, "VmRSS", spread([r["memory"]["VmRSS"] for r in rs]),
                  "RssAnon", spread([r["memory"]["RssAnon"] for r in rs]))
    if pick("close"):
        print("## close: rps | cpu us/request | upstream accepted | hellos | errors")
        for shape in ("c1", "c32"):
            for build in builds:
                rs = pick("close", build=build, shape=shape)
                print(shape, build, "|", spread([r["rps"] for r in rs]), "|",
                      spread([r["cpu_us_per_request"] for r in rs], 2), "|",
                      [r["upstream_accepted"] for r in rs], "|", [r["upstream_hellos"] for r in rs],
                      "|", sum(r["errors"] or 0 for r in rs))
    if pick("connrate"):
        print("## connrate: requests | new upstream connections | per second | hellos | per 1,000 requests")
        for case in sorted({r["case"] for r in pick("connrate")}):
            for build in builds:
                rs = pick("connrate", build=build, case=case)
                print(case, build, "|", spread([r["requests"] for r in rs]), "|",
                      spread([r["accepted"] for r in rs]), "|",
                      spread([r["accepted"] / r["seconds"] for r in rs], 1), "|",
                      spread([r["hellos"] for r in rs]), "|",
                      spread([1000 * r["accepted"] / r["requests"] for r in rs if r["requests"]], 2),
                      "| errors", sum(r["errors"] or 0 for r in rs))
    if pick("memory"):
        print("## memory (KB): ready | peak VmHWM | drain+1s | drain+8s | rps h1/h2c/slow | errors")
        for workers in (1, 4):
            for build in builds:
                rs = pick("memory", build=build, workers=workers)
                print(build, workers, "|", spread([r["samples"]["ready"]["VmRSS"] for r in rs]), "|",
                      spread([r["samples"]["drain_8s"]["VmHWM"] for r in rs]), "|",
                      spread([r["samples"]["drain_1s"]["VmRSS"] for r in rs]), "|",
                      spread([r["samples"]["drain_8s"]["VmRSS"] for r in rs]), "|",
                      " / ".join(spread([r["runs"][k]["rps"] for r in rs]) for k in ("h1", "h2c", "slow")),
                      "|", sum(r["runs"][k]["errors"] or 0 for r in rs for k in r["runs"]))


def main():
    if sys.argv[1:2] == ["summarize"]:
        summarize(sys.argv[2:])
        return
    parser = argparse.ArgumentParser()
    parser.add_argument("--bins", required=True)
    parser.add_argument("--db", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--builds", default="head,hello")
    parser.add_argument("--marker", default="bench-registered")
    parser.add_argument("phases", nargs="+")
    args = parser.parse_args()
    os.makedirs(args.out, exist_ok=True)
    run = HelloRun(args)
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

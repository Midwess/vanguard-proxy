#!/usr/bin/env python3
"""Where an idle client connection's heap goes: live bytes per allocation site at dhat's
global peak, per connection, from a gateway built with Hero's heap profiler.

Build (macOS here; any host works):
  CARGO_PROFILE_RELEASE_DEBUG=line-tables-only CARGO_PROFILE_RELEASE_SPLIT_DEBUGINFO=packed \\
    cargo build --release -p vanguard-proxy --features midwess-hero/allocator-heap-profiling
  cargo build --release -p vanguard-loadgen

Usage:
  run BIN_DIR OUT.json KIND COUNT   one gateway (one worker, TLS on) holding COUNT idle
                                    connections of KIND (h1, h2c, https, or none for the
                                    baseline), stopped with SIGTERM, which writes the profile
  top PROFILE.json BASELINE.json COUNT [TOP]
                                    bytes and blocks per connection by allocation site, over
                                    the baseline profile

DB (default the scratch cluster's cap_bench) must be migrated; `run` registers `/plain` on
a `vanguard-loadgen serve` upstream. CERTS names a directory with tls.crt, tls.key and
ca.crt for gateway.test.
"""
import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict

PROXY, TLS, ADMIN, UPSTREAM = 18000, 18443, 18001, 19000
GENERIC = re.compile(
    r"^(alloc|__rust_alloc|alloc_impl_runtime|alloc_impl|allocate|box_new_uninit|try_allocate_in|"
    r"with_capacity_in|with_capacity|finish_grow|grow_amortized|grow_one|grow|reserve|reserve_inner|"
    r"try_reserve|push_back_mut|push_back|push|new|pin|from_elem|realloc|__rust_realloc|try_grow|"
    r"extend_from_slice|reserve_rehash|insert|clone|to_vec)(<|$| )")


def http(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method)
    if data:
        request.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code
    except OSError:
        return 0


def wait(check, what, seconds=30):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if check():
            return
        time.sleep(0.05)
    raise SystemExit(f"timed out: {what}")


def run(bins, out, kind, count):
    certs = os.environ["CERTS"]
    db = os.environ.get("DB", "postgres://admin:shh@127.0.0.1:56432/cap_bench")
    loadgen = os.environ.get("LOADGEN", os.path.join(bins, "vanguard-loadgen"))
    upstream = subprocess.Popen([loadgen, "serve", "--listen", f"127.0.0.1:{UPSTREAM}", "--body-bytes", "256"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    env = dict(os.environ, DATABASE_URL=db, RUST_LOG="warn", VANGUARD_PROXY_ADDR=f"127.0.0.1:{PROXY}",
               VANGUARD_ADMIN_ADDR=f"127.0.0.1:{ADMIN}", VANGUARD_PROXY_WORKERS="1",
               VANGUARD_TLS_ENABLED="true", VANGUARD_TLS_ADDR=f"127.0.0.1:{TLS}",
               VANGUARD_TLS_CERT=f"{certs}/tls.crt", VANGUARD_TLS_KEY=f"{certs}/tls.key",
               HERO_HEAP_PROFILE=out)
    gateway = subprocess.Popen([os.path.join(bins, "vanguard-proxy")], env=env)
    try:
        wait(lambda: http("GET", f"http://127.0.0.1:{ADMIN}/healthz") == 200, "admin")
        route = {"name": "plain", "path_prefix": "/plain", "strip_path": False,
                 "listeners": ["proxy", "proxy_tls"], "replica_groups": [{"name": "g"}]}
        status = http("PUT", f"http://127.0.0.1:{ADMIN}/services/bench/replicas/bench-r", {
            "version": "1.0.0", "rules": {"routes": [route]},
            "replica": {"detect_ip": False, "url": f"http://127.0.0.1:{UPSTREAM}/", "groups": ["g"]}})
        assert status in (200, 201), status
        wait(lambda: http("GET", f"http://127.0.0.1:{PROXY}/plain") == 200, "route")
        if kind != "none":
            url, extra = {
                "h1": (f"http://127.0.0.1:{PROXY}/plain", []),
                "h2c": (f"http://127.0.0.1:{PROXY}/plain", ["--http2"]),
                "https": (f"https://gateway.test:{TLS}/plain",
                          ["--ca", f"{certs}/ca.crt", "--connect", f"127.0.0.1:{TLS}"]),
            }[kind]
            holder = subprocess.Popen([loadgen, "--url", url, "--connections", str(count), "--hold", "4"] + extra,
                                      stdout=subprocess.PIPE, text=True)
            print(holder.stdout.readline().strip(), flush=True)
            holder.wait()
            time.sleep(1)
    finally:
        gateway.send_signal(signal.SIGTERM)
        gateway.wait(30)
        upstream.terminate()


def site(table, frames):
    """The first three frames outside allocator and collection plumbing."""
    names = []
    for index in frames:
        name = re.sub(r" \(.*\)$", "", table[index].split(": ", 1)[-1])
        location = re.search(r"\(([^()]*)\)$", table[index])
        if not names and GENERIC.match(name):
            continue
        names.append(f"{re.sub(r'<.*', '', name)}@{location.group(1) if location else '?'}")
        if len(names) == 3:
            break
    return " <- ".join(names)


def load(path):
    profile = json.load(open(path))
    sites = defaultdict(lambda: [0, 0])
    for point in profile["pps"]:
        key = site(profile["ftbl"], point["fs"])
        sites[key][0] += point["gb"]
        sites[key][1] += point["gbk"]
    return sites


def top(path, baseline_path, count, limit):
    sites, baseline = load(path), load(baseline_path)
    rows = sorted((((b - baseline.get(k, [0, 0])[0]) / count, (n - baseline.get(k, [0, 0])[1]) / count, k)
                   for k, (b, n) in sites.items()), reverse=True)
    print(f"{path}: {sum(r[0] for r in rows):,.0f} B and {sum(r[1] for r in rows):.1f} blocks per connection")
    for per, blocks, key in rows[:limit]:
        if abs(per) >= 16:
            print(f"{per:9,.0f} B {blocks:5.2f}  {key[:230]}")


if __name__ == "__main__":
    if sys.argv[1] == "run":
        run(sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5]))
    else:
        top(sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5]) if len(sys.argv) > 5 else 12)

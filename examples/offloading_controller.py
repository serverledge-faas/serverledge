#!/usr/bin/env python3
"""A simple controller for the "probabilistic" scheduling policy of Serverledge (see docs/offloading.md).

    python3 examples/offloading_controller.py [--url http://127.0.0.1:1323] [--period 30] [--target 0.8]

Every period it estimates the CPU that the arrivals of the last minutes need, from their rates and the execution
times seen on the node. If it is more than the target share of the node's CPUs, the same share of the requests of
every function is offloaded, so that the others need just that. A starting point: it ignores memory, cold starts
and deadlines. Only the standard library is needed.
"""

import argparse
import json
import time
import urllib.request
from collections import defaultdict

WINDOW = 120  # s of arrivals behind the rates


def call(url, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"}, method="PUT" if data else "GET")
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://127.0.0.1:1323", help="API of the node")
    parser.add_argument("--period", type=float, default=30, help="seconds between two updates")
    parser.add_argument("--target", type=float, default=0.8, help="share of the CPUs to use")
    args = parser.parse_args()

    epoch, following, start = None, 0, 0
    arrivals = defaultdict(list)  # function -> times (s)
    times = defaultdict(lambda: [0.0, 0])  # function -> total execution time (s), executions
    while True:
        try:
            seen = call(f"{args.url}/offloading/observations?since={following}")
            if seen["epoch"] != epoch:  # first time, or the node has restarted
                arrivals.clear()
                times.clear()
                epoch = start = seen["epoch"]
                seen = call(f"{args.url}/offloading/observations?since=0")
            following, now = seen["next"], seen["now"] / 1e9
            for a in seen["arrivals"]:
                arrivals[a["function"]].append(a["time"] / 1e9)
            for c in seen["completions"]:
                if c["outcome"] == "executed":
                    times[c["function"]][0] += (c["exec_end"] - c["exec_start"]) / 1e9
                    times[c["function"]][1] += 1

            window = max(min(WINDOW, now - start / 1e9), 1)
            cpu = {f["Name"]: max(f["CPUDemand"], 0) for f in call(f"{args.url}/function?details=true")}
            demand = 0
            for name in arrivals:
                arrivals[name] = [t for t in arrivals[name] if t > now - window]
                total, n = times[name]
                if n:
                    demand += len(arrivals[name]) / window * total / n * cpu.get(name, 0)

            available = args.target * call(f"{args.url}/status")["TotalCPU"]
            local = min(1, available / demand) if demand else 1
            shares = [{"function": name, "local": local, "cloud": 1 - local} for name in arrivals]
            call(f"{args.url}/offloading/probabilities", {"shares": shares, "ttl": 4 * args.period})
            print(f"CPUs needed: {demand:.2f}, to use: {available:.2f}; {100 * (1 - local):.0f} % offloaded", flush=True)
        except (OSError, ValueError) as e:
            print(f"Skipping this update: {e}", flush=True)
        time.sleep(args.period)


if __name__ == "__main__":
    main()

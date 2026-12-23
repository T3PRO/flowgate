"""Checks per second and latency against a real Redis.

FLOWGATE_REDIS=redis://127.0.0.1:56379/1 uv run python benchmarks/speed.py
"""

from __future__ import annotations

import os
import statistics
import threading
import time
from uuid import uuid4

import redis

from flowgate import Limiter, Rule, bucket, fixed, sliding

URL = os.environ["FLOWGATE_REDIS"]
CASES: dict[str, tuple[Rule, ...]] = {
    "PING (nothing but the round trip)": (),
    "fixed": (fixed(10**6, 60),),
    "sliding": (sliding(10**6, 60),),
    "bucket": (bucket(10**6, 60),),
    "three rules together": (fixed(10**6, 1), sliding(10**6, 60), bucket(10**6, 3600)),
}


def measure(rules: tuple[Rule, ...], threads: int, seconds: float) -> tuple[float, float, float]:
    prefix, spent = uuid4().hex, [[] for _ in range(threads)]  # type: ignore[var-annotated]
    stop = time.perf_counter() + seconds

    def work(number: int) -> None:
        with redis.Redis.from_url(URL) as client:
            limiter = Limiter(client, prefix=prefix)
            while (started := time.perf_counter()) < stop:
                if rules:
                    limiter.check(f"user{len(spent[number]) % 1000}", *rules)
                else:
                    client.ping()
                spent[number].append(time.perf_counter() - started)

    workers = [threading.Thread(target=work, args=(n,)) for n in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    every = sorted(1000 * s for part in spent for s in part)
    return len(every) / seconds, statistics.median(every), every[int(len(every) * 0.99)]


def main() -> None:
    print("| Check | per second | median ms | 99% ms |\n|---|---|---|---|")
    for name, rules in CASES.items():
        rate, median, high = measure(rules, threads=1, seconds=4)
        print(f"| {name} | {rate:,.0f} | {median:.3f} | {high:.3f} |")


if __name__ == "__main__":
    main()

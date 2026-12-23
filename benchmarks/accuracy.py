"""How many requests does each algorithm really allow in the worst 60 seconds? Limit: 100.

uv run python benchmarks/accuracy.py        (no Redis needed)
"""

from __future__ import annotations

import random
from bisect import bisect_right
from collections.abc import Callable

from flowgate import LocalLimiter, Rule, bucket, fixed, sliding

LIMIT, WINDOW, DURATION = 100, 60.0, 3600.0
RULES = {
    "fixed": fixed(LIMIT, WINDOW),
    "sliding": sliding(LIMIT, WINDOW),
    "bucket, burst 100": bucket(LIMIT, WINDOW),
    "bucket, burst 10": bucket(LIMIT, WINDOW, burst=10),
}


def steady(rng: random.Random) -> list[float]:
    """Random requests at twice the allowed rate."""
    times, now = [], 0.0
    while now < DURATION:
        now += rng.expovariate(2 * LIMIT / WINDOW)
        times.append(now)
    return times


def bursts(rng: random.Random) -> list[float]:
    """150 requests within a second, at random moments."""
    starts = [rng.uniform(0, DURATION) for _ in range(80)]
    return sorted(start + rng.random() for start in starts for _ in range(150))


def border(rng: random.Random) -> list[float]:
    """An attacker who knows the clock: bursts just before and after each full minute."""
    return sorted(
        minute * WINDOW + side * rng.uniform(0.01, 0.5)
        for minute in range(1, 60)
        for side in (-1, 1)
        for _ in range(150)
    )


def worst_window(times: list[float]) -> int:
    return max(bisect_right(times, t + WINDOW - 1e-9) - i for i, t in enumerate(times))


def exact(times: list[float]) -> int:
    """What a complete list of all requests would allow."""
    kept: list[float] = []
    for t in times:
        if len(kept) < LIMIT or kept[-LIMIT] <= t - WINDOW:
            kept.append(t)
    return len(kept)


def allowed(times: list[float], rule: Rule) -> list[float]:
    now = [0.0]
    limiter = LocalLimiter(clock=lambda: 1_800_000_000 + now[0])
    kept = []
    for t in times:
        now[0] = t
        if limiter.check("k", rule).allowed:
            kept.append(t)
    return kept


def main() -> None:
    traffics: list[Callable[[random.Random], list[float]]] = [steady, bursts, border]
    print("| Algorithm | " + " | ".join(t.__name__ for t in traffics) + " |")
    print("|---|" + "---|" * len(traffics))
    for name, rule in RULES.items():
        cells = []
        for traffic in traffics:
            worst, share = 0, []
            for seed in range(20):
                times = traffic(random.Random(seed))
                kept = allowed(times, rule)
                worst = max(worst, worst_window(kept))
                share.append(len(kept) / exact(times))
            cells.append(f"{worst} ({sum(share) / len(share):.0%})")
        print(f"| {name} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()

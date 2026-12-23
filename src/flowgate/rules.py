"""Rules and the three algorithms in plain Python.

The Python version runs when Redis is down. It is also the reference for the Lua version: a test
sends the same random traffic through both and compares every answer.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Literal

Algorithm = Literal["fixed", "sliding", "bucket"]
SECOND = 1_000_000  # Times are whole microseconds.


@dataclass(frozen=True)
class Rule:
    algorithm: Algorithm
    limit: int
    seconds: float
    burst: int
    name: str

    def __post_init__(self) -> None:
        if self.limit < 1 or self.burst < 1 or self.seconds <= 0:
            raise ValueError("limit, burst and seconds must be positive")
        if not self.name.replace("-", "").replace("_", "").isalnum() or not self.name.isascii():
            raise ValueError("a rule name may have only letters, digits, - and _")

    @property
    def period(self) -> int:
        return round(self.seconds * SECOND)

    @property
    def most(self) -> int:
        """The highest cost that a single request can have."""
        return self.burst if self.algorithm == "bucket" else self.limit


def fixed(limit: int, seconds: float, name: str = "fixed") -> Rule:
    """Count per calendar window. The cheapest, but it allows twice the limit around a border."""
    return Rule("fixed", limit, seconds, limit, name)


def sliding(limit: int, seconds: float, name: str = "sliding") -> Rule:
    """Two counters and a weighted average. Good for even traffic. It assumes that the previous
    requests were spread evenly, so bursts at the right moments can get more through."""
    return Rule("sliding", limit, seconds, limit, name)


def bucket(limit: int, seconds: float, burst: int | None = None, name: str = "bucket") -> Rule:
    """A steady rate with room for a short burst. This is the token bucket, stored as one time."""
    return Rule("bucket", limit, seconds, burst or limit, name)


@dataclass(frozen=True)
class Decision:
    allowed: bool
    rule: Rule
    remaining: int
    retry_after: float
    """Seconds until the same request can pass. 0 when it is allowed."""
    source: Literal["redis", "local", "none"] = "redis"


State = tuple[float, float, float]
EMPTY: State = (0, 0, 0)


def step(rule: Rule, state: State, now: int, cost: int) -> tuple[State, int, float]:
    """The state after an allowed request, what remains, and the wait if it is not allowed."""
    period = rule.period
    if rule.algorithm == "bucket":
        gap = period / rule.limit
        full_at = max(state[0], now) + cost * gap
        wait = full_at - rule.burst * gap - now
        # A request at the exact limit must not fail because of a rounding error.
        left = math.floor((rule.burst * gap - (full_at - now)) / gap + 1e-6)
        return (full_at, 0, 0), left, wait if wait > 0.5 else 0.0

    window, elapsed = now // period, now % period
    current, previous = 0.0, 0.0
    if state[0] == window:
        current, previous = state[1], state[2]
    elif state[0] == window - 1:
        previous = state[1]
    if rule.algorithm == "fixed":
        previous = 0
    used = current + previous * (1 - elapsed / period)
    after = used + cost
    left = math.floor(rule.limit - after + 1e-6)
    wait = 0.0
    if after > rule.limit + 1e-6:
        if rule.algorithm == "fixed":
            wait = period - elapsed
        elif current + cost <= rule.limit:
            # The weight of the previous window falls until the request fits.
            wait = period * (1 - (rule.limit - current - cost) / previous) - elapsed
        else:
            wait = period - elapsed + period * (1 - (rule.limit - cost) / current)
        wait = max(wait, 1)
    return (window, current + cost, previous), left, wait

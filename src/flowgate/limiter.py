"""The limiters: Redis (normal and async) and a local one for when Redis is down."""

from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Sequence
from importlib.resources import files
from typing import Any, Literal

import redis
import redis.asyncio

from .rules import EMPTY, SECOND, Decision, Rule, State, step

SCRIPT = files(__package__).joinpath("check.lua").read_text("utf-8")
OnError = Literal["local", "allow", "deny"]
log = logging.getLogger("flowgate")


def _decide(
    rules: Sequence[Rule],
    answers: Sequence[tuple[int, float]],
    cost: int,
    source: Literal["redis", "local"],
) -> Decision:
    """Report the rule that matters most to the client: the longest wait, or the least left."""
    waits = [wait for _, wait in answers]
    if any(waits):
        worst = max(range(len(rules)), key=lambda i: waits[i])
        left = max(0, answers[worst][0] + cost)
        return Decision(False, rules[worst], left, waits[worst] / SECOND, source)
    worst = min(range(len(rules)), key=lambda i: answers[i][0] / rules[i].most)
    return Decision(True, rules[worst], max(0, answers[worst][0]), 0.0, source)


def _check(rules: Sequence[Rule], cost: int) -> None:
    if not rules:
        raise ValueError("give at least one rule")
    if len({rule.name for rule in rules}) != len(rules):
        raise ValueError("two rules have the same name")
    if cost < 0 or any(cost > rule.most for rule in rules):
        raise ValueError(f"a cost of {cost} can never pass these rules")


class LocalLimiter:
    """Counts in this process only. Forgets the keys that were not used for the longest time."""

    def __init__(self, max_keys: int = 100_000, clock: Callable[[], float] = time.time) -> None:
        self._max_keys = max_keys
        self._clock = clock
        self._states: OrderedDict[tuple[str, Rule], State] = OrderedDict()
        self._lock = threading.Lock()

    def check(self, key: str, *rules: Rule, cost: int = 1) -> Decision:
        _check(rules, cost)
        now = round(self._clock() * SECOND)
        with self._lock:
            steps = [step(r, self._states.get((key, r), EMPTY), now, cost) for r in rules]
            if cost and not any(wait for _, _, wait in steps):
                for rule, (state, _, _) in zip(rules, steps, strict=True):
                    self._states[key, rule] = state
                    self._states.move_to_end((key, rule))
                while len(self._states) > self._max_keys:
                    self._states.popitem(last=False)
        return _decide(rules, [(left, wait) for _, left, wait in steps], cost, "local")


class _Shared:
    """What the normal and the async limiter have in common."""

    def __init__(
        self,
        *,
        prefix: str = "flowgate",
        on_error: OnError = "local",
        pause_seconds: float = 1.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """`on_error` says what to do without Redis: count in this process, or allow or deny all.

        `clock` is for tests. Normally the clock of Redis is used.
        """
        self._prefix = prefix
        self._on_error = on_error
        self._pause = pause_seconds
        self._clock = clock
        self._down_until = 0.0
        self._local = LocalLimiter(clock=clock or time.time)

    def _arguments(self, key: str, rules: Sequence[Rule], cost: int) -> tuple[list[str], list[Any]]:
        _check(rules, cost)
        # The braces keep all keys of one client on the same node of a Redis cluster.
        safe = key.replace("{", "(").replace("}", ")")
        keys = [
            f"{self._prefix}:{{{safe}}}:{r.name}:{r.algorithm}:{r.limit}:{r.period}" for r in rules
        ]
        values: list[Any] = [round(self._clock() * SECOND) if self._clock else "", cost]
        for rule in rules:
            values += [rule.algorithm, rule.limit, rule.period, rule.burst]
        return keys, values

    def _is_down(self) -> bool:
        return time.monotonic() < self._down_until

    def _failed(self, error: Exception) -> None:
        # Without this pause, every request would first wait for the timeout of Redis.
        self._down_until = time.monotonic() + self._pause
        log.warning("Redis failed (%s): using %r", type(error).__name__, self._on_error)

    def _without_redis(self, key: str, rules: Sequence[Rule], cost: int) -> Decision:
        if self._on_error == "local":
            return self._local.check(key, *rules, cost=cost)
        allowed = self._on_error == "allow"
        return Decision(allowed, rules[0], 0, 0.0 if allowed else self._pause, "none")

    @staticmethod
    def _read(found: Any, rules: Sequence[Rule], cost: int) -> Decision:
        return _decide(rules, [(int(left), float(wait)) for left, wait in found], cost, "redis")


class Limiter(_Shared):
    """For Django, Flask and scripts. Give the client a short `socket_timeout`."""

    def __init__(self, client: redis.Redis, **options: Any) -> None:
        super().__init__(**options)
        self._script: Any = client.register_script(SCRIPT)

    def check(self, key: str, *rules: Rule, cost: int = 1) -> Decision:
        """Count one request of `key`, if all rules allow it. `cost=0` only looks."""
        keys, values = self._arguments(key, rules, cost)
        if not self._is_down():
            try:
                return self._read(self._script(keys=keys, args=values), rules, cost)
            except (redis.ConnectionError, redis.TimeoutError) as error:
                self._failed(error)
        return self._without_redis(key, rules, cost)


class AsyncLimiter(_Shared):
    """For FastAPI and other async applications."""

    def __init__(self, client: redis.asyncio.Redis, **options: Any) -> None:
        super().__init__(**options)
        self._script: Any = client.register_script(SCRIPT)

    async def check(self, key: str, *rules: Rule, cost: int = 1) -> Decision:
        """Count one request of `key`, if all rules allow it. `cost=0` only looks."""
        keys, values = self._arguments(key, rules, cost)
        if not self._is_down():
            try:
                return self._read(await self._script(keys=keys, args=values), rules, cost)
            except (redis.ConnectionError, redis.TimeoutError) as error:
                self._failed(error)
        return self._without_redis(key, rules, cost)

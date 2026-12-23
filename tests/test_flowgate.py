import asyncio
import os
import random
import threading
import time
from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import httpx
import pytest
import redis
import redis.asyncio
from fastapi import FastAPI

from flowgate import AsyncLimiter, Limiter, LocalLimiter, Rule, bucket, fixed, sliding
from flowgate.asgi import RateLimitMiddleware

URL = os.environ.get("FLOWGATE_REDIS", "")
START = 1_800_000_000.0


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def client() -> Iterator[redis.Redis]:
    if not URL:
        pytest.skip("set FLOWGATE_REDIS")
    with redis.Redis.from_url(URL) as made:
        yield made


@pytest.fixture(params=["redis", "local"])
def timed(request: pytest.FixtureRequest) -> tuple[Any, Clock]:
    clock = Clock()
    if request.param == "local":
        return LocalLimiter(clock=clock), clock
    made = request.getfixturevalue("client")
    return Limiter(made, prefix=uuid4().hex, clock=clock), clock


def count(limiter: Any, tries: int, *rules: Rule) -> int:
    return sum(limiter.check("k", *rules).allowed for _ in range(tries))


@pytest.mark.parametrize("make", [fixed, sliding, bucket])
def test_the_limit_and_the_promised_wait(timed: tuple[Any, Clock], make: Any) -> None:
    limiter, clock = timed
    rule = make(10, 60)
    clock.now += 13.7
    first = limiter.check("k", rule)
    assert (first.allowed, first.remaining, first.retry_after) == (True, 9, 0)
    assert count(limiter, 30, rule) == 9
    denied = limiter.check("k", rule)
    assert (denied.allowed, denied.remaining) == (False, 0)
    # Just before the promised time it still fails, and just after it passes.
    clock.now += denied.retry_after - 0.01
    assert not limiter.check("k", rule).allowed
    clock.now += 0.02
    assert limiter.check("k", rule).allowed
    assert limiter.check("other", rule).allowed


def test_the_weakness_of_fixed_windows(timed: tuple[Any, Clock]) -> None:
    limiter, clock = timed
    allowed = {}
    for rule in (fixed(100, 60), sliding(100, 60), bucket(100, 60)):
        clock.now = START - START % 60 + 59.9
        allowed[rule.name] = count(limiter, 200, rule)
        clock.now += 0.2
        allowed[rule.name] += count(limiter, 200, rule)
    assert allowed == {"fixed": 200, "sliding": 100, "bucket": 100}


def test_bucket_burst_and_rate(timed: tuple[Any, Clock]) -> None:
    limiter, clock = timed
    rule = bucket(60, 60, burst=5)
    assert count(limiter, 50, rule) == 5
    passed = 0
    for _ in range(200):
        clock.now += 0.5
        passed += limiter.check("k", rule).allowed
    assert passed == 100  # One each second.
    clock.now += 3600
    assert count(limiter, 50, rule) == 5


def test_all_rules_or_none(timed: tuple[Any, Clock]) -> None:
    limiter, clock = timed
    second, hour = bucket(5, 1, name="second"), bucket(8, 3600, name="hour")
    assert count(limiter, 20, second, hour) == 5
    # The 15 refused requests did not use up the hour.
    assert limiter.check("k", hour, cost=0).remaining == 3
    clock.now += 1
    assert count(limiter, 20, second, hour) == 3
    refused = limiter.check("k", second, hour)
    assert refused.rule == hour
    assert refused.retry_after > 400


def test_cost(timed: tuple[Any, Clock]) -> None:
    limiter, _ = timed
    rule = sliding(10, 60)
    assert limiter.check("k", rule, cost=7).remaining == 3
    denied = limiter.check("k", rule, cost=4)
    assert (denied.allowed, denied.remaining) == (False, 3)
    assert limiter.check("k", rule, cost=0).remaining == 3
    assert limiter.check("k", rule, cost=3).allowed
    for cost in (11, -1):
        with pytest.raises(ValueError, match="never"):
            limiter.check("k", rule, cost=cost)


@pytest.mark.parametrize("seed", range(6))
def test_lua_and_python_agree(client: redis.Redis, seed: int) -> None:
    rng, clock = random.Random(seed), Clock()
    remote = Limiter(client, prefix=uuid4().hex, clock=clock)
    local = LocalLimiter(clock=clock)
    limit, seconds = rng.choice([3, 7, 100]), rng.choice([0.3, 1, 7, 60])
    rules = [fixed(limit, seconds), sliding(limit, seconds), bucket(limit, seconds, burst=3)]
    for _ in range(400):
        clock.now += rng.choice(
            [0, 0.001, rng.expovariate(limit / seconds), seconds * rng.random()]
        )
        chosen = rng.sample(rules, rng.randint(1, 3))
        key, cost = rng.choice("ab"), rng.randint(0, 3)
        a, b = remote.check(key, *chosen, cost=cost), local.check(key, *chosen, cost=cost)
        assert (a.allowed, a.rule, a.remaining) == (b.allowed, b.rule, b.remaining)
        assert a.retry_after == pytest.approx(b.retry_after, abs=1e-5)


@pytest.mark.parametrize("rule", [fixed(50, 3600), sliding(50, 3600), bucket(50, 3600)])
def test_many_servers_share_one_limit(client: redis.Redis, rule: Rule) -> None:
    prefix = uuid4().hex
    passed: list[int] = []

    def server() -> None:
        with redis.Redis.from_url(URL) as own:
            limiter = Limiter(own, prefix=prefix)
            passed.append(count(limiter, 40, rule))

    threads = [threading.Thread(target=server) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    # Around the hour a fixed window may start again, so the hour is part of the check.
    assert sum(passed) == 50 or (rule.algorithm != "bucket" and time.time() % 3600 < 5)


def test_keys_expire_and_stay_together(client: redis.Redis) -> None:
    prefix = uuid4().hex
    limiter = Limiter(client, prefix=prefix)
    limiter.check("a}{b", fixed(5, 10), sliding(5, 10), bucket(5, 10))
    keys = [key.decode() for key in client.scan_iter(f"{prefix}*")]
    assert len(keys) == 3
    assert all("{a)(b}" in key for key in keys)
    assert all(0 < client.pttl(key) <= 21_000 for key in keys)


@pytest.mark.parametrize(("mode", "expected"), [("local", 3), ("allow", 10), ("deny", 0)])
def test_without_redis(mode: Any, expected: int) -> None:
    dead = redis.Redis(host="127.0.0.1", port=1, retry=None)
    limiter = Limiter(dead, on_error=mode)
    assert count(limiter, 10, bucket(3, 60)) == expected


async def test_a_hanging_redis_costs_one_timeout() -> None:
    async def silent(reader: Any, writer: Any) -> None:
        await reader.read()
        writer.close()

    server = await asyncio.start_server(silent, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    client = redis.asyncio.Redis(port=port, socket_timeout=0.2, retry=None)
    limiter = AsyncLimiter(client, pause_seconds=0.6)
    started = time.perf_counter()
    decisions = [await limiter.check("k", bucket(5, 60)) for _ in range(50)]
    assert time.perf_counter() - started < 0.5
    assert sum(d.allowed for d in decisions) == 5
    assert {d.source for d in decisions} == {"local"}
    await client.aclose()
    server.close()


async def test_redis_is_used_again(client: redis.Redis) -> None:
    async with redis.asyncio.Redis.from_url(URL) as made:
        limiter = AsyncLimiter(made, prefix=uuid4().hex, pause_seconds=0.05)
        limiter._failed(redis.ConnectionError())
        assert (await limiter.check("k", bucket(5, 60))).source == "local"
        await asyncio.sleep(0.06)
        assert (await limiter.check("k", bucket(5, 60))).source == "redis"


def test_local_memory_is_bounded() -> None:
    limiter = LocalLimiter(max_keys=100)
    for number in range(1000):
        limiter.check(str(number), bucket(5, 60))
    assert len(limiter._states) == 100


def test_bad_rules() -> None:
    for make in (lambda: fixed(0, 1), lambda: bucket(1, 0), lambda: sliding(1, 1, name='a"b')):
        with pytest.raises(ValueError):
            make()
    with pytest.raises(ValueError, match="at least one"):
        LocalLimiter().check("k")
    with pytest.raises(ValueError, match="same name"):
        LocalLimiter().check("k", fixed(1, 1), fixed(2, 1))


async def test_middleware(client: redis.Redis) -> None:
    api = FastAPI()

    @api.get("/{path:path}")
    def page(path: str) -> str:
        return path

    async with redis.asyncio.Redis.from_url(URL) as made:
        rules = {
            "/api": [bucket(100, 60)],
            "/api/login": [bucket(2, 60, name="login"), bucket(50, 3600, name="hour")],
        }
        limiter = AsyncLimiter(made, prefix=uuid4().hex)
        app = RateLimitMiddleware(api, limiter, rules)

        async def get(path: str, address: str = "1.1.1.1") -> httpx.Response:
            transport = httpx.ASGITransport(app, client=(address, 1))
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as web:
                return await web.get(path)

        first = await get("/api/login")
        assert first.headers["ratelimit-policy"] == '"login";q=2;w=60, "hour";q=50;w=3600'
        assert first.headers["ratelimit"] == '"login";r=1'
        await get("/api/login")
        denied = await get("/api/login")
        assert (denied.status_code, denied.headers["retry-after"]) == (429, "30")
        assert denied.headers["ratelimit"] == '"login";r=0;t=30'
        assert (await get("/api/login", "2.2.2.2")).status_code == 200
        assert (await get("/api/other")).headers["ratelimit"] == '"bucket";r=99'
        assert "ratelimit" not in (await get("/home")).headers

# flowgate

Rate limits that many servers share, with Redis. It decides in one round trip, several rules at a
time, and has a plan for when Redis is down.

```python
from redis.asyncio import Redis
from flowgate import AsyncLimiter, bucket
from flowgate.asgi import RateLimitMiddleware

redis = Redis(host="redis", socket_timeout=0.1, retry=None)   # fail fast: see below
app.add_middleware(
    RateLimitMiddleware,
    limiter=AsyncLimiter(redis),
    rules={
        "/api": [bucket(100, 60, burst=20)],                          # 100 per minute
        "/api/login": [bucket(5, 60, name="minute"), bucket(20, 3600, name="hour")],
    },
)
```

Or without a web framework: `Limiter(client).check("user:42", bucket(100, 60), cost=5)`

A refused request gets status 429, `Retry-After`, and `RateLimit` headers.

## Which algorithm?

There are three, and the difference is not theory. This table shows the **highest number of requests
that got through in any 60 seconds**, with a limit of 100. In brackets: the number of allowed
requests compared to a perfect limiter that remembers every request.

| Algorithm | Steady traffic | Random bursts | Attack at the full minute |
|---|---|---|---|
| `fixed` | 142 (101%) | 200 (128%) | 200 (102%) |
| `sliding` | 106 (100%) | 197 (100%) | 131 (99%) |
| `bucket`, burst 100 | 199 (103%) | 199 (129%) | 132 (100%) |
| `bucket`, burst 10 | 109 (101%) | 66 (23%) | 21 (11%) |

What I learned from it:

- `sliding` has a good reputation, and I expected about 100 everywhere. With bursts it let 197
  through. It assumes that the last window was used evenly, and a burst at its end breaks that.
- A bucket allows its burst **and** the steady rate. With burst 100 that is up to 200 in the first
  minute. If you need a hard limit, choose a small burst.
- A small burst refuses a lot of traffic that comes in waves. For people who click, that is annoying.

My default is `bucket` with a burst of 10 to 20% of the limit. Run it yourself:
`uv run python benchmarks/accuracy.py`

## Speed

One client, one connection, Redis on the same laptop. Most of the time is the round trip:

| Check | per second | median ms | 99% ms |
|---|---|---|---|
| PING (nothing but the round trip) | 4,352 | 0.219 | 0.325 |
| fixed | 3,752 | 0.253 | 0.420 |
| sliding | 3,254 | 0.300 | 0.515 |
| bucket | 3,068 | 0.310 | 0.504 |
| three rules together | 1,498 | 0.657 | 0.977 |

Run it: `benchmarks/speed.py`

## When Redis is down

A rate limiter must not take the site down. After an error it stops asking Redis for one second, so
only one request has to wait for the timeout, and then:

| `on_error` | Behavior |
|---|---|
| `"local"` (default) | Each server counts for itself. With 4 servers the limit is up to 4 times higher. |
| `"allow"` | Everything passes |
| `"deny"` | Nothing passes, for things like password checks |

Set a short `socket_timeout` and `retry=None`. The default client of redis-py repeats a failed call
several times with pauses, and in my tests one request waited more than 3 seconds.

## Details that matter

- **All rules or none.** If the hourly rule refuses a request, the rule per minute does not count it.
  Everything is one Lua script, which Redis runs without interruption.
- **One clock.** The script uses the time of Redis. The clocks of your servers do not matter.
- **The local version is a second implementation.** A test sends the same random traffic through Lua
  and Python and compares every decision, including the wait.
- **`Retry-After` is true.** Tests check that a request fails just before that time and passes just
  after it.
- **Redis Cluster:** the keys of one client are on the same node.

## Limits

- By default, clients are told apart by their network address. Behind a proxy this is the address of
  the proxy, so give your own `key` function. Do not trust `X-Forwarded-For` unless your proxy
  sets it.
- Each request costs one round trip to Redis.
- It does not protect against a large DDoS attack. That has to happen before your servers.

## Development

```bash
docker run --rm -d -p 56379:6379 redis:7-alpine
FLOWGATE_REDIS=redis://localhost:56379/1 uv run pytest
```

32 tests, 100% line coverage, `mypy --strict`. MIT license.

"""Middleware for FastAPI, Starlette and every other ASGI application."""

from __future__ import annotations

import json
import math
from collections.abc import Awaitable, Callable, MutableMapping, Sequence
from typing import Any

from .limiter import AsyncLimiter
from .rules import Decision, Rule

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
App = Callable[[Scope, Receive, Send], Awaitable[None]]


def by_address(scope: Scope) -> str:
    """The address of the connection. Behind a proxy this is the proxy: see the README."""
    client = scope.get("client")
    return client[0] if client else "unknown"


class RateLimitMiddleware:
    """`rules` maps the start of a path to its rules. The longest one that fits is used."""

    def __init__(
        self,
        app: App,
        limiter: AsyncLimiter,
        rules: dict[str, Sequence[Rule]],
        key: Callable[[Scope], str] = by_address,
    ) -> None:
        self.app = app
        self.limiter = limiter
        self.rules = sorted(rules.items(), key=lambda item: -len(item[0]))
        self.key = key

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        found = None
        if scope["type"] == "http":
            path = scope["path"]
            found = next((item for item in self.rules if path.startswith(item[0])), None)
        if found is None:
            return await self.app(scope, receive, send)
        prefix, rules = found
        decision = await self.limiter.check(f"{prefix}|{self.key(scope)}", *rules)
        headers = [(k.encode(), v.encode()) for k, v in describe(decision, rules).items()]
        if decision.allowed:

            async def add(message: Message) -> None:
                if message["type"] == "http.response.start":
                    message = {**message, "headers": [*message.get("headers", ()), *headers]}
                await send(message)

            return await self.app(scope, receive, add)

        body = json.dumps({"status": 429, "detail": "Too many requests. Wait, then try again."})
        headers += [
            (b"content-type", b"application/problem+json"),
            (b"content-length", str(len(body)).encode()),
        ]
        await send({"type": "http.response.start", "status": 429, "headers": headers})
        await send({"type": "http.response.body", "body": body.encode()})


def describe(decision: Decision, rules: Sequence[Rule]) -> dict[str, str]:
    """Headers in the form of the IETF draft for RateLimit fields, and the classic Retry-After."""
    policy = ", ".join(f'"{r.name}";q={r.limit};w={math.ceil(r.seconds)}' for r in rules)
    now = f'"{decision.rule.name}";r={decision.remaining}'
    headers = {"ratelimit-policy": policy, "ratelimit": now}
    if not decision.allowed:
        wait = max(1, math.ceil(decision.retry_after))
        headers["ratelimit"] += f";t={wait}"
        headers["retry-after"] = str(wait)
    return headers

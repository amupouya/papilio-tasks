from os import environ
from uuid import uuid4

import pytest

from papilio_tasks.dramatiq.rate_limits import (
    ConcurrentRateLimiter,
    RateLimiterBackend,
    RateLimitExceeded,
    WindowRateLimiter,
)


def _check_permits(first: RateLimiterBackend, second: RateLimiterBackend) -> None:
    key = f"papilio-limit-{uuid4().hex}"
    holder = ConcurrentRateLimiter(first, key, limit=1)  # pyright: ignore[reportUnknownMemberType]
    contender = ConcurrentRateLimiter(second, key, limit=1)  # pyright: ignore[reportUnknownMemberType]
    with holder.acquire(), pytest.raises(RateLimitExceeded), contender.acquire():
        pytest.fail("The limit allowed two holders for the same key.")

    with contender.acquire() as acquired:  # pyright: ignore[reportUnknownVariableType]
        assert acquired is True


def test_redis_shares_concurrent_permits_between_clients() -> None:
    url = environ.get("PAPILIO_TEST_REDIS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL for Redis rate limits.")
    pytest.importorskip("redis")
    from redis import Redis

    from papilio_tasks.dramatiq.rate_limits.redis import RedisBackend

    with Redis.from_url(url) as first, Redis.from_url(url) as second:  # pyright: ignore[reportUnknownMemberType]
        holder = RedisBackend(client=first)  # pyright: ignore[reportUnknownMemberType]
        contender = RedisBackend(client=second)  # pyright: ignore[reportUnknownMemberType]
        _check_permits(holder, contender)


def test_memcached_shares_a_sliding_window_between_clients() -> None:
    address = environ.get("PAPILIO_TEST_MEMCACHED_ADDRESS")
    if address is None:
        pytest.skip("Set PAPILIO_TEST_MEMCACHED_ADDRESS for Memcached rate limits.")
    pytest.importorskip("pylibmc")
    from papilio_tasks.dramatiq.rate_limits.memcached import MemcachedBackend

    first = MemcachedBackend(servers=[address], binary=True)  # pyright: ignore[reportUnknownMemberType]
    second = MemcachedBackend(servers=[address], binary=True)  # pyright: ignore[reportUnknownMemberType]
    key = f"papilio-window-{uuid4().hex}"
    holder = WindowRateLimiter(first, key, limit=1, window=60)  # pyright: ignore[reportUnknownMemberType]
    contender = WindowRateLimiter(second, key, limit=1, window=60)  # pyright: ignore[reportUnknownMemberType]

    with holder.acquire() as acquired:  # pyright: ignore[reportUnknownVariableType]
        assert acquired is True
    with pytest.raises(RateLimitExceeded), contender.acquire():
        pytest.fail("The window allowed more than one operation for the same key.")

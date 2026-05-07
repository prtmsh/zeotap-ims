"""Retry decorator for store writes.

Wraps async callables with exponential backoff (max 3 attempts).
Used by Postgres, Mongo, and Influx writers so transient connection
glitches don't take a worker down.
"""
from __future__ import annotations

import logging
from typing import Awaitable, Callable, TypeVar

from tenacity import (
    AsyncRetrying,
    RetryError,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

log = logging.getLogger(__name__)

T = TypeVar("T")


def with_retry(
    *,
    attempts: int = 3,
    base_delay: float = 0.05,
    max_delay: float = 0.5,
    exceptions: tuple[type[BaseException], ...] = (Exception,),
):
    """Decorator factory for retryable async store writes."""

    def decorator(fn: Callable[..., Awaitable[T]]) -> Callable[..., Awaitable[T]]:
        async def wrapped(*args, **kwargs) -> T:
            try:
                async for attempt in AsyncRetrying(
                    stop=stop_after_attempt(attempts),
                    wait=wait_exponential(multiplier=base_delay, max=max_delay),
                    retry=retry_if_exception_type(exceptions),
                    reraise=True,
                ):
                    with attempt:
                        return await fn(*args, **kwargs)
            except RetryError as e:
                log.error("retry exhausted for %s: %s", fn.__name__, e)
                raise
            raise RuntimeError("unreachable")

        wrapped.__name__ = fn.__name__
        wrapped.__doc__ = fn.__doc__
        return wrapped

    return decorator

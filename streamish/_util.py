"""Internal utility helpers."""

import asyncio
import inspect
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Callable,
    Iterable,
    Iterator,
)
from typing import Any, TypeGuard

__all__ = [
    "close_source",
    "is_async_iterable",
    "is_awaitable",
    "ensure_async_iterator",
]


def is_async_iterable[T](
    obj: Iterable[T] | AsyncIterable[T],
) -> TypeGuard[AsyncIterable[T]]:
    """Check if object is an async iterable."""
    return hasattr(obj, "__aiter__")


def is_awaitable(fn: Callable[..., Any]) -> bool:
    """Check if function is async (returns awaitable)."""
    return inspect.iscoroutinefunction(fn)


async def ensure_async_iterator[T](
    it: Iterator[T] | AsyncIterator[T],
) -> AsyncGenerator[T]:
    """Convert sync iterator to async iterator if needed."""
    if isinstance(it, AsyncIterator):
        async for item in it:
            yield item
    else:
        for item in it:
            yield item


async def close_source(source: AsyncIterator[Any]) -> None:
    """Close `source` if it is an async generator that nothing else is closing."""
    # An event loop that shuts down closes all open generators at once, `source`
    # included, and logs an error if another closer got there first.
    await asyncio.sleep(0)
    if inspect.isasyncgen(source) and source.ag_running:
        return
    if isinstance(source, AsyncGenerator):
        await source.aclose()

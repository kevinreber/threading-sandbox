"""Bounded FIFO queue with blocking put/get — Condition-based."""

from __future__ import annotations

import threading
from collections import deque
from typing import Generic, TypeVar

T = TypeVar("T")


class BoundedQueue(Generic[T]):
    """FIFO queue with a maximum size.

    ``put`` blocks when full; ``get`` blocks when empty. Built on
    ``threading.Condition`` so producers and consumers can coordinate
    without busy-waiting.

    Backpressure: a slow consumer causes producers to block, which prevents
    the queue (and producer memory) from growing without bound.
    """

    def __init__(self, maxsize: int) -> None:
        if maxsize <= 0:
            raise ValueError("maxsize must be > 0")
        self._maxsize = maxsize
        self._items: deque[T] = deque()
        self._cond = threading.Condition()

    def put(self, item: T, timeout: float | None = None) -> None:
        """Add an item. Blocks until space is available or ``timeout`` elapses.

        Raises ``TimeoutError`` if the wait expires before space frees up.
        """
        with self._cond:
            if not self._cond.wait_for(
                lambda: len(self._items) < self._maxsize, timeout=timeout
            ):
                raise TimeoutError("put timed out waiting for space")
            self._items.append(item)
            self._cond.notify_all()

    def get(self, timeout: float | None = None) -> T:
        """Remove and return the oldest item. Blocks until one is available.

        Raises ``TimeoutError`` if the wait expires before an item arrives.
        """
        with self._cond:
            if not self._cond.wait_for(
                lambda: len(self._items) > 0, timeout=timeout
            ):
                raise TimeoutError("get timed out waiting for an item")
            item = self._items.popleft()
            self._cond.notify_all()
            return item

    def __len__(self) -> int:
        with self._cond:
            return len(self._items)

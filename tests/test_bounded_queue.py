"""Tests for BoundedQueue."""

from __future__ import annotations

import threading
import time

import pytest

from threading_sandbox import BoundedQueue


def test_put_then_get_returns_item() -> None:
    q: BoundedQueue[int] = BoundedQueue(maxsize=5)
    q.put(42)
    assert q.get() == 42


def test_fifo_order_preserved() -> None:
    q: BoundedQueue[int] = BoundedQueue(maxsize=10)
    for i in range(5):
        q.put(i)
    assert [q.get() for _ in range(5)] == [0, 1, 2, 3, 4]


def test_invalid_maxsize_raises() -> None:
    with pytest.raises(ValueError, match="maxsize"):
        BoundedQueue(maxsize=0)
    with pytest.raises(ValueError, match="maxsize"):
        BoundedQueue(maxsize=-1)


def test_put_blocks_when_full_then_unblocks_on_get() -> None:
    q: BoundedQueue[int] = BoundedQueue(maxsize=2)
    q.put(1)
    q.put(2)

    put_finished = threading.Event()

    def producer() -> None:
        q.put(3)  # blocks — queue full
        put_finished.set()

    t = threading.Thread(target=producer, daemon=True)
    t.start()

    # Give producer time to enter the wait
    time.sleep(0.05)
    assert not put_finished.is_set(), "put should still be blocked"

    q.get()  # frees a slot
    assert put_finished.wait(timeout=1.0), "put should have unblocked"


def test_get_blocks_when_empty_then_unblocks_on_put() -> None:
    q: BoundedQueue[int] = BoundedQueue(maxsize=2)

    got: list[int] = []

    def consumer() -> None:
        got.append(q.get())

    t = threading.Thread(target=consumer, daemon=True)
    t.start()
    time.sleep(0.05)
    assert got == [], "get should still be blocked"

    q.put(99)
    t.join(timeout=1.0)
    assert got == [99]


def test_put_timeout_raises() -> None:
    q: BoundedQueue[int] = BoundedQueue(maxsize=1)
    q.put(1)  # fill it
    with pytest.raises(TimeoutError):
        q.put(2, timeout=0.05)


def test_get_timeout_raises() -> None:
    q: BoundedQueue[int] = BoundedQueue(maxsize=1)
    with pytest.raises(TimeoutError):
        q.get(timeout=0.05)


def test_concurrent_producers_consumers_correct_under_load() -> None:
    """N producers each push M items; N consumers each pull M items.
    Validate every produced item is consumed exactly once."""
    q: BoundedQueue[int] = BoundedQueue(maxsize=4)
    n_workers = 4
    per_worker = 100
    total = n_workers * per_worker

    produced: list[int] = []
    consumed: list[int] = []
    produced_lock = threading.Lock()
    consumed_lock = threading.Lock()

    def producer(start: int) -> None:
        for i in range(per_worker):
            item = start * per_worker + i
            q.put(item)
            with produced_lock:
                produced.append(item)

    def consumer() -> None:
        for _ in range(per_worker):
            item = q.get()
            with consumed_lock:
                consumed.append(item)

    threads = []
    for i in range(n_workers):
        threads.append(threading.Thread(target=producer, args=(i,)))
        threads.append(threading.Thread(target=consumer))
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(produced) == total
    assert len(consumed) == total
    assert sorted(produced) == sorted(consumed)

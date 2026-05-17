"""Tests for RWLock — including the marquee starvation test."""

from __future__ import annotations

import threading
import time

from threading_sandbox import RWLock


def test_multiple_readers_can_hold_simultaneously() -> None:
    lock = RWLock()
    in_critical = threading.Event()
    proceed = threading.Event()
    second_reader_started = threading.Event()

    def first_reader() -> None:
        with lock.read_lock():
            in_critical.set()
            proceed.wait(timeout=1.0)

    def second_reader() -> None:
        in_critical.wait(timeout=1.0)
        # If RWLock allowed only one reader, this would block until proceed.
        with lock.read_lock():
            second_reader_started.set()

    t1 = threading.Thread(target=first_reader, daemon=True)
    t2 = threading.Thread(target=second_reader, daemon=True)
    t1.start()
    t2.start()

    assert second_reader_started.wait(timeout=0.5), (
        "second reader should not have blocked"
    )
    proceed.set()
    t1.join(timeout=1.0)
    t2.join(timeout=1.0)


def test_writer_excludes_other_writers() -> None:
    lock = RWLock()
    in_writer = threading.Event()
    release = threading.Event()
    second_writer_done = threading.Event()

    def first_writer() -> None:
        with lock.write_lock():
            in_writer.set()
            release.wait(timeout=1.0)

    def second_writer() -> None:
        in_writer.wait(timeout=1.0)
        with lock.write_lock():
            second_writer_done.set()

    t1 = threading.Thread(target=first_writer, daemon=True)
    t2 = threading.Thread(target=second_writer, daemon=True)
    t1.start()
    t2.start()

    time.sleep(0.05)
    assert not second_writer_done.is_set(), "second writer should be blocked"

    release.set()
    t1.join(timeout=1.0)
    t2.join(timeout=1.0)
    assert second_writer_done.is_set(), "second writer should have acquired"


def test_writer_excludes_concurrent_readers() -> None:
    lock = RWLock()
    in_writer = threading.Event()
    release = threading.Event()
    reader_got_in = threading.Event()

    def writer() -> None:
        with lock.write_lock():
            in_writer.set()
            release.wait(timeout=1.0)

    def reader() -> None:
        in_writer.wait(timeout=1.0)
        with lock.read_lock():
            reader_got_in.set()

    t1 = threading.Thread(target=writer, daemon=True)
    t2 = threading.Thread(target=reader, daemon=True)
    t1.start()
    t2.start()

    time.sleep(0.05)
    assert not reader_got_in.is_set(), "reader should not enter during a write"

    release.set()
    t1.join(timeout=1.0)
    t2.join(timeout=1.0)
    assert reader_got_in.is_set(), "reader should acquire after writer releases"


# ============================================================
# The marquee test: writer must not starve under continuous reader load
# ============================================================


def test_writer_does_not_starve_under_continuous_reader_load() -> None:
    """Spawn N readers in tight loops; assert a single writer acquires within
    a bounded time. On a naive RWLock without `_writers_waiting`, this test
    FAILS — the writer never gets in.

    Use ``threading.Barrier`` so all readers are running before the writer
    starts; otherwise the writer might race ahead of the readers.
    """
    lock = RWLock()
    n_readers = 10
    barrier = threading.Barrier(n_readers + 1)  # +1 for the writer
    stop = threading.Event()

    def reader() -> None:
        barrier.wait()
        while not stop.is_set():
            with lock.read_lock():
                time.sleep(0.01)  # hold the read lock briefly

    threads = [
        threading.Thread(target=reader, daemon=True) for _ in range(n_readers)
    ]
    for t in threads:
        t.start()

    barrier.wait()  # release everyone simultaneously
    start = time.monotonic()
    with lock.write_lock():
        elapsed = time.monotonic() - start
    stop.set()
    for t in threads:
        t.join(timeout=1.0)

    # On a correct RWLock, the writer should acquire within a small bounded
    # time after each currently-holding reader drops. With 10 readers each
    # holding for ~10ms, the writer waits ~10ms in the worst case.
    # We give a generous 2.0s budget to absorb scheduler jitter.
    assert elapsed < 2.0, (
        f"writer waited {elapsed:.2f}s — naive RWLock without writers_waiting?"
    )


# Manual falsification: to verify the starvation test discriminates correct
# from incorrect implementations, comment out the `_writers_waiting` check in
# RWLock.acquire_read (the `... and self._writers_waiting == 0` clause), then
# re-run this test. The marquee `test_writer_does_not_starve_under_continuous_
# reader_load` should fail with a 2-second timeout. Restore the check; the
# test passes again. That two-state demonstration is the deliverable.

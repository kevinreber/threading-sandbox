"""Readers-writer lock with starvation prevention.

Many readers may hold the lock simultaneously; only one writer at a time,
and no readers concurrent with a writer.

The textbook "naive" readers-writer lock allows *writer starvation* — a
continuous stream of incoming readers can prevent a waiting writer from
ever acquiring. The fix here is the ``_writers_waiting`` counter: when any
writer is waiting, new readers block. That bounds the writer's wait time
to (at most) however long the currently-holding readers take to finish.
"""

from __future__ import annotations

import threading
from types import TracebackType


class RWLock:
    """Readers-writer lock with writer-priority on a pending writer.

    Use the context-manager helpers :meth:`read_lock` and :meth:`write_lock`
    for the common case::

        lock = RWLock()
        with lock.read_lock():
            ...   # multiple readers may be here simultaneously
        with lock.write_lock():
            ...   # exclusive; readers blocked while a writer holds
    """

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._readers = 0
        self._writer = False
        self._writers_waiting = 0  # the load-bearing field

    def acquire_read(self) -> None:
        with self._cond:
            # Block new readers when any writer is waiting — prevents
            # starvation of writers under a continuous read stream.
            self._cond.wait_for(
                lambda: not self._writer and self._writers_waiting == 0
            )
            self._readers += 1

    def release_read(self) -> None:
        with self._cond:
            self._readers -= 1
            if self._readers == 0:
                self._cond.notify_all()

    def acquire_write(self) -> None:
        with self._cond:
            self._writers_waiting += 1
            try:
                self._cond.wait_for(
                    lambda: not self._writer and self._readers == 0
                )
                self._writer = True
            finally:
                self._writers_waiting -= 1

    def release_write(self) -> None:
        with self._cond:
            self._writer = False
            self._cond.notify_all()

    def read_lock(self) -> "_ReadLockCtx":
        return _ReadLockCtx(self)

    def write_lock(self) -> "_WriteLockCtx":
        return _WriteLockCtx(self)


class _ReadLockCtx:
    def __init__(self, lock: RWLock) -> None:
        self._lock = lock

    def __enter__(self) -> None:
        self._lock.acquire_read()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self._lock.release_read()


class _WriteLockCtx:
    def __init__(self, lock: RWLock) -> None:
        self._lock = lock

    def __enter__(self) -> None:
        self._lock.acquire_write()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self._lock.release_write()

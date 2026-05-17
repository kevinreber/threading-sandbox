# threading-sandbox

Two threading primitives implemented from first principles, with an emphasis on the **failure modes** rather than the happy path.

This is a learning sandbox, not a published package. The interesting artifact is the test suite — particularly the writer-starvation test in `tests/test_rwlock.py`, which discriminates a correct readers-writer lock from a naive one.

## Primitives

### `BoundedQueue[T]`

FIFO queue with a maximum size. `put` blocks when full; `get` blocks when empty. Built on `threading.Condition`.

```python
from threading_sandbox import BoundedQueue

q: BoundedQueue[int] = BoundedQueue(maxsize=10)
q.put(42)
value = q.get()  # 42
```

**What it teaches:** producer/consumer coordination with backpressure. A slow consumer causes producers to block, which keeps memory bounded.

### `RWLock`

Readers-writer lock. Many readers may hold simultaneously; only one writer at a time; no readers concurrent with a writer.

```python
from threading_sandbox import RWLock

lock = RWLock()

with lock.read_lock():
    ...  # multiple readers can be here at once

with lock.write_lock():
    ...  # exclusive
```

**What it teaches:** the difference between a *correct* RWLock and a *naive* one — and how to write a test that demonstrates the difference.

## The writer-starvation test (the point of the repo)

A naive readers-writer lock looks correct in isolation:

```python
# NAIVE — allows writer starvation
def acquire_read(self):
    self._cond.wait_for(lambda: not self._writer)
    self._readers += 1

def acquire_write(self):
    self._cond.wait_for(lambda: not self._writer and self._readers == 0)
    self._writer = True
```

But under a continuous stream of readers, the writer *never gets in* — every time a reader releases, another reader is right there to acquire before the writer's wakeup. The writer is starved.

The fix is a single counter: `_writers_waiting`. When any writer is waiting, new readers block:

```python
# CORRECT — when a writer is queued, new readers stand down
def acquire_read(self):
    self._cond.wait_for(
        lambda: not self._writer and self._writers_waiting == 0
    )
    self._readers += 1
```

The test in `tests/test_rwlock.py::test_writer_does_not_starve_under_continuous_reader_load` spawns 10 readers in a tight loop and asserts the writer acquires within 2 seconds. **It fails on the naive lock.**

### Verifying the test discriminates correct from incorrect implementations

To prove the marquee test is actually doing work (not just trivially passing because the lock happens to be quick):

1. Comment out the `and self._writers_waiting == 0` clause in `acquire_read`.
2. Re-run `uv run pytest -v tests/test_rwlock.py::test_writer_does_not_starve_under_continuous_reader_load`.
3. The test should time out and fail — the writer never gets in within 2 seconds.
4. Restore the check; the test passes again.

That two-state demonstration is the deliverable. The passing test alone doesn't prove much; the *toggle* is what proves the test catches the bug it's named after.

## Running the tests

```bash
uv sync --dev
uv run pytest -v
```

Should finish in well under a second. Both the marquee test and its falsification companion exercise real threads and real timing.

## Why this is in its own repo

The async resilience primitives (`aura-utils`) and the threading primitives serve different worlds — coroutines vs. OS threads — and don't compose well. Keeping them separate makes that clear, and lets each repo stay focused on the patterns relevant to its model.

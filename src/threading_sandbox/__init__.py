"""Threading primitives — learning sandbox.

Two production-flavor primitives implemented from first principles:
- ``BoundedQueue`` — Condition-based producer/consumer queue with backpressure
- ``RWLock`` — readers-writer lock with starvation prevention
"""

from threading_sandbox.bounded_queue import BoundedQueue
from threading_sandbox.rwlock import RWLock

__all__ = ["BoundedQueue", "RWLock"]

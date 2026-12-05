"""Thread-based parallelism for imports and verification.

Work is split into *lanes*: items whose write targets overlap are put in the
same lane and run one after another; different lanes run at the same time.
At most ``workers`` Neo4j transactions run at once (:meth:`Executor.slot`).
The first error stops every lane at its next page and is re-raised.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Hashable, Iterable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from typing import TypeVar

T = TypeVar("T")


class Cancelled(Exception):
    """Raised in a lane when another lane failed."""


def partition(items: Sequence[T], keys_of: Callable[[T], Iterable[Hashable]]) -> list[list[T]]:
    """Group items that share a key (transitively); input order is kept everywhere."""
    parent = list(range(len(items)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    owner: dict[Hashable, int] = {}
    for index, item in enumerate(items):
        for key in keys_of(item):
            if key in owner:
                a, b = find(owner[key]), find(index)
                parent[max(a, b)] = min(a, b)
            else:
                owner[key] = index
    lanes: dict[int, list[T]] = {}
    for index, item in enumerate(items):
        lanes.setdefault(find(index), []).append(item)
    return list(lanes.values())


class Executor:
    def __init__(self, workers: int = 1) -> None:
        if workers < 1:
            raise ValueError("workers must be at least 1")
        self.workers = workers
        self._stop = threading.Event()
        self._slots = threading.BoundedSemaphore(workers)
        self._lock = threading.Lock()
        self._first_error: BaseException | None = None
        self._lane_pool: ThreadPoolExecutor | None = None
        self._task_pool: ThreadPoolExecutor | None = None
        if workers > 1:
            self._lane_pool = ThreadPoolExecutor(workers, thread_name_prefix="m2n-lane")
            self._task_pool = ThreadPoolExecutor(workers, thread_name_prefix="m2n-task")

    @property
    def parallel(self) -> bool:
        return self.workers > 1

    def check(self) -> None:
        if self._stop.is_set():
            raise Cancelled()

    @contextmanager
    def slot(self) -> Iterator[None]:
        """Hold one of the ``workers`` slots for a Neo4j transaction."""
        with self._slots:
            yield

    def run_lanes(self, lanes: list[list[T]], fn: Callable[[T], None]) -> None:
        """Run the lanes in parallel (groups of a phase)."""
        self._run(self._lane_pool, lanes, fn)

    def run_tasks(self, lanes: list[list[T]], fn: Callable[[T], None]) -> None:
        """Run the lanes in parallel (specs of one page). Uses its own pool: callers are lane threads."""
        self._run(self._task_pool, lanes, fn)

    def _run(self, pool: ThreadPoolExecutor | None, lanes: list[list[T]], fn: Callable[[T], None]) -> None:
        if pool is None or len(lanes) <= 1:
            for lane in lanes:
                self._lane(lane, fn)
            return
        futures: list[Future[None]] = [pool.submit(self._lane, lane, fn) for lane in lanes]
        wait(futures)
        if self._first_error is not None:
            raise self._first_error
        for future in futures:
            future.result()

    def _lane(self, lane: list[T], fn: Callable[[T], None]) -> None:
        try:
            for item in lane:
                self.check()
                fn(item)
        except Cancelled:
            if not self.parallel:
                raise
        except BaseException as exc:
            with self._lock:
                if self._first_error is None:
                    self._first_error = exc
            self._stop.set()
            raise

    def close(self) -> None:
        self._stop.set()
        for pool in (self._lane_pool, self._task_pool):
            if pool is not None:
                pool.shutdown(wait=True, cancel_futures=True)

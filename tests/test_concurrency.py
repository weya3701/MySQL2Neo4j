import threading
import time

import pytest

from neo4jmodels.concurrency import Executor, partition


def test_partition_joins_items_sharing_keys_transitively():
    items = ["a", "b", "c", "d", "e"]
    keys = {"a": {1}, "b": {2}, "c": {1, 3}, "d": {3}, "e": set()}
    assert partition(items, keys.__getitem__) == [["a", "c", "d"], ["b"], ["e"]]
    assert partition([], lambda x: {x}) == []


def test_lanes_run_in_parallel_and_items_of_a_lane_in_order():
    executor = Executor(3)
    barrier = threading.Barrier(3, timeout=5)
    order: list[str] = []

    def work(item: str) -> None:
        if item.endswith("1"):
            barrier.wait()  # only passes if three lanes run at the same time
        order.append(item)

    try:
        executor.run_lanes([["a1", "a2"], ["b1", "b2"], ["c1"]], work)
    finally:
        executor.close()
    assert order.index("a1") < order.index("a2") and order.index("b1") < order.index("b2")


def test_single_worker_is_sequential():
    executor = Executor(1)
    order: list[int] = []
    executor.run_lanes([[1, 2], [3]], order.append)
    executor.run_tasks([[4], [5]], order.append)
    executor.close()
    assert order == [1, 2, 3, 4, 5]


def test_first_error_stops_other_lanes_and_is_raised():
    executor = Executor(2)
    done: list[int] = []

    def work(item: int) -> None:
        if item == 0:
            raise KeyError("boom")
        time.sleep(0.01)
        done.append(item)

    try:
        with pytest.raises(KeyError, match="boom"):
            executor.run_lanes([[0], list(range(1, 200))], work)
    finally:
        executor.close()
    assert len(done) < 199


def test_slots_limit_concurrent_transactions():
    executor = Executor(2)
    lock = threading.Lock()
    active = peak = 0

    def work(_: int) -> None:
        nonlocal active, peak
        with executor.slot():
            with lock:
                active += 1
                peak = max(peak, active)
            time.sleep(0.02)
            with lock:
                active -= 1

    try:
        executor.run_lanes([[i] for i in range(6)], work)
    finally:
        executor.close()
    assert peak == 2


def test_workers_must_be_positive():
    with pytest.raises(ValueError):
        Executor(0)

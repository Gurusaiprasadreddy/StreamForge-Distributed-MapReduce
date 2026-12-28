"""The Lua scripts, driven step by step without any worker process."""
import pytest

from streamforge.store import partition_of


def start(store, chunks=2, partitions=2, job="wordcount"):
    job_id = store.submit(job, {"type": "generator"}, partitions=partitions)
    for i in range(chunks):
        assert store.add_chunk(job_id, str(i), str(i + 1), ["a b"]) == 0
    return job_id


def maps_then_reduces(store, job_id, outputs, partitions=2):
    for _ in outputs:
        t = store.next_task("map", "w1")
        assert store.commit_map(t, outputs[t.n], partitions, 1)


def test_partitioning_is_stable_across_processes():
    assert partition_of("hello", 1000) == 870   # crc32("hello") % 1000


def test_same_map_task_counts_once(store):
    job = start(store)
    t = store.next_task("map", "w1")
    assert store.commit_map(t, {"a": 1}, 2, 5) is True
    assert store.commit_map(t, {"a": 1}, 2, 5) is False
    info = store.job(job)
    assert (info["maps_done"], info["duplicates"]) == ("1", "1")


def test_reduce_waits_for_every_map_and_for_the_seal(store):
    job = start(store)
    t1, t2 = store.next_task("map", "w1"), store.next_task("map", "w2")
    store.seal(job, "2", last=True)
    store.commit_map(t1, {"a": 1}, 2, 1)
    assert store.next_task("reduce", "w1") is None
    store.commit_map(t2, {"a": 1}, 2, 1)
    assert store.r.xlen("sf:q:reduce") == 2


def test_dead_workers_late_commit_is_rejected(store):
    start(store, chunks=1)
    old = store.next_task("map", "zombie")
    assert store.requeue("map", old.entry_id, "died") == 1
    assert store.requeue("map", old.entry_id, "died") == 0      # two leaders cannot requeue twice
    new = store.next_task("map", "w2")
    assert (new.n, new.attempt) == (old.n, 2)
    assert store.commit_map(new, {"a": 1}, 2, 1) is True
    assert store.commit_map(old, {"a": 1}, 2, 1) is False


def test_late_reduce_commit_after_the_window_closed(store):
    job = start(store, chunks=1, partitions=1)
    store.seal(job, "1", last=True)
    store.commit_map(store.next_task("map", "w1"), {"a": 3}, 1, 1)
    t = store.next_task("reduce", "w1")
    assert store.load_partition(t) == [{"a": 3}]
    assert store.commit_reduce(t, {"a": 3}, "sum", 1) is True
    assert store.commit_reduce(t, {"a": 3}, "sum", 1) is False
    assert store.load_partition(t) is None
    assert store.results(job) == {"a": 3}
    assert store.job(job)["status"] == "completed"
    assert not list(store.r.scan_iter("sf:j:*:chunk:*")) and not list(store.r.scan_iter("sf:j:*:mo:*"))


def test_only_one_backup_per_task(store):
    start(store, chunks=1)
    t = store.next_task("map", "w1")
    assert [store.backup("map", t.entry_id), store.backup("map", t.entry_id)] == [1, 0]
    copy = store.next_task("map", "w2")
    assert copy.spec == "1" and copy.n == t.n


def test_job_fails_after_the_last_attempt(store):
    job = start(store, chunks=1)
    codes = [store.requeue("map", store.next_task("map", "w1").entry_id, "boom") for _ in range(4)]
    assert codes == [1, 1, 1, 2]
    assert store.job(job)["status"] == "failed" and "boom" in store.job(job)["error"]


def test_replaced_coordinator_cannot_add_input_twice(store):
    job = start(store, chunks=1)
    assert store.add_chunk(job, "0", "1", ["a b"]) == -1
    assert store.seal(job, "0") == 0
    assert store.job(job)["records_in"] == "1"


@pytest.mark.parametrize("second,expected", [(-9.5, -4.0), (7.25, 7.25)])
def test_max_merges_across_windows(store, second, expected):
    job = start(store, chunks=0, partitions=1, job="maxtemp")
    for i, v in enumerate([-4.0, second]):
        store.add_chunk(job, str(i), str(i + 1), ["x"])
        store.seal(job, str(i + 1), last=i == 1)
        store.commit_map(store.next_task("map", "w"), {"Pune": v}, 1, 1)
        store.commit_reduce(store.next_task("reduce", "w"), {"Pune": v}, "max", 1)
    assert store.results(job) == {"Pune": expected}


def test_empty_input_completes(store):
    job = start(store, chunks=0)
    store.seal(job, "0", last=True)
    assert store.job(job)["status"] == "completed"

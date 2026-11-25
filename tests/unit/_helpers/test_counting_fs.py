# Copyright 2025-2026 EUMETSAT
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import contextlib
import random
import threading
import time
from functools import partial
from pathlib import Path
from typing import Any, cast

import pytest

from firecube.core.filesystem import create_filesystem
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.core.filesystem.obstore_backend import ObstoreAtomicWriter, ObstoreFilesystem
from firecube.core.storage.uri import StorageUri
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import CountingFilesystem, count_driver_requests
from tests.unit._helpers.stepping_fs import Scheduler, SteppingFilesystem, histories


def test_counting_filesystem_ls_counts_once(
    counting_local_fs: tuple[Any, Any],
    tmp_path: Path,
) -> None:
    counting_fs, _ = counting_local_fs
    for idx in range(3):
        (tmp_path / f"file-{idx}.txt").write_text(f"payload-{idx}", encoding="utf-8")

    listing = counting_fs.ls(StorageUri.from_local_path(tmp_path))

    assert len(listing) == 3
    assert counting_fs.counts["ls"] == 1


def test_counting_filesystem_round_trips_bytes(
    counting_local_fs: tuple[Any, Any],
    tmp_path: Path,
) -> None:
    counting_fs, _ = counting_local_fs
    uri = StorageUri.from_local_path(tmp_path / "payload.bin")
    payload = b"counting-filesystem-pass-through"

    with counting_fs.open(uri, "wb") as handle:
        handle.write(payload)

    assert counting_fs.read_bytes(uri) == payload
    assert counting_fs.exists(uri)
    assert counting_fs.counts["open"] == 1
    assert counting_fs.counts["exists"] == 1


def test_counting_filesystem_reset_clears_counters(
    counting_local_fs: tuple[Any, Any],
    tmp_path: Path,
) -> None:
    counting_fs, _ = counting_local_fs
    uri = StorageUri.from_local_path(tmp_path / "payload.bin")

    counting_fs.exists(uri)
    counting_fs.reset()

    assert counting_fs.counts == {"ls": 0, "exists": 0, "open": 0, "rm": 0, "write_atomic": 0}


def test_counting_filesystem_counts_reads_and_conditional_writes_symptom_p23_counter_reads(
    counting_local_fs: tuple[Any, Any],
    tmp_path: Path,
) -> None:
    counting_fs, _ = counting_local_fs
    root = StorageUri.from_local_path(tmp_path)
    entry = root.join("entry.json")
    source = tmp_path / "source.bin"
    source.write_bytes(b"source")

    counting_fs.makedirs(root.join("shard"))
    validator = counting_fs.create_if_absent(entry, b"one")
    assert counting_fs.read_snapshot(entry)[0] == b"one"
    validator = counting_fs.compare_replace(entry, validator, b"two")
    counting_fs.compare_delete(entry, validator)
    counting_fs.put(StorageUri.from_local_path(source), root.join("copy.bin"))
    counting_fs.read_bytes(root.join("copy.bin"))
    counting_fs.hash_object(root.join("copy.bin"))
    counting_fs.find(root)
    counting_fs.isdir(root)
    counting_fs.info(root.join("copy.bin"))

    names = (
        *("makedirs", "create_if_absent", "read_snapshot", "compare_replace", "compare_delete"),
        *("put", "read_bytes", "hash_object", "find", "isdir", "info"),
    )
    assert {name: counting_fs.counts.get(name, 0) for name in names} == dict.fromkeys(names, 1)


def test_counting_filesystem_loses_no_counts_across_threads_symptom_p23_counter_threads(
    tmp_path: Path,
) -> None:
    # The obstore local makedirs does no I/O, so each call is short enough for the threads to
    # interleave inside the counter update; 16 threads of 60000 calls each lost counts every time.
    binding = make_test_binding(tmp_path, product="store", driver="obstore")
    counting_fs = CountingFilesystem(create_filesystem(binding))
    uri = StorageUri.from_local_path(tmp_path)
    threads, calls = 16, 60_000

    def hammer() -> None:
        for _ in range(calls):
            counting_fs.makedirs(uri)

    workers = [threading.Thread(target=hammer) for _ in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()

    assert counting_fs.counts["makedirs"] == threads * calls


@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_counting_filesystem_records_listed_names_symptom_p23_counter_names(
    tmp_path: Path, driver: str
) -> None:
    store = tmp_path / "store"
    store.mkdir()
    for name in ("a.json", "b.json", "c.json"):
        (store / name).write_text("{}", encoding="utf-8")
    binding = make_test_binding(tmp_path, product="store", driver=driver)  # type: ignore[arg-type]
    counting_fs = CountingFilesystem(create_filesystem(binding))
    uri = StorageUri.from_local_path(store)

    counting_fs.ls(uri)
    counting_fs.find(uri)

    recorded = [
        (method, sorted(Path(str(n)).name for n in names)) for method, names in counting_fs.listed
    ]
    expected = ["a.json", "b.json", "c.json"]
    assert recorded == [("ls", expected), ("find", expected)]
    assert [len(names) for _, names in counting_fs.listed] == [3, 3]
    counting_fs.reset()
    assert counting_fs.listed == []


@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_count_driver_requests_records_listed_names_symptom_p23_counter_names(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, driver: str
) -> None:
    store = tmp_path / "store"
    store.mkdir()
    for name in ("a.json", "b.json", "c.json"):
        (store / name).write_text("{}", encoding="utf-8")
    classes = {
        "fsspec": (FsspecFilesystem, FsspecAtomicWriter),
        "obstore": (ObstoreFilesystem, ObstoreAtomicWriter),
    }[driver]
    log = count_driver_requests(monkeypatch, *classes)
    binding = make_test_binding(tmp_path, product="store", driver=driver)  # type: ignore[arg-type]
    fs = cast("FsspecFilesystem | ObstoreFilesystem", create_filesystem(binding))
    uri = StorageUri.from_local_path(store)

    fs.ls(uri)
    fs.find(uri)

    recorded = [(method, sorted(Path(n).name for n in names)) for method, names in log.listed]
    expected = ["a.json", "b.json", "c.json"]
    assert recorded == [("ls", expected), ("find", expected)]
    assert [len(names) for _, names in log.listed] == [3, 3]
    log.clear()
    assert log.listed == []


# --- the scheduler of stepping_fs.py must earn trust before a test relies on it ------------------


class _Probe:
    """A filesystem double that records the calls that are in flight at once."""

    def __init__(self) -> None:
        self.inflight = self.peak = 0
        self.order: list[str] = []
        self.slow: dict[str, float] = {}

    def touch(self, name: str) -> None:
        self.inflight, self.peak = self.inflight + 1, max(self.peak, self.inflight + 1)
        time.sleep(self.slow.get(name, 0.01))
        self.order.append(name)
        self.inflight -= 1


def _toy_actors(fs: Any, schedule: str) -> dict[str, Any]:
    return {n: (lambda n=n: [fs.touch(f"{n}{i}") for i in range(schedule.count(n))]) for n in "AB"}


@pytest.mark.parametrize("schedule", ["AB", "BA", "ABABAB", "BAABBA"])
def test_stepping_scheduler_serialises_and_orders_calls_of_two_threads(schedule: str) -> None:
    probe = _Probe()
    free = [threading.Thread(target=probe.touch, args=(n,)) for n in "AB"]
    [t.start() for t in free]
    [t.join() for t in free]
    assert probe.peak == 2, "the probe cannot see overlap, so the check below proves nothing"
    probe.peak, probe.order, sch = 0, [], Scheduler()

    sch.run(tuple(schedule), _toy_actors(SteppingFilesystem(probe, sch), schedule))

    assert probe.peak == 1
    assert probe.order == [f"{n}{schedule[:i].count(n)}" for i, n in enumerate(schedule)]


def test_stepping_scheduler_releases_a_heartbeat_loop_one_wait_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sch, probe, stop = Scheduler(), _Probe(), threading.Event()
    SteppingFilesystem.install(monkeypatch, sch, FsspecFilesystem, FsspecAtomicWriter)
    fs = SteppingFilesystem(probe, sch)

    def beat() -> None:
        while not stop.wait(30):  # a real wait of 30 s unless the scheduler answers it
            fs.touch("b")

    for history in (1, 2):  # the second must not inherit the end of the first
        sch.begin()
        with sch.adopting("beat"):
            loop = threading.Thread(target=beat)
            loop.start()

        trace = sch.run(["beat"] * 3, {})  # the fourth step, a touch, is drained and traced

        assert [label for _, label in trace] == ["tick", "touch b", "tick", "touch b"], history
        assert not loop.is_alive() and len(probe.order) == 2 * history, "it stops after max_ticks"


def test_stepping_scheduler_waits_for_a_slow_call_and_unwinds_on_a_failed_observer() -> None:
    probe, sch = _Probe(), Scheduler()
    probe.slow["A"] = 0.45  # longer than the patience of the scheduler
    fs = SteppingFilesystem(probe, sch)

    sch.run(["A", "B"], {n: partial(fs.touch, n) for n in "AB"})

    assert probe.peak == 1 and probe.order == ["A", "B"]

    def watching(actor: str, label: str) -> None:
        raise ValueError(label)

    threads = threading.active_count()
    with pytest.raises(ValueError, match="touch A"):
        sch.run(["A"], {"A": lambda: [fs.touch("A"), fs.touch("B")]}, watching)
    assert threading.active_count() == threads and probe.order[-2:] == ["A", "B"]


def test_stepping_histories_catch_a_check_then_act_that_compare_and_swap_survives(
    tmp_path: Path,
) -> None:
    # Toy actors take one slot; the invariant, of the same shape as the row's, is one winner per
    # slot. A check then a write is 2 steps each, 6 histories; the slot goes to both exactly when
    # both checks come before either write, that is when the first two steps name both actors. A
    # conditional create is 1 step each and never gives the slot to both.
    sch = Scheduler()
    fs = SteppingFilesystem(create_filesystem(make_test_binding(tmp_path, product="s")), sch)

    def check_then_write(slot: StorageUri, name: str, won: list[str]) -> None:
        if not fs.exists(slot):
            with fs.open(slot, "wb") as handle:
                handle.write(name.encode())
            won.append(name)

    def conditional_create(slot: StorageUri, name: str, won: list[str]) -> None:
        with contextlib.suppress(Exception):
            fs.create_if_absent(slot, name.encode())
            won.append(name)

    def winners(take: Any, steps: int) -> set[tuple[str, ...]]:
        both = set()
        for index, schedule in enumerate(histories({"A": steps, "B": steps}, random.Random(1))):
            slot, won = StorageUri.from_local_path(tmp_path / f"{take.__name__}-{index}"), []
            sch.run(schedule, {n: partial(take, slot, n, won) for n in "AB"})
            both |= {schedule} if len(won) == 2 else set()
        return both

    every = set(histories({"A": 2, "B": 2}, random.Random(1)))
    assert len(every) == 6
    assert winners(check_then_write, 2) == {s for s in every if set(s[:2]) == {"A", "B"}}
    assert winners(conditional_create, 1) == set()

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

import threading
from pathlib import Path
from typing import Any

import pytest

from firecube.core.filesystem import create_filesystem
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.core.filesystem.obstore_backend import ObstoreAtomicWriter, ObstoreFilesystem
from firecube.core.storage.uri import StorageUri
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import CountingFilesystem, count_driver_requests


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
    fs = create_filesystem(binding)
    uri = StorageUri.from_local_path(store)

    fs.ls(uri)
    fs.find(uri)

    recorded = [(method, sorted(Path(n).name for n in names)) for method, names in log.listed]
    expected = ["a.json", "b.json", "c.json"]
    assert recorded == [("ls", expected), ("find", expected)]
    assert [len(names) for _, names in log.listed] == [3, 3]
    log.clear()
    assert log.listed == []

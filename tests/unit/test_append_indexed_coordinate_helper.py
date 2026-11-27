# Copyright 2025-2026 EUMETSAT
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Indexed append-coordinate reads preserve timestamp order and precision."""

from __future__ import annotations

import copy
import logging
import re
from collections import Counter
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import xarray as xr
import zarr
from zarr.abc.store import ByteRequest
from zarr.core.buffer import Buffer, BufferPrototype
from zarr.storage import LocalStore, WrapperStore

from firecube.core.filesystem import store_factory
from firecube.ingestor.errors import InsertRefusedError
from firecube.ingestor.runtime.zarr import append as append_module
from firecube.ingestor.runtime.zarr.append_failure import AppendBatchFailed
from firecube.ingestor.runtime.zarr.append_order import AppendOrder
from firecube.ingestor.runtime.zarr.append_services import (
    AppendResumeService,
    IndexedAppendCoordinate,
)
from firecube.ingestor.runtime.zarr.resume_cache import (
    clear_resume_cache,
    get_resume_cache_entry,
    put_resume_cache_entry,
)
from firecube.plugin_sdk import ExecutionParams, GenericZarrIngestor, PluginContext
from tests.helpers.storage import local_zarr_handle, make_local_session, make_test_context

pytestmark = pytest.mark.unit


def _make_service() -> AppendResumeService:
    return AppendResumeService(
        read_source_uri=None,
        read_storage_options=None,
        resume_existing=False,
        append_dim="timestamp",
        chunk_shape=None,
        shard_shape=None,
        sharding=False,
        logger=logging.getLogger("test-indexed-coord"),
        state_var_name="firecube_timestamp_state",
    )


def _open_group_with_coord(
    tmp_path: Path,
    *,
    times: np.ndarray,
    state: np.ndarray | None = None,
    append_dim: str = "timestamp",
    state_array_name: str = "firecube_timestamp_state",
) -> zarr.Group:
    store_path = tmp_path / "store.zarr"
    root = zarr.open_group(store=LocalStore(store_path), mode="w", zarr_format=3)
    n = int(times.shape[0])
    time_arr = root.create_array(
        append_dim,
        shape=(n,),
        dtype=times.dtype,
        chunks=(max(n, 1),),
    )
    time_arr[:] = times
    state_vals = state if state is not None else np.ones((n,), dtype=np.uint8)
    state_arr = root.create_array(
        state_array_name,
        shape=(n,),
        dtype=np.uint8,
        chunks=(max(n, 1),),
    )
    state_arr[:] = state_vals
    return zarr.open_group(store=LocalStore(store_path), mode="r", zarr_format=3)


def test_unique_sorted_populates_index_map(tmp_path: Path) -> None:
    times = np.array(
        ["2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-01-01T02:00:00"],
        dtype="datetime64[s]",
    )
    group = _open_group_with_coord(tmp_path, times=times)
    svc = _make_service()

    result = svc.read_indexed_append_coordinate(group, "timestamp")

    assert isinstance(result, IndexedAppendCoordinate)
    assert result.is_sorted is True
    assert result.duplicate_diagnostics == []
    assert len(result.value_to_index) == 3
    for i, v in enumerate(times.tolist()):
        assert result.value_to_index[v] == i


def test_duplicates_empty_map_with_diagnostics(tmp_path: Path) -> None:
    times = np.array(
        [
            "2024-01-01T00:00:00",
            "2024-01-01T00:00:00",
            "2024-01-01T02:00:00",
        ],
        dtype="datetime64[s]",
    )
    group = _open_group_with_coord(tmp_path, times=times)
    svc = _make_service()

    result = svc.read_indexed_append_coordinate(group, "timestamp")

    assert result.value_to_index == {}
    assert result.duplicate_diagnostics, "expected diagnostics for duplicate slot"
    joined = " | ".join(result.duplicate_diagnostics)
    assert "2024-01-01" in joined
    assert "appears 2x" in joined
    assert "index 0" in joined


def test_nat_flagged(tmp_path: Path) -> None:
    times = np.array(
        ["2024-01-01T00:00:00", "NaT", "2024-01-01T02:00:00"],
        dtype="datetime64[s]",
    )
    group = _open_group_with_coord(tmp_path, times=times)
    svc = _make_service()

    result = svc.read_indexed_append_coordinate(group, "timestamp")

    assert result.value_to_index == {}
    joined = " | ".join(result.duplicate_diagnostics)
    assert "NaT" in joined
    assert "index 1" in joined


def test_unsorted_flagged(tmp_path: Path) -> None:
    times = np.array(
        ["2024-01-01T02:00:00", "2024-01-01T01:00:00", "2024-01-01T00:00:00"],
        dtype="datetime64[s]",
    )
    group = _open_group_with_coord(tmp_path, times=times)
    svc = _make_service()

    result = svc.read_indexed_append_coordinate(group, "timestamp")

    assert result.is_sorted is False
    assert result.duplicate_diagnostics == []
    assert len(result.value_to_index) == 3


def test_state_array_returned(tmp_path: Path) -> None:
    times = np.array(
        ["2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-01-01T02:00:00"],
        dtype="datetime64[s]",
    )
    state = np.array([1, 1, 1], dtype=np.uint8)
    group = _open_group_with_coord(tmp_path, times=times, state=state)
    svc = _make_service()

    result = svc.read_indexed_append_coordinate(group, "timestamp")

    assert result.state.shape == (3,)
    assert result.state.dtype == np.uint8
    assert np.array_equal(result.state, state)


def test_mixed_state_values_preserved(tmp_path: Path) -> None:
    times = np.array(
        [
            "2024-01-01T00:00:00",
            "2024-01-01T01:00:00",
            "2024-01-01T02:00:00",
            "2024-01-01T03:00:00",
        ],
        dtype="datetime64[s]",
    )
    state = np.array([0, 1, 2, 3], dtype=np.uint8)
    group = _open_group_with_coord(tmp_path, times=times, state=state)
    svc = _make_service()

    result = svc.read_indexed_append_coordinate(group, "timestamp")

    assert result.state.dtype == np.uint8
    assert list(result.state.tolist()) == [0, 1, 2, 3]


_TIME_AND_STATE_CHUNK = re.compile(r"^G/(time|firecube_timestamp_state)/c/")
_CHUNK = 2


class _Reads(Counter[str]):
    """Reads by chunk key; ``paused`` stops the count while xarray writes a batch.

    xarray's own append validation reads the first and the last time chunk. Those reads are not
    the append services' whole-array reads that the rows below hold.
    """

    paused = False


class _ReadCountingStore(WrapperStore[Any]):
    """Counts each read of a chunk key of the time coordinate or the state array."""

    def __init__(self, store: Any, reads: _Reads) -> None:
        super().__init__(store)
        self._reads = reads

    def _with_store(self, store: Any) -> _ReadCountingStore:
        return type(self)(store, self._reads)

    def __eq__(self, other: object) -> bool:
        return self._store == getattr(other, "_store", other)

    def _count(self, key: str) -> None:
        if _TIME_AND_STATE_CHUNK.match(key) and not self._reads.paused:
            self._reads[key] += 1

    async def get(
        self, key: str, prototype: BufferPrototype, byte_range: ByteRequest | None = None
    ) -> Buffer | None:
        self._count(key)
        return await super().get(key, prototype, byte_range)

    async def get_partial_values(
        self, prototype: BufferPrototype, key_ranges: Iterable[tuple[str, ByteRequest | None]]
    ) -> list[Buffer | None]:
        key_ranges = list(key_ranges)
        for key, _ in key_ranges:
            self._count(key)
        return await super().get_partial_values(prototype, key_ranges)


class _TimeSeries(GenericZarrIngestor):
    PRODUCT_NAME = "gz_reads"
    name = "gz_reads"
    time_dim_name = "time"

    def discover_source_files(self, ctx: PluginContext) -> list[int]:
        return list(ctx.option("x_slots"))

    def get_batch_groups(self, items: Sequence[Any], ctx: PluginContext) -> list[str]:
        return ["G"]

    def build_dataset(self, group: str, items: list[int], ctx: PluginContext) -> xr.Dataset:
        unit = ctx.option("x_unit", "ms")
        times = np.datetime64("2024-01-01", "ns") + np.asarray(items).astype(f"timedelta64[{unit}]")
        ds = xr.Dataset(
            {"value": (("time", "x"), np.ones((len(items), 2)))},
            coords={"time": times, "x": [0, 1]},
        )
        since = "seconds" if unit == "s" else "nanoseconds"
        ds["time"].encoding.update(dtype="int64", units=f"{since} since 1970-01-01")
        return ds


def _ingest(
    root: Path,
    slots: list[int],
    *,
    batch_size: int,
    ingestor: GenericZarrIngestor | None = None,
    write_mode: str = "direct",
    **options: Any,
) -> None:
    ctx = make_test_context(
        root,
        product="gz_reads.zarr",
        options={
            "x_slots": slots,
            "pipeline_workers": 1,
            "pipeline_batch_size": batch_size,
            "no_progress": True,
            "zarr_chunk_shape": {"time": _CHUNK, "x": 2},
            **options,
        },
        execution=ExecutionParams(write_mode=write_mode),  # pyright: ignore[reportArgumentType]
    )
    (ingestor or _TimeSeries()).run(ctx)


def _chunk_reads_of_an_append(
    root: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    stored_chunks: int,
    batches: int,
    option: str,
    write_mode: str = "direct",
) -> Counter[str]:
    """Reads of each time-coordinate and state-array chunk key by one GenericZarr append run.

    The store holds ``stored_chunks`` full chunks. The run appends five chunks of new slots in
    ``batches`` batches; ``force_reingest`` also re-ingests the last stored chunk. Every write is
    chunk-aligned, so no write reads a chunk back to merge into it.
    """
    root.mkdir()
    stored = stored_chunks * _CHUNK
    _ingest(root, list(range(stored)), batch_size=stored)
    new_slots = 5 * _CHUNK
    first = stored if option == "resume_existing" else stored - _CHUNK
    reads = _Reads()
    real_to_zarr = xr.Dataset.to_zarr

    def to_zarr_unread(self: xr.Dataset, *args: Any, **kwargs: Any) -> Any:
        reads.paused = True
        try:
            return real_to_zarr(self, *args, **kwargs)
        finally:
            reads.paused = False

    monkeypatch.setattr(xr.Dataset, "to_zarr", to_zarr_unread)
    monkeypatch.setattr(
        store_factory,
        "_ComparableLocalStore",
        lambda path, read_only=False: _ReadCountingStore(
            LocalStore(path, read_only=read_only), reads
        ),
    )
    clear_resume_cache()  # a real resume is a new process: no cursor from the run above
    options: dict[str, Any] = {option: True}
    _ingest(
        root,
        list(range(first, first + new_slots)),
        batch_size=new_slots // batches,
        write_mode=write_mode,
        **options,
    )
    return reads


@pytest.mark.parametrize("write_mode", ["direct", "staged"])
@pytest.mark.parametrize("option", ["resume_existing", "force_reingest"])
def test_staged_coordinate_reads_do_not_grow_with_batches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, option: str, write_mode: str
) -> None:
    """In either write mode a run's batches read the time coordinate and state array once, not once per batch."""
    one = _chunk_reads_of_an_append(
        tmp_path / "one",
        monkeypatch,
        stored_chunks=10,
        batches=1,
        option=option,
        write_mode=write_mode,
    )
    five = _chunk_reads_of_an_append(
        tmp_path / "five",
        monkeypatch,
        stored_chunks=10,
        batches=5,
        option=option,
        write_mode=write_mode,
    )
    assert one, "the counting store saw no read of a time or state chunk"
    assert five == one


@pytest.mark.parametrize("stored_chunks", [10, 40])
def test_append_reads_each_stored_time_chunk_once_and_no_state_chunk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stored_chunks: int
) -> None:
    """One run reads each stored time chunk once; no batch overlaps a stored slot, so no state chunk.

    The bound is T/c time chunks plus the state chunks the batches overlap, never 2 x T/c.
    """
    reads = _chunk_reads_of_an_append(
        tmp_path / "store",
        monkeypatch,
        stored_chunks=stored_chunks,
        batches=5,
        option="resume_existing",
    )
    assert reads == Counter({f"G/time/c/{index}": 1 for index in range(stored_chunks)}), dict(reads)


def _slot_times(slots: Iterable[int], unit: str) -> np.ndarray:
    return np.datetime64("2024-01-01", "ns") + np.asarray(list(slots)).astype(
        f"timedelta64[{unit}]"
    )


def test_resume_keeps_slots_another_writer_refilled_in_place_between_batches(
    tmp_path: Path,
) -> None:
    """A resume run must not overwrite slots that a force_reingest run refilled between its batches.

    Slots 4 to 7 are deleted (state 2). Another writer refills slots 4 and 5 in place after the
    first batch: the state and the values change, the metadata does not. The second batch writes
    slots 6 and 7 only, and the other writer's values stay.
    """
    group_path = tmp_path / "gz_reads.zarr"

    class RefillsBetweenBatches(_TimeSeries):
        def build_dataset(self, group: str, items: list[int], ctx: PluginContext) -> xr.Dataset:
            if items[0] == 4:
                other_writer = zarr.open_group(group_path, mode="r+")["G"]
                other_writer["value"][4:6, :] = 9.0  # type: ignore[index]
                other_writer["firecube_timestamp_state"][4:6] = 1  # type: ignore[index]
            return super().build_dataset(group, items, ctx)

    _ingest(tmp_path, list(range(10)), batch_size=10)
    zarr.open_group(group_path, mode="r+")["G"]["firecube_timestamp_state"][4:8] = 2  # type: ignore[index]
    clear_resume_cache()
    _ingest(
        tmp_path,
        list(range(12)),
        batch_size=4,
        ingestor=RefillsBetweenBatches(),
        resume_existing=True,
    )

    stored = zarr.open_group(group_path, mode="r")["G"]
    assert stored["value"][4:8, 0].tolist() == [9.0, 9.0, 1.0, 1.0]  # type: ignore[index]
    assert stored["firecube_timestamp_state"][:].tolist() == [1] * 12  # type: ignore[index]


@pytest.mark.parametrize("unit", ["ms", "s"], ids=["default_encoding", "cf_seconds_since"])
@pytest.mark.parametrize(
    ("option", "stored", "slots"),
    [
        (None, [], list(range(12))),
        ("resume_existing", list(range(4)), list(range(12))),
        ("force_reingest", list(range(6)), list(range(4, 12))),
    ],
    ids=["plain", "resume_existing", "force_reingest"],
)
def test_stored_time_coordinate_has_each_timestamp_once_after_batches(
    tmp_path: Path, option: str | None, stored: list[int], slots: list[int], unit: str
) -> None:
    """The run's cached time coordinate follows its own appends: no duplicate timestamp is stored."""
    if stored:
        _ingest(tmp_path, stored, batch_size=len(stored), x_unit=unit)
        clear_resume_cache()
    options: dict[str, Any] = {option: True} if option else {}
    _ingest(tmp_path, slots, batch_size=2, x_unit=unit, **options)

    ds = xr.open_zarr(tmp_path / "gz_reads.zarr", group="G", consolidated=False)
    times = ds["time"].values
    assert len(set(times.tolist())) == len(times)
    assert times.tolist() == _slot_times(sorted({*stored, *slots}), unit).tolist()


def test_forget_fillable_drops_only_copies_a_seed_can_fill(
    tmp_path: Path,
) -> None:
    """A staging seed can change only a fill-holding copy of its own store; no other copy is read again."""
    reads: Counter[str] = Counter()

    class Counted:
        def __init__(self, name: str, values: list[int]) -> None:
            self.name = name
            self.array = zarr.create_array(
                tmp_path / name, shape=(3,), chunks=(3,), dtype="int64", fill_value=0
            )
            self.array[:] = values

        def __getitem__(self, key: Any) -> Any:
            reads[self.name] += 1
            return self.array[key]

        def __getattr__(self, attr: str) -> Any:
            return getattr(self.array, attr)

    holds = {"a": ("target", [0, 1, 2]), "b": ("target", [1, 2, 3]), "c": ("other", [0, 1, 2])}
    arrays = {name: Counted(name, values) for name, (_, values) in holds.items()}
    cache = AppendOrder().coordinates
    for name, (store, _) in holds.items():
        cache.values(f"file:///{store}", "G", name, arrays[name])
    reads.clear()

    cache.forget_fillable("file:///target")
    for name, (store, _) in holds.items():
        cache.values(f"file:///{store}", "G", name, arrays[name])

    assert reads == Counter({"a": 1})


class _Appends:
    """Direct ``append_time_groups`` calls into one store, sharing an ``AppendOrder`` on request."""

    def __init__(self, root: Path) -> None:
        self.store = root / "cube.zarr"
        self.handle = local_zarr_handle(self.store)

    def __call__(self, slots: list[int], order: AppendOrder | None = None, **flags: Any) -> Any:
        def dataset(group: str, items: Sequence[Any]) -> xr.Dataset:
            times = np.datetime64("2024-01-01", "ns") + np.asarray(items).astype("timedelta64[ms]")
            return xr.Dataset(
                {"value": (("timestamp",), np.ones(len(items)))}, coords={"timestamp": times}
            )

        return append_module.append_time_groups(
            store=str(self.store),
            zarr_store=self.handle,
            session=make_local_session(str(self.store)),
            group_to_timestamps={"G": slots},
            dataset_for_batch=dataset,
            chunk_shape={"timestamp": 2},
            batch_size=2,
            order=order,
            **flags,
        )

    def slots(self) -> list[int]:
        with xr.open_zarr(self.store, group="G", consolidated=False) as stored:
            since = stored["timestamp"].values - np.datetime64("2024-01-01", "ns")
            return (since // np.timedelta64(1, "ms")).tolist()


def test_resume_does_not_skip_timestamps_a_repaired_tail_replaced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tail that another writer's repair truncated and a third writer refilled is not the cached one.

    Writer A caches slots 0 to 3. Writer B holds a stale cursor at 2, force-reingests slot 0, fails
    after its region write, and its repair truncates every array to 2: A's slots 2 and 3 are gone.
    Writer C then appends 10 and 11, so the store has A's length and A's array metadata again. A's
    resume of its own slots 2 and 3 must see that they are not stored and refuse the insert.
    """
    appends = _Appends(tmp_path)
    appends([0, 1])
    key = (str(appends.store), "G", "timestamp")
    stale_cursor = copy.copy(get_resume_cache_entry(key))
    assert stale_cursor is not None
    clear_resume_cache()
    order = AppendOrder()
    appends([2, 3], order=order, resume_existing=True)
    clear_resume_cache()
    put_resume_cache_entry(key, stale_cursor)
    real_write = append_module.write_dataset_to_zarr

    def write_region_then_fail(ds: xr.Dataset, **kwargs: Any) -> Any:
        written = real_write(ds, **kwargs)
        if kwargs.get("region") is not None:
            raise RuntimeError("injected failure after the region write")
        return written

    monkeypatch.setattr(append_module, "write_dataset_to_zarr", write_region_then_fail)
    with pytest.raises(AppendBatchFailed) as failed:
        appends([0], force_reingest=True)
    assert failed.value.outcome.repair.truncated_to == 2
    monkeypatch.undo()
    clear_resume_cache()
    appends([10, 11])
    clear_resume_cache()

    with pytest.raises(InsertRefusedError):
        appends([2, 3], order=order, resume_existing=True)


def test_reused_order_sees_slots_another_writer_appended(
    tmp_path: Path,
) -> None:
    """A time copy from before an external append is dropped: the resume skips the stored slots."""
    appends = _Appends(tmp_path)
    appends([0, 1])
    order = AppendOrder()
    appends([2, 3], order=order, resume_existing=True)
    clear_resume_cache()
    appends([4, 5])
    clear_resume_cache()

    result = appends([4, 5], order=order, resume_existing=True)

    assert result["timestamps_skipped"] == 2
    assert appends.slots() == [0, 1, 2, 3, 4, 5]


def test_reused_order_drops_the_copy_of_a_failed_batch_once_its_tail_is_repaired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The copy that includes a failed batch's slots is dropped once the tail is truncated.

    The failed batch appends slots 4 and 5 and its repair cuts them off. Another writer then
    appends 10 and 11, which restores the length the copy had with 4 and 5 in it. A resume of
    slots 4 and 5 is an insert before slot 10 and must be refused, not skipped as stored.
    """
    appends = _Appends(tmp_path)
    appends([0, 1])
    order = AppendOrder()
    appends([2, 3], order=order, resume_existing=True)

    def fail_the_integrity_check(**kwargs: Any) -> None:
        raise RuntimeError("injected failure after the append was recorded")

    monkeypatch.setattr(append_module, "_check_and_record", fail_the_integrity_check)
    with pytest.raises(AppendBatchFailed):
        appends([4, 5], order=order, resume_existing=True)
    monkeypatch.undo()
    clear_resume_cache()
    appends([10, 11])
    clear_resume_cache()

    with pytest.raises(InsertRefusedError):
        appends([4, 5], order=order, resume_existing=True)

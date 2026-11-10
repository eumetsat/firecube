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

"""Copy the payload of each source array into the target, each unit by its own worker."""

from __future__ import annotations

import functools
import json
import posixpath
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import numpy as np

from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.layout import (
    SCRATCH_CODECS,
    ArrayPlan,
    ResolvedArrayLayout,
    Strategy,
    region_units,
    unit_count,
    unit_region,
    worker_of,
    worker_units,
)
from firecube.maintenance.zarr.rechunk.guarantee import _GUARANTEE_VERSIONS, _product_objects
from firecube.maintenance.zarr.rechunk.plan import _dump, _target_array_document, _thaw
from firecube.maintenance.zarr.rechunk.source import _V3_NODE, _memory_handle, _pinned_store
from firecube.maintenance.zarr.rechunk.workers import _run_workers

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.core.storage.session import StorageSession
    from firecube.maintenance.zarr.rechunk.guarantee import _Guarantee
    from firecube.maintenance.zarr.rechunk.journal import _Journal
    from firecube.maintenance.zarr.rechunk.plan import _Document, _Planned
    from firecube.maintenance.zarr.rechunk.source import _SourceArray
    from firecube.maintenance.zarr.rechunk.workers import _Guard


def _bound_handle(documents: Mapping[str, bytes], zarr_format: int, store: Any, path: str) -> Any:
    """Return an array handle with the metadata of *documents* over *store* at *path*.

    No document is read from or written to *store*: the copy writes payload before the
    documents exist, and reads the source through the documents its release names.
    """
    from zarr.storage import StorePath

    handle = _memory_handle(documents, zarr_format)
    inner = handle.async_array
    bound = type(inner)(
        metadata=inner.metadata, store_path=StorePath(store, path), config=inner.config
    )
    return type(handle)(bound)


def _zarr_store(session: StorageSession, uri: StorageUri, *, mode: str) -> Any:
    """Open the Zarr store at *uri* through the session's driver."""
    from zarr.storage import FsspecStore

    handle = session.zarr.create_store(uri, mode=mode)
    store = handle.store
    if isinstance(store, str):
        store = FsspecStore.from_url(
            store, storage_options=handle.storage_options, read_only=mode == "r"
        )
    return store


def _keeps_nan_bits(data: np.ndarray[Any, Any], fill: Any) -> bool:
    """Whether a unit holds a NaN whose bits differ from a NaN fill.

    Zarr drops a chunk whose cells all equal the fill with NaN equal to NaN, which would
    replace such a NaN with the fill's bits; such a unit keeps its empty chunks.
    """
    if data.dtype.kind != "f" or data.size == 0:
        return False
    fill_value = np.asarray(fill, dtype=data.dtype)
    if not np.isnan(fill_value):
        return False
    nans = np.isnan(data)
    if not nans.any():
        return False
    bits = np.dtype(f"u{data.dtype.itemsize}")
    values = np.ascontiguousarray(data).view(bits)[np.ascontiguousarray(nans)]
    return bool((values != fill_value.reshape(()).view(bits)).any())


@dataclass(frozen=True)
class _Writer:
    """Writes whole units of one array through `guarded_write`.

    With ``every_chunk`` every unit is stored, all-fill ones included: a null v2 fill
    leaves an absent chunk undefined.
    """

    arr: Any
    path: str
    store_id: str
    every_chunk: bool = False

    def write(self, region: Sequence[tuple[int, int]], data: np.ndarray[Any, Any]) -> None:
        from firecube.core.zarr.guard.guarded_write import guarded_write
        from firecube.core.zarr.guard.unit_ownership import WriteFootprint

        box = tuple((int(start), int(stop)) for start, stop in region)
        selection = tuple(slice(start, stop) for start, stop in box)
        guarded_write(
            self.arr,
            WriteFootprint(self.path, box),
            selection,
            data,
            store=self.store_id,
            write_empty_chunks=self.every_chunk or _keeps_nan_bits(data, self.arr.fill_value),
        )


def _selection(region: Sequence[tuple[int, int]]) -> tuple[slice, ...]:
    return tuple(slice(start, stop) for start, stop in region)


def _bands(shape: Sequence[int], band: Sequence[int]) -> Iterator[tuple[tuple[int, int], ...]]:
    """Yield the region of each band in C order, one at a time."""
    for index in range(unit_count(shape, band)):
        yield unit_region(shape, band, index)


def _copy_direct(
    guard: _Guard, read: Any, writer: _Writer, plan: ArrayPlan, shape: Sequence[int]
) -> None:
    """Each worker reads the source region of each of its own units and writes it."""

    def copy(region: tuple[tuple[int, int], ...]) -> None:
        writer.write(region, np.asarray(read[_selection(region)]))

    def tasks(worker: int) -> Iterator[Callable[[], None]]:
        for index in worker_units(plan.unit_count, plan.workers, worker):
            yield functools.partial(copy, unit_region(shape, plan.unit, index))

    _run_workers(guard, [tasks(worker) for worker in range(min(plan.workers, plan.unit_count))])


def _copy_bands(
    guard: _Guard,
    read: Any,
    writer: _Writer,
    shape: Sequence[int],
    band: Sequence[int],
    unit: Sequence[int],
    workers: int,
) -> None:
    """Read one band of whole units at a time; each worker writes its own units from it."""
    for band_region in _bands(shape, band):
        guard.check()
        _copy_band(guard, read, writer, shape, band_region, unit, workers)


def _copy_band(
    guard: _Guard,
    read: Any,
    writer: _Writer,
    shape: Sequence[int],
    band_region: tuple[tuple[int, int], ...],
    unit: Sequence[int],
    workers: int,
) -> None:
    """Read one band and write its units; the band is released when this returns.

    Nothing outside this frame keeps the band, so the next band is read only after
    this one and every task that sliced it are gone.
    """
    buffer = np.asarray(read[_selection(band_region)])
    origin = [start for start, _ in band_region]
    units = region_units(shape, unit, band_region)

    def tasks(worker: int) -> Iterator[Callable[[], None]]:
        for index in units:
            if worker_of(index, workers) != worker:
                continue
            region = unit_region(shape, unit, index)
            local = tuple(
                slice(start - offset, stop - offset)
                for (start, stop), offset in zip(region, origin, strict=True)
            )
            yield functools.partial(writer.write, region, buffer[local])

    busy = sorted({worker_of(index, workers) for index in units})
    _run_workers(guard, [tasks(worker) for worker in busy])


def _scratch_documents(target_document: Mapping[str, Any], chunks: Sequence[int]) -> bytes:
    document = {
        key: value
        for key, value in target_document.items()
        if key not in ("attributes", "dimension_names")
    }
    document["chunk_grid"] = {"name": "regular", "configuration": {"chunk_shape": list(chunks)}}
    document["chunk_key_encoding"] = {"name": "default", "configuration": {"separator": "/"}}
    document["codecs"] = [_thaw(codec) for codec in SCRATCH_CODECS]
    return _dump(document)


def _copy_payload(
    source: Product,
    target: Product,
    target_store: Any,
    guard: _Guard,
    journal: _Journal,
    guarantee: _Guarantee,
    planned: _Planned,
    scratch_uri: StorageUri,
    report: Callable[[str], None],
) -> None:
    """Write every unit of every array, one array after another."""
    from firecube.core.zarr.guard._unit_locks import _store_identity

    target_uri = target.identity.product_uri
    target_id = _store_identity(target_uri.to_str(), target_store)
    read_store = _zarr_store(source.session, source.identity.product_uri, mode="r")
    if guarantee.kind == _GUARANTEE_VERSIONS:
        versions = {
            key: (str(version), size)
            for key, (size, _digest, version) in _product_objects(guarantee.inventory).items()
            if version is not None
        }
        read_store = _pinned_store(
            read_store, source.session.fs(), source.identity.product_uri, versions
        )
    documents = {item.path: item for item in journal.documents}
    plans = {plan.path: plan for plan in planned.plan.arrays}
    for index, layout in enumerate(planned.layout.arrays):
        array = planned.source.arrays[layout.path]
        plan = plans[layout.path]
        read = _bound_handle(array.documents, planned.source.zarr_format, read_store, layout.path)
        writer, target_document = _target_writer(
            planned.zarr_format, documents, array, layout, target_store, target_id
        )
        shape = layout.shape
        if plan.strategy == Strategy.DIRECT_PULL:
            _copy_direct(guard, read, writer, plan, shape)
        elif plan.strategy == Strategy.BAND_PULL:
            _copy_bands(guard, read, writer, shape, plan.band, plan.unit, plan.workers)
        else:
            _copy_two_stage(
                guard,
                source,
                read,
                writer,
                target_document,
                plan,
                layout,
                scratch_uri,
                journal.run_id,
                index,
            )
        report(
            f"copied array {layout.path or '<root>'}: {plan.unit_count} units, "
            f"{plan.strategy.value}"
        )
    session = source.session
    if session.exists(scratch_uri) and not list(session.find(scratch_uri)):
        # Only an empty scratch root is removed: another run may keep its scratch there.
        # The obstore driver sees no empty directory, so it skips this and leaves them.
        session.delete(scratch_uri)


def _target_writer(
    zarr_format: int,
    documents: Mapping[str, _Document],
    array: _SourceArray,
    layout: ResolvedArrayLayout,
    store: Any,
    store_id: str,
) -> tuple[_Writer, bytes]:
    """Return the writer of one target array and the v3 document its scratch copy derives from.

    A v2 export writes through its planned ``.zarray`` and ``.zattrs``, so v2 readers
    decode exactly what it stores.
    """
    path = layout.path
    if zarr_format == 3:
        data = documents[posixpath.join(path, _V3_NODE)].data
        assert data is not None
        return _Writer(_bound_handle({_V3_NODE: data}, 3, store, path), path, store_id), data
    from firecube.maintenance.zarr.rechunk.v2 import V2_ARRAY, V2_ATTRS, stores_every_chunk

    names: dict[str, bytes] = {}
    for name in (V2_ARRAY, V2_ATTRS):
        data = documents[posixpath.join(path, name)].data
        assert data is not None
        names[name] = data
    handle = _bound_handle(names, 2, store, path)
    writer = _Writer(handle, path, store_id, every_chunk=stores_every_chunk(names[V2_ARRAY]))
    return writer, _dump(_target_array_document(array, layout))


def _copy_two_stage(
    guard: _Guard,
    source: Product,
    read: Any,
    writer: _Writer,
    target_document: bytes,
    plan: ArrayPlan,
    layout: ResolvedArrayLayout,
    scratch_uri: StorageUri,
    run_id: str,
    index: int,
) -> None:
    """Copy the source into an uncompressed scratch array, then the scratch into the target.

    The scratch array lives at ``<scratch>/<run id>/array-<index>``, and the objects of the
    run's scratch directory are removed before and after each array.
    """
    from firecube.core.zarr.guard._unit_locks import _store_identity

    assert plan.read_band is not None and plan.scratch_chunks is not None
    session = source.session
    location = scratch_uri.join(run_id)
    _remove(session, location)
    store = _zarr_store(session, location, mode="w")
    path = f"array-{index}"
    scratch_doc = _scratch_documents(json.loads(target_document), plan.scratch_chunks)
    scratch = _Writer(
        _bound_handle({_V3_NODE: scratch_doc}, 3, store, path),
        path,
        _store_identity(location.to_str(), store),
    )
    try:
        _copy_bands(
            guard, read, scratch, layout.shape, plan.read_band, plan.scratch_chunks, plan.workers
        )
        _copy_bands(guard, scratch.arr, writer, layout.shape, plan.band, plan.unit, plan.workers)
    finally:
        _remove(session, location)


def _remove(session: StorageSession, uri: StorageUri) -> None:
    if session.exists(uri):
        session.delete(uri)

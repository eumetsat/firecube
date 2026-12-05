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

"""Run-scoped validation of the committed boundary for plain appends."""

import json
import warnings
from dataclasses import dataclass
from typing import Any, cast

import numpy as np
import xarray as xr
import zarr
from zarr.errors import GroupNotFoundError

from firecube.core.filesystem.store_factory import ZarrStoreHandle
from firecube.core.zarr._coord_common import live_child_group
from firecube.core.zarr._fill import _fill_mask
from firecube.core.zarr.time_decode import (
    decode_or_passthrough,
    encode_time_array,
    missing_time_mask,
)
from firecube.ingestor.errors import AppendOverwriteRefused, InsertRefusedError
from firecube.ingestor.runtime.zarr.append_failure import TAIL_GENERATION_ATTR


def _values(values: np.ndarray, attrs: dict[str, Any]) -> np.ndarray:
    decoded = decode_or_passthrough(values, attrs)
    if decoded.dtype.kind == "M":
        return decoded.astype("datetime64[ns]")
    return decoded


def normalise_store_uri(uri: str) -> str:
    """Compare store URIs by path, tolerating ``file://`` prefixes and trailing slashes."""
    text = str(uri).strip()
    if text.startswith("file://"):
        text = text[len("file://") :]
    return text.rstrip("/")


def _metadata_signature(array: Any) -> str:
    """Return the array's stored metadata without its shape, as comparable text."""
    document = dict(array.metadata.to_dict())
    document.pop("shape", None)
    return json.dumps(document, sort_keys=True, default=str)


def _appended_stored_values(
    values: np.ndarray, *, stored_dtype: np.dtype, attrs: dict[str, Any]
) -> np.ndarray | None:
    """Return the stored form of appended datetimes, or ``None`` when it is not exact.

    xarray encodes an append with the stored units, calendar and dtype. It returns the
    form only for an integer CF encoding whose decoded values equal ``values``.
    """
    incoming = np.asarray(values)
    if incoming.dtype.kind != "M" or stored_dtype.kind not in ("i", "u"):
        return None
    if attrs.get("units") is None:
        return None
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            encoded = np.asarray(encode_time_array(incoming, attrs)[0])
            if encoded.dtype.kind not in ("i", "u"):
                return None
            stored = encoded.astype(stored_dtype)
            if not np.array_equal(stored, encoded):
                return None
            decoded = _values(stored, attrs)
    except (ValueError, TypeError, OverflowError, Warning):
        return None
    if not np.array_equal(decoded, incoming.astype("datetime64[ns]")):
        return None
    return stored


def _tail_generation(array: Any) -> Any:
    """Return the array's tail generation from its opened metadata; ``None`` when never set."""
    return dict(array.attrs).get(TAIL_GENERATION_ATTR)


def _holds_fill(raw: np.ndarray, fill_value: Any) -> bool:
    """Return whether ``raw`` may hold a missing chunk: an element equals the fill value.

    An object or structured dtype counts as holding one.
    """
    if raw.dtype.kind not in "biufcmMSU":
        return True
    return bool(np.any(_fill_mask(raw, fill_value)))


@dataclass
class _StoredCoordinate:
    raw: np.ndarray
    attrs: dict[str, Any]
    signature: str
    generation: Any
    fill_value: Any
    holds_fill: bool


class StoredCoordinates:
    """The run's copy of each stored append coordinate, read once while it stays current.

    A copy stays current while the stored tail generation, the metadata apart from the
    shape, and the length all equal what the copy saw. A tail truncation replaces the
    generation, so a tail cut and appended back to the same length is read again.
    The run's own appends extend the copy, so the run never reads them back.
    ``forget`` drops every copy; ``forget_fillable`` drops the copies a staging seed can change.
    """

    def __init__(self) -> None:
        self._copies: dict[tuple[str, str, str], _StoredCoordinate] = {}

    @staticmethod
    def _key(store_uri: str, group: str, time_dim: str) -> tuple[str, str, str]:
        return (normalise_store_uri(store_uri), str(group).strip("/"), str(time_dim))

    def current(self, store_uri: str, group: str, time_dim: str, array: Any) -> np.ndarray | None:
        """Return the copy of ``array`` when it is current, else ``None``; read nothing.

        Args:
            store_uri: URI of the store that holds ``array``.
            group: Group path of the coordinate.
            time_dim: Name of the coordinate array.
            array: The coordinate array, opened from the live store.

        Returns:
            The raw stored values in stored dtype, or ``None``.
        """
        copy = self._copies.get(self._key(store_uri, group, time_dim))
        if (
            copy is not None
            and copy.generation == _tail_generation(array)
            and copy.signature == _metadata_signature(array)
            and int(copy.raw.shape[0]) == int(array.shape[0])
        ):
            return copy.raw
        return None

    def values(self, store_uri: str, group: str, time_dim: str, array: Any) -> np.ndarray:
        """Return the stored values of ``array``, reading and keeping them when the copy is not current.

        The arguments are those of ``current``.
        """
        raw = self.current(store_uri, group, time_dim, array)
        if raw is not None:
            return raw
        raw = np.array(array[:])
        raw.flags.writeable = False
        fill_value = array.fill_value
        self._copies[self._key(store_uri, group, time_dim)] = _StoredCoordinate(
            raw,
            dict(array.attrs),
            _metadata_signature(array),
            _tail_generation(array),
            fill_value,
            _holds_fill(raw, fill_value),
        )
        return raw

    def record_append(
        self, store_uri: str, group: str, time_dim: str, values: np.ndarray, *, start: int
    ) -> None:
        """Extend the copy by the values the run appended at index ``start``.

        It drops a copy whose length is not ``start``, or whose stored form of
        ``values`` is not exact; the next use then reads the array again.
        """
        key = self._key(store_uri, group, time_dim)
        copy = self._copies.get(key)
        if copy is None:
            return
        stored = None
        if int(copy.raw.shape[0]) == int(start):
            stored = _appended_stored_values(values, stored_dtype=copy.raw.dtype, attrs=copy.attrs)
        if stored is None:
            del self._copies[key]
            return
        extended = np.concatenate([copy.raw, stored])
        extended.flags.writeable = False
        copy.raw = extended
        # Zarr may skip writing a chunk that holds only the fill value.
        copy.holds_fill = copy.holds_fill or _holds_fill(stored, copy.fill_value)

    def discard(self, store_uri: str, group: str, time_dim: str) -> None:
        """Drop the copy of one coordinate."""
        self._copies.pop(self._key(store_uri, group, time_dim), None)

    def forget(self) -> None:
        """Drop every copy, so each coordinate is read again on its next use."""
        self._copies.clear()

    def forget_fillable(self, store_uri: str) -> None:
        """Drop each copy of ``store_uri`` that holds a fill value.

        Staging fills only a missing workspace chunk, which reads as the fill value.
        A copy without one therefore stays current, and copies of other stores stay.
        """
        store = normalise_store_uri(store_uri)
        stale = [key for key, copy in self._copies.items() if key[0] == store and copy.holds_fill]
        for key in stale:
            del self._copies[key]


@dataclass
class _Boundary:
    length: int
    maximum: Any


class AppendOrder:
    """Validate each stored coordinate prefix once while the write gate is held.

    ``coordinates`` holds the run's copy of each stored coordinate. The next
    append reads a tail that another writer committed; ``record_append`` adds
    the run's own tails. A shorter array after rollback invalidates the cached
    prefix. No state is shared across runs.
    """

    def __init__(self) -> None:
        self._boundaries: dict[tuple[str, str, str], _Boundary] = {}
        self.coordinates = StoredCoordinates()

    def _maximum(
        self,
        handle: ZarrStoreHandle,
        group: str,
        time_dim: str,
        *,
        baseline: _Boundary | None = None,
    ) -> _Boundary | None:
        key = (handle.target_uri, group, time_dim)
        try:
            root = zarr.open_group(**handle.zarr_kwargs(), mode="r", use_consolidated=False)
        except (FileNotFoundError, GroupNotFoundError):
            self._boundaries.pop(key, None)
            self.coordinates.discard(handle.target_uri, group, time_dim)
            return None
        zarr_group = live_child_group(root, group)
        if zarr_group is None or time_dim not in zarr_group:
            self._boundaries.pop(key, None)
            self.coordinates.discard(handle.target_uri, group, time_dim)
            return None
        array = cast(Any, zarr_group)[time_dim]
        length = array.shape[0]
        previous = self._boundaries.get(key)
        if previous is not None and previous.length > length:
            previous = None
        if baseline is not None:
            if length < baseline.length:
                raise ValueError(
                    "Staged time coordinate is shorter than the resume coordinate; seed staged metadata before append."
                )
            if previous is None:
                # Metadata-only staging contains fill values for the prefix.
                # Its authoritative values are in the final target, already
                # validated above; only the workspace tail was written here.
                previous = baseline
        start = previous.length if previous is not None else 0
        stored = self.coordinates.current(handle.target_uri, group, time_dim, array)
        if stored is not None:
            tail = stored[start:]
        elif start == 0:
            tail = self.coordinates.values(handle.target_uri, group, time_dim, array)
        else:
            # Without a current copy only the tail past the validated prefix is read.
            tail = np.asarray(array[start:])
        values = _values(np.asarray(tail), dict(array.attrs))
        if values.size:
            # A decoded time coordinate is datetime64 or, for a calendar xarray
            # cannot represent as datetime64, an object array of calendar-valued
            # scalars; ``np.isnan``/``np.isnat`` reject object dtype, so those two
            # go through the shared helper. Anything else is a numeric passthrough
            # (a non-time append dimension), where NaN marks a missing value
            # exactly as before.
            if values.dtype.kind in ("M", "O"):
                invalid = missing_time_mask(values)
            else:
                invalid = np.isnan(values)
            if bool(np.any(invalid)):
                raise AppendOverwriteRefused(
                    refused_timestamps=["<missing existing value>"], reason="nat_existing"
                )
            if not bool(np.all(values[:-1] < values[1:])) or (
                previous is not None
                and previous.maximum is not None
                and values[0] <= previous.maximum
            ):
                raise AppendOverwriteRefused(
                    refused_timestamps=[str(v) for v in values[:3]],
                    reason="unsorted_existing_coord",
                )
            maximum = values[-1]
        else:
            maximum = previous.maximum if previous is not None else None
        boundary = _Boundary(length, maximum)
        self._boundaries[key] = boundary
        return boundary

    def record_append(
        self,
        ds: xr.Dataset,
        *,
        group: str,
        time_dim: str,
        write_store: ZarrStoreHandle,
    ) -> None:
        """Extend the copy of the write store's coordinate by an append that ``ds`` committed.

        Call it after the write returns, for a tail that ``assert_append`` checked in the
        same batch. The append starts at the length that check saw.
        """
        boundary = self._boundaries.get((write_store.target_uri, group, time_dim))
        self.coordinates.record_append(
            write_store.target_uri,
            group,
            time_dim,
            np.asarray(ds[time_dim].values),
            start=boundary.length if boundary is not None else -1,
        )

    def assert_append(
        self,
        ds: xr.Dataset,
        *,
        group: str,
        time_dim: str,
        write_store: ZarrStoreHandle,
        resume_store: ZarrStoreHandle | None,
    ) -> None:
        """Require an append tail to follow both the workspace and final target."""
        incoming = _values(np.asarray(ds[time_dim].values), dict(ds[time_dim].attrs))
        if not incoming.size:
            return
        baseline = None
        if resume_store is not None and resume_store.target_uri != write_store.target_uri:
            baseline = self._maximum(resume_store, group, time_dim)
        current = self._maximum(write_store, group, time_dim, baseline=baseline)
        for boundary in [baseline, current]:
            if (
                boundary is not None
                and boundary.maximum is not None
                and incoming[0] <= boundary.maximum
            ):
                raise InsertRefusedError(
                    refused_timestamps=[str(incoming[0])],
                    reason="insert",
                    existing_max=str(boundary.maximum),
                )

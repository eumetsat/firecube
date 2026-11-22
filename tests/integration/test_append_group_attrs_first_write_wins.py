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

import logging
from collections import Counter
from pathlib import Path
from typing import Any
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr
from xarray.backends.zarr import ZarrStore
from zarr.storage import LocalStore

from firecube.core.errors import ConfigurationError
from firecube.core.filesystem.store_factory import ZarrStoreHandle
from firecube.ingestor.runtime.zarr.write import write_dataset_to_zarr
from tests.helpers.storage import local_zarr_handle

pytestmark = pytest.mark.integration

_GROUP = "G"


def _dataset(start: str, *, title: str) -> xr.Dataset:
    timestamps = pd.date_range(start, periods=2, freq="h")
    return xr.Dataset(
        {
            "dynamic": (("timestamp", "x"), np.ones((2, 3), dtype=np.float32)),
            "static": (("x",), np.array([1, 2, 3], dtype=np.float32)),
        },
        coords={"timestamp": timestamps, "x": np.arange(3)},
        attrs={"title": title},
    )


def _write(store: Path, ds: xr.Dataset, *, mode: str, logger: logging.Logger) -> None:
    write_dataset_to_zarr(
        ds,
        zarr_store=local_zarr_handle(store, mode=mode),
        preflight_compare_zarr_store=local_zarr_handle(store, mode="r") if mode == "a" else None,
        group=_GROUP,
        mode=mode,  # type: ignore[arg-type]
        time_dim="timestamp",
        compression=False,
        logger=logger,
    )


def _stored_attrs(store: Path) -> dict[str, object]:
    root = zarr.open_group(str(store), mode="r", zarr_format=3)
    return dict(root[_GROUP].attrs)


def test_second_write_warns_once_and_preserves_first_attrs(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger = logging.getLogger("test.attrs.second")
    store = tmp_path / "attrs-second.zarr"
    with caplog.at_level(logging.WARNING, logger=logger.name):
        _write(store, _dataset("2024-01-01", title="first"), mode="w", logger=logger)
    assert "Group attributes differ" not in caplog.text, "first write must not warn"
    assert _stored_attrs(store)["title"] == "first"
    caplog.clear()

    with caplog.at_level(logging.WARNING, logger=logger.name):
        _write(store, _dataset("2024-01-01T02:00", title="second"), mode="a", logger=logger)

    records = [
        record
        for record in caplog.records
        if record.message == "Group attributes differ from stored; keeping first-write values"
    ]
    assert len(records) == 1
    assert "title" in getattr(records[0], "changed", ())
    assert _stored_attrs(store)["title"] == "first"


def test_fresh_staged_two_batches_preserves_first_write_attrs(
    tmp_path: Path,
) -> None:
    logger = logging.getLogger("test.attrs.fresh_staged")
    workspace_store = tmp_path / "workspace.zarr"
    final_store = tmp_path / "final-target.zarr"

    write_dataset_to_zarr(
        _dataset("2024-01-01", title="first"),
        zarr_store=local_zarr_handle(workspace_store, mode="w"),
        group=_GROUP,
        mode="w",
        time_dim="timestamp",
        compression=False,
        logger=logger,
    )
    write_dataset_to_zarr(
        _dataset("2024-01-01T02:00", title="second"),
        zarr_store=local_zarr_handle(workspace_store, mode="a"),
        preflight_compare_zarr_store=local_zarr_handle(final_store, mode="r"),
        group=_GROUP,
        mode="a",
        time_dim="timestamp",
        compression=False,
        logger=logger,
    )

    assert _stored_attrs(workspace_store)["title"] == "first"


@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        pytest.param(
            None,
            {"title": "incoming", "source": "plugin"},
            id="missing-root-takes-the-plugin-attributes",
        ),
        pytest.param(
            {"license": "CC-BY-4.0", "title": "original"},
            {"license": "CC-BY-4.0", "title": "incoming", "source": "plugin"},
            id="stored-root-plugin-wins-per-key-and-stored-only-keys-stay",
        ),
    ],
)
def test_root_first_write_merges_plugin_attributes_over_the_stored_root(
    tmp_path: Path,
    stored: dict[str, Any] | None,
    expected: dict[str, Any],
) -> None:
    store = tmp_path / "existing-root.zarr"
    if stored is not None:
        zarr.open_group(str(store), mode="w", zarr_format=3, attributes=stored)

    incoming = _dataset("2024-01-01", title="incoming")
    incoming.attrs["source"] = "plugin"

    write_dataset_to_zarr(
        incoming,
        zarr_store=local_zarr_handle(store, mode="a"),
        group="",
        mode="w",
        time_dim="timestamp",
        compression=False,
        logger=logging.getLogger("test.attrs.existing_root"),
    )

    root = zarr.open_group(str(store), mode="r", zarr_format=3)
    assert dict(root.attrs) == expected
    assert "dynamic" in root, "the first write must still create its arrays"


def test_non_root_first_write_replaces_the_stored_group_attributes(tmp_path: Path) -> None:
    """Characterisation: this passes before the root first-write rule changes."""
    store = tmp_path / "existing-group.zarr"
    root = zarr.open_group(str(store), mode="w", zarr_format=3)
    root.require_group(_GROUP).attrs.update({"license": "CC-BY-4.0", "title": "original"})

    write_dataset_to_zarr(
        _dataset("2024-01-01", title="incoming"),
        zarr_store=local_zarr_handle(store, mode="a"),
        group=_GROUP,
        mode="w",
        time_dim="timestamp",
        compression=False,
        logger=logging.getLogger("test.attrs.existing_group"),
    )

    assert _stored_attrs(store) == {"title": "incoming"}


def test_root_written_after_another_group_keeps_the_plugin_root_attributes(
    tmp_path: Path,
) -> None:
    store = tmp_path / "g1-before-root.zarr"
    logger = logging.getLogger("test.attrs.g1_before_root")
    for group in ("g1", ""):
        write_dataset_to_zarr(
            _dataset("2024-01-01", title=f"plugin {group or 'root'}"),
            zarr_store=local_zarr_handle(store, mode="w" if group else "a"),
            group=group,
            mode="w",
            time_dim="timestamp",
            compression=False,
            logger=logger,
        )

    root = zarr.open_group(str(store), mode="r", zarr_format=3)
    assert dict(root.attrs) == {"title": "plugin root"}


def _root_first_write(store: Path, ds: xr.Dataset) -> None:
    write_dataset_to_zarr(
        ds,
        zarr_store=local_zarr_handle(store, mode="a"),
        group="",
        mode="w",
        time_dim="timestamp",
        compression=False,
        logger=logging.getLogger("test.attrs.failed_root"),
    )


def test_retry_after_a_failed_root_first_write_ends_with_the_retry_values(
    tmp_path: Path,
) -> None:
    store = tmp_path / "failed-root.zarr"
    zarr.open_group(
        str(store),
        mode="w",
        zarr_format=3,
        attributes={"license": "CC-BY-4.0", "title": "original"},
    )
    failed = _dataset("2024-01-01", title="failed attempt")
    failed.attrs["leftover"] = "from the failed attempt"

    # xarray publishes the root attributes before it creates any array, so a failure in
    # set_variables is a direct first write that died with its metadata already stored.
    with (
        patch.object(ZarrStore, "set_variables", side_effect=OSError("storage write failed")),
        pytest.raises(OSError, match="storage write failed"),
    ):
        _root_first_write(store, failed)

    _root_first_write(store, _dataset("2024-01-01", title="retry"))

    root = zarr.open_group(str(store), mode="r", zarr_format=3)
    assert dict(root.attrs) == {
        "license": "CC-BY-4.0",
        "title": "retry",
        "leftover": "from the failed attempt",
    }


def test_failed_root_first_write_raises_the_write_error_not_a_restore_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = tmp_path / "failed-root-error.zarr"
    zarr.open_group(str(store), mode="w", zarr_format=3, attributes={"license": "CC-BY-4.0"})
    real_to_zarr = xr.Dataset.to_zarr

    def to_zarr_then_remove_root_and_fail(
        self: xr.Dataset, *args: object, **kwargs: object
    ) -> object:
        real_to_zarr(self, *args, **kwargs)  # type: ignore[arg-type]
        (store / "zarr.json").unlink()
        raise OSError("storage write failed after the metadata was written")

    monkeypatch.setattr(xr.Dataset, "to_zarr", to_zarr_then_remove_root_and_fail)
    with pytest.raises(OSError) as raised:
        _root_first_write(store, _dataset("2024-01-01", title="incoming"))

    assert type(raised.value) is OSError
    assert str(raised.value) == "storage write failed after the metadata was written"
    # The write error is neither masked nor followed by a restore: the root document the
    # failure removed stays removed, and the arrays the failed write created stay as written.
    stored = {p.relative_to(store).as_posix() for p in store.rglob("zarr.json")}
    assert stored == {f"{name}/zarr.json" for name in ("dynamic", "static", "timestamp", "x")}


class _CountingStore(LocalStore):
    def __init__(
        self, root: Path, calls: Counter[tuple[str, str]], *, read_only: bool = False
    ) -> None:
        super().__init__(root, read_only=read_only)
        self._calls = calls

    def with_read_only(self, read_only: bool = False) -> _CountingStore:
        return _CountingStore(self.root, self._calls, read_only=read_only)

    async def get(self, key: str, *args: Any, **kwargs: Any) -> Any:
        self._calls["get", key] += 1
        return await super().get(key, *args, **kwargs)

    async def set(self, key: str, value: Any) -> None:
        self._calls["set", key] += 1
        await super().set(key, value)


def test_root_first_write_over_stored_attributes_costs_at_most_three_reads_one_write_more(
    tmp_path: Path,
) -> None:
    """The ceiling of three reads and one write is the measured cost, and guards against growth.

    A first write over a stored root costs three more reads of its ``zarr.json`` than a write to
    a missing root. A fourth read, or two additional writes, fails this test.
    """

    def root_calls(store: Path) -> tuple[int, int]:
        calls: Counter[tuple[str, str]] = Counter()
        write_dataset_to_zarr(
            _dataset("2024-01-01", title="incoming"),
            zarr_store=ZarrStoreHandle(
                store=_CountingStore(store, calls), storage_options=None, target_uri=str(store)
            ),
            group="",
            mode="w",
            time_dim="timestamp",
            compression=False,
            logger=logging.getLogger("test.attrs.root_cost"),
        )
        return calls["get", "zarr.json"], calls["set", "zarr.json"]

    existing = tmp_path / "existing.zarr"
    zarr.open_group(str(existing), mode="w", zarr_format=3, attributes={"license": "CC-BY-4.0"})
    reads, writes = root_calls(existing)
    missing_reads, missing_writes = root_calls(tmp_path / "missing.zarr")

    assert reads - missing_reads <= 3, f"root reads {reads} against {missing_reads} for a new root"
    assert writes - missing_writes <= 1, f"root writes {writes} against {missing_writes}"


def _append_fixture(tmp_path: Path, group: str) -> tuple[Path, dict[str, object]]:
    """Write a first batch, then give its group a foreign key; return the store."""
    store = tmp_path / "append.zarr"
    write_dataset_to_zarr(
        _dataset("2024-01-01", title="first"),
        zarr_store=local_zarr_handle(store, mode="w" if group else "a"),
        group=group,
        mode="w",
        time_dim="timestamp",
        compression=False,
        logger=logging.getLogger("test.attrs.append_fixture"),
    )
    root = zarr.open_group(str(store), mode="r+", zarr_format=3)
    target = root[group] if group else root
    target.attrs["license"] = "CC-BY-4.0"
    return store, dict(target.attrs)


def _group_attrs(store: Path, group: str) -> dict[str, object]:
    root = zarr.open_group(str(store), mode="r", zarr_format=3)
    return dict(root[group].attrs if group else root.attrs)


def _append(store: Path, ds: xr.Dataset, group: str) -> None:
    write_dataset_to_zarr(
        ds,
        zarr_store=local_zarr_handle(store, mode="a"),
        preflight_compare_zarr_store=local_zarr_handle(store, mode="r"),
        group=group,
        mode="a",
        time_dim="timestamp",
        compression=False,
        logger=logging.getLogger("test.attrs.append"),
    )


@pytest.mark.parametrize("group", ["", _GROUP], ids=["root", "non-root"])
def test_append_leaves_stored_group_attributes_wholesale(tmp_path: Path, group: str) -> None:
    store, before = _append_fixture(tmp_path, group)
    incoming = _dataset("2024-01-01T02:00", title="second")
    incoming.attrs["source"] = "plugin"

    _append(store, incoming, group)

    assert _group_attrs(store, group) == before
    assert "source" not in _group_attrs(store, group)


@pytest.mark.parametrize("group", ["", _GROUP], ids=["root", "non-root"])
def test_failed_append_leaves_the_attributes_the_unrestored_write_leaves(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    group: str,
) -> None:
    store, _ = _append_fixture(tmp_path, group)
    real_to_zarr = xr.Dataset.to_zarr

    def to_zarr_then_fail(self: xr.Dataset, *args: object, **kwargs: object) -> object:
        real_to_zarr(self, *args, **kwargs)  # type: ignore[arg-type]
        raise OSError("storage write failed after the metadata was written")

    monkeypatch.setattr(xr.Dataset, "to_zarr", to_zarr_then_fail)
    with pytest.raises(OSError, match="storage write failed"):
        _append(store, _dataset("2024-01-01T02:00", title="second"), group)

    assert _group_attrs(store, group) == {}


@pytest.mark.parametrize("staged", [False, True], ids=["direct", "staged"])
def test_first_write_symptom_b1_refuses_root_attrs_that_hold_the_index_mirror(
    tmp_path: Path, staged: bool
) -> None:
    """A root first write refuses the reserved stamps as DirectZarr does, and writes nothing."""
    reserved = ("firecube_last_modifier", "firecube_release", "firecube_resolved_index")
    store = tmp_path / "workspace.zarr" if staged else tmp_path / "direct.zarr"
    stamps: dict[str, Any] = {} if staged else {name: f"stored {name}" for name in reserved}
    if stamps:
        zarr.open_group(str(store), mode="w", zarr_format=3, attributes=stamps)
    before = {p.relative_to(store): p.read_bytes() for p in store.rglob("*") if p.is_file()}
    incoming = _dataset("2024-01-01", title="incoming")
    incoming.attrs.update(dict.fromkeys(reserved, "forged"))

    with pytest.raises(ConfigurationError) as raised:
        write_dataset_to_zarr(
            incoming,
            zarr_store=local_zarr_handle(store, mode="w" if staged else "a"),
            group="",
            mode="w",
            time_dim="timestamp",
            compression=False,
            logger=logging.getLogger("test.attrs.reserved_root"),
        )

    assert all(name in str(raised.value) for name in reserved)
    assert {p.relative_to(store): p.read_bytes() for p in store.rglob("*") if p.is_file()} == before
    if stamps:
        root = zarr.open_group(str(store), mode="r", zarr_format=3)
        assert dict(root.attrs) == stamps

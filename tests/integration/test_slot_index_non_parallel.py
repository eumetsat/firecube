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

"""Non-parallel ingest must still negotiate resolved indexes for opt-in plugins."""

from __future__ import annotations

import importlib
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

import pytest
import zarr
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.controlplane.types import (
    RESOLVED_INDEX_ATTR,
    RESOLVED_INDEX_IDENTITY_HASH_ATTR,
    canonical_index_bytes,
)
from firecube.core.index_resolve import resolve_index_spec
from firecube.core.index_spec import IndexSpec, RegularTimeAxis
from firecube.core.product.open import open_product
from firecube.ingestor.registry import loader as _loader

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def reset_plugin_registry() -> Iterator[None]:
    original_loaded = _loader._LOADED
    original_registry = dict(_loader.AVAILABLE_INGESTORS)
    _loader._LOADED = False
    _loader.AVAILABLE_INGESTORS.clear()
    importlib.reload(importlib.import_module("direct_zarr_capable_test_plugin"))
    importlib.reload(importlib.import_module("direct_zarr_non_capable_test_plugin"))
    _loader._LOADED = True
    yield
    _loader._LOADED = original_loaded
    _loader.AVAILABLE_INGESTORS.clear()
    _loader.AVAILABLE_INGESTORS.update(original_registry)


def _ingest_args(
    plugin: str,
    product_name: str,
    target_path: Path,
    *,
    resume_existing: bool = False,
    force_reingest: bool = False,
    write_mode: str = "direct",
    batch_size: int = 300,
) -> list[str]:
    args = [
        "ingest",
        plugin,
        "--target",
        f"file://{target_path}",
        "--product-name",
        product_name,
        "--storage-type",
        "local",
        "--storage-driver",
        "fsspec",
        "--write-mode",
        write_mode,
        "--option",
        "no_progress=true",
        "--option",
        f"pipeline_batch_size={batch_size}",
    ]
    if resume_existing:
        args.extend(["--option", "resume_existing=true"])
    if force_reingest:
        args.extend(["--option", "force_reingest=true"])
    return args


def _run_ingest(plugin: str, product_name: str, target_path: Path) -> None:
    result = CliRunner().invoke(cli, _ingest_args(plugin, product_name, target_path))
    assert result.exit_code == 0, result.output


def _root_attrs(target_path: Path) -> dict[str, Any]:
    root = zarr.open_group(store=str(target_path), mode="r", zarr_format=3)
    return dict(root.attrs)


def _index_spec(epoch: str) -> IndexSpec:
    return IndexSpec(
        name="direct_zarr_capable_fixture_v2",
        groups={
            "data": RegularTimeAxis(
                coordinate="timestamp",
                epoch=epoch,
                cadence_s=1,
                mode="exact",
                slot_count=1000,
            )
        },
    )


def _expected_index_record(epoch: str) -> Any:
    return resolve_index_spec(
        _index_spec(epoch), time_dim_name="timestamp"
    ).as_resolved_index_record(run_id="expected")


def test_fresh_store_stamps_model(tmp_path: Path) -> None:
    target_path = tmp_path / "out.zarr"
    expected = _expected_index_record("2024-01-01T00:00:00Z")

    _run_ingest(
        "direct_zarr_capable_test_plugin",
        "direct_zarr_capable_test_product",
        target_path,
    )

    attrs = _root_attrs(target_path)
    assert attrs[RESOLVED_INDEX_IDENTITY_HASH_ATTR] == expected.identity_hash
    assert attrs[RESOLVED_INDEX_ATTR] == canonical_index_bytes(expected.index).decode("utf-8")


def test_identical_model_reingest_is_idempotent(tmp_path: Path) -> None:
    target_path = tmp_path / "out.zarr"
    expected = _expected_index_record("2024-01-01T00:00:00Z")

    _run_ingest(
        "direct_zarr_capable_test_plugin",
        "direct_zarr_capable_test_product",
        target_path,
    )
    first_attrs = _root_attrs(target_path)
    assert first_attrs[RESOLVED_INDEX_IDENTITY_HASH_ATTR] == expected.identity_hash

    # Second ingest with the same resolved index: idempotent no-op, no error.
    result = CliRunner().invoke(
        cli,
        _ingest_args(
            "direct_zarr_capable_test_plugin",
            "direct_zarr_capable_test_product",
            target_path,
            resume_existing=True,
        ),
    )
    assert result.exit_code == 0, result.output

    second_attrs = _root_attrs(target_path)
    assert second_attrs[RESOLVED_INDEX_IDENTITY_HASH_ATTR] == expected.identity_hash


_RESUME_PRODUCT = "direct_zarr_capable_test_product"
_RESUME_OFFSET = 1000.0
_resume_matrix = [
    pytest.mark.parametrize("write_mode", ["direct", "staged"]),
    pytest.mark.parametrize("windowed", [False, True], ids=["serial", "slot_window"]),
]


def _resume_matrix_params(test: Any) -> Any:
    for mark in _resume_matrix:
        test = mark(test)
    return test


def _ingest_slots(
    monkeypatch: pytest.MonkeyPatch,
    target_path: Path,
    *,
    write_mode: str,
    item_count: int,
    offset: float = 0.0,
    window: tuple[int, int] | None = None,
    resume_existing: bool = False,
    force_reingest: bool = False,
    first_item: int = 0,
    batch_size: int = 300,
    fail_on: int | None = None,
    declare_extra: bool = False,
    write_extra: bool = False,
) -> None:
    """Ingest slots first_item..item_count-1 whose stored value is the slot number plus offset.

    ``fail_on`` makes the batch holding that item raise, and the run must then fail.
    ``declare_extra`` adds a second time-indexed array, ``extra``, to the schema, and
    ``write_extra`` delivers it beside ``data`` with the value ``data + 7000``.
    Each call starts from the fixture's own methods, never from a patch of an earlier call.
    """
    import dataclasses
    import functools
    import inspect

    import direct_zarr_capable_test_plugin as plugin_module

    ingestor = plugin_module.DirectZarrCapableTestIngestor
    original_intents = inspect.unwrap(ingestor.build_write_intents)
    original_schema = inspect.unwrap(ingestor.zarr_schema)

    @functools.wraps(original_intents)
    def shifted_intents(self: Any, batch: Any, ctx: Any) -> list[Any]:
        if fail_on is not None and fail_on in list(batch.items):
            raise RuntimeError(f"batch holding item {fail_on} fails")
        intents: list[Any] = []
        for w in original_intents(self, batch, ctx):
            if w.array != "data":
                intents.append(w)
                continue
            intents.append(dataclasses.replace(w, data=w.data + offset))
            if write_extra:
                intents.append(dataclasses.replace(w, array="extra", data=w.data + offset + 7000))
        return intents

    @functools.wraps(original_schema)
    def schema_with_extra(self: Any, ctx: Any) -> list[Any]:
        groups = original_schema(self, ctx)
        if not declare_extra:
            return groups
        data_spec = next(a for a in groups[0].arrays if a.name == "data")
        extra_spec = dataclasses.replace(data_spec, name="extra")
        return [dataclasses.replace(groups[0], arrays=[*groups[0].arrays, extra_spec])]

    monkeypatch.setattr(
        ingestor,
        "discover_source_files",
        lambda self, ctx: list(range(first_item, item_count)),
    )
    monkeypatch.setattr(ingestor, "build_write_intents", shifted_intents)
    monkeypatch.setattr(ingestor, "zarr_schema", schema_with_extra)
    args = _ingest_args(
        "direct_zarr_capable_test_plugin",
        _RESUME_PRODUCT,
        target_path,
        resume_existing=resume_existing,
        force_reingest=force_reingest,
        write_mode=write_mode,
        batch_size=batch_size,
    )
    if window is not None:
        args.extend(["--slot-start", str(window[0]), "--slot-end", str(window[1])])
    result = CliRunner().invoke(cli, args)
    if fail_on is None:
        assert result.exit_code == 0, result.output
    else:
        assert result.exit_code != 0, result.output


def _stored_slot_values(target_path: Path, count: int) -> list[float]:
    root = zarr.open_group(store=str(target_path), mode="r", zarr_format=3)
    stored = cast("Any", root["data/data"])  # an array, which the Group type does not say
    return [float(v) for v in stored[:count, 0]]


def _active_slot_coverage(target_path: Path) -> dict[int, int]:
    """Map each slot to the number of active spans that claim it."""
    coverage: dict[int, int] = {}
    with open_product(
        target_path.as_uri(), format="zarr", product_name=_RESUME_PRODUCT, require_label=False
    ) as product:
        spans = product.manager.list_spans(product=_RESUME_PRODUCT, chunk_type="span")
    for span in spans:
        if span.status != "active":
            continue
        assert span.record is not None
        for first, last in span.record["span"]["time_index_ranges"]:
            for slot in range(first, last + 1):
                coverage[slot] = coverage.get(slot, 0) + 1
    return coverage


@_resume_matrix_params
def test_resume_existing_keeps_values_of_written_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write_mode: str, windowed: bool
) -> None:
    target_path = tmp_path / "out.zarr"
    window = (0, 100) if windowed else None
    first = {"write_mode": write_mode, "item_count": 200, "window": window}
    _ingest_slots(monkeypatch, target_path, **first)
    written = _stored_slot_values(target_path, 100)
    assert written == [float(slot) for slot in range(100)]

    _ingest_slots(monkeypatch, target_path, **first, offset=_RESUME_OFFSET, resume_existing=True)

    assert _stored_slot_values(target_path, 100) == written


@_resume_matrix_params
def test_resume_existing_does_not_double_active_spans(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write_mode: str, windowed: bool
) -> None:
    target_path = tmp_path / "out.zarr"
    window = (0, 100) if windowed else None
    first = {"write_mode": write_mode, "item_count": 200, "window": window}
    _ingest_slots(monkeypatch, target_path, **first)
    after_first = _active_slot_coverage(target_path)
    assert after_first

    _ingest_slots(monkeypatch, target_path, **first, offset=_RESUME_OFFSET, resume_existing=True)

    assert _active_slot_coverage(target_path) == after_first


@_resume_matrix_params
def test_resume_existing_writes_only_new_slots_of_a_mixed_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write_mode: str, windowed: bool
) -> None:
    target_path = tmp_path / "out.zarr"
    _ingest_slots(
        monkeypatch,
        target_path,
        write_mode=write_mode,
        item_count=100,
        window=(0, 100) if windowed else None,
    )

    _ingest_slots(
        monkeypatch,
        target_path,
        write_mode=write_mode,
        item_count=200,
        offset=_RESUME_OFFSET,
        window=(0, 200) if windowed else None,
        resume_existing=True,
    )

    expected = [float(slot) for slot in range(100)]
    expected += [slot + _RESUME_OFFSET for slot in range(100, 200)]
    assert _stored_slot_values(target_path, 200) == expected
    assert _active_slot_coverage(target_path) == dict.fromkeys(range(200), 1)


def _run_records(target_path: Path) -> list[tuple[dict[str, Any], list[dict[str, Any]]]]:
    """Each run's ``run.json`` and its control-plane events, oldest run first."""
    records = []
    for run_dir in (target_path / ".firecube" / "runs").iterdir():
        run = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
        events = [
            json.loads(line)
            for path in sorted(run_dir.glob("events-*.jsonl"))
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        records.append((run, events))
    return sorted(records, key=lambda record: record[0]["started_at"])


def _events_of(events: list[dict[str, Any]], event_type: str) -> list[dict[str, Any]]:
    return [event for event in events if event["event_type"] == event_type]


@_resume_matrix_params
def test_resume_existing_rewrites_slots_that_only_a_failed_run_touched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write_mode: str, windowed: bool
) -> None:
    target_path = tmp_path / "out.zarr"
    # The first two runs write direct whichever mode the final resume uses: a staged run that
    # fails publishes nothing, so only a direct one leaves a failed run's payload in the store.
    seed: dict[str, Any] = {"write_mode": "direct", "batch_size": 50}
    _ingest_slots(
        monkeypatch,
        target_path,
        item_count=100,
        window=(0, 100) if windowed else None,
        **seed,
    )
    _ingest_slots(
        monkeypatch,
        target_path,
        first_item=100,
        item_count=200,
        offset=500.0,
        fail_on=150,
        resume_existing=True,
        window=(100, 200) if windowed else None,
        **seed,
    )
    failed_run, failed_events = _run_records(target_path)[1]
    (failed_span,) = _events_of(failed_events, "span_committed")
    assert failed_run["status"] == "failed"
    assert failed_span["record"]["span"]["time_index_ranges"] == [[100, 149]]
    assert failed_span["record"]["span"]["timestamps_written"] == 50
    landed = _stored_slot_values(target_path, 200)[100:150]
    assert landed == [slot + 500.0 for slot in range(100, 150)]

    _ingest_slots(
        monkeypatch,
        target_path,
        write_mode=write_mode,
        batch_size=50,
        item_count=200,
        offset=_RESUME_OFFSET,
        resume_existing=True,
        window=(0, 200) if windowed else None,
    )

    expected = [float(slot) for slot in range(100)]
    expected += [slot + _RESUME_OFFSET for slot in range(100, 200)]
    assert _stored_slot_values(target_path, 200) == expected
    runs = [run for run, _ in _run_records(target_path)]
    assert [run["status"] for run in runs] == ["complete", "failed", "complete"]
    assert runs[2]["timestamps_skipped"] == 100


@_resume_matrix_params
def test_force_reingest_replaces_written_slots_and_records_the_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write_mode: str, windowed: bool
) -> None:
    target_path = tmp_path / "out.zarr"
    common: dict[str, Any] = {
        "write_mode": write_mode,
        "item_count": 200,
        "batch_size": 50,
        "window": (0, 200) if windowed else None,
    }
    _ingest_slots(monkeypatch, target_path, **common)

    _ingest_slots(monkeypatch, target_path, **common, offset=_RESUME_OFFSET, force_reingest=True)

    assert _stored_slot_values(target_path, 200) == [slot + _RESUME_OFFSET for slot in range(200)]
    (_, first_events), (second_run, second_events) = _run_records(target_path)
    first_spans = {e["record"]["key"] for e in _events_of(first_events, "span_committed")}
    assert len(first_spans) == 4
    assert _events_of(first_events, "replacement_committed") == []
    (replacement,) = _events_of(second_events, "replacement_committed")
    assert replacement["record"]["replacing_run_id"] == second_run["run_id"]
    assert set(replacement["record"]["replaced_span_keys"]) == first_spans


@pytest.mark.parametrize("write_mode", ["direct", "staged"])
def test_resume_existing_skips_a_slot_that_a_finished_run_wrote_only_in_part(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write_mode: str
) -> None:
    target_path = tmp_path / "out.zarr"
    # Slots 0..99 are one chunk: the first run writes `data` there and never `extra`.
    _ingest_slots(
        monkeypatch, target_path, write_mode=write_mode, item_count=100, declare_extra=True
    )

    _ingest_slots(
        monkeypatch,
        target_path,
        write_mode=write_mode,
        item_count=200,
        offset=_RESUME_OFFSET,
        resume_existing=True,
        declare_extra=True,
        write_extra=True,
    )

    root = zarr.open_group(store=str(target_path), mode="r", zarr_format=3)
    data_array = cast("Any", root["data/data"])
    extra_array = cast("Any", root["data/extra"])
    data = [float(v) for v in data_array[:200, 0]]
    extra = [float(v) for v in extra_array[:200, 0]]
    fill = float(extra_array.fill_value)
    assert data == [float(s) for s in range(100)] + [s + _RESUME_OFFSET for s in range(100, 200)]
    assert extra == [fill] * 100 + [s + _RESUME_OFFSET + 7000 for s in range(100, 200)]


@_resume_matrix_params
def test_resume_existing_records_each_skipped_batch_and_the_skipped_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write_mode: str, windowed: bool
) -> None:
    target_path = tmp_path / "out.zarr"
    _ingest_slots(
        monkeypatch,
        target_path,
        write_mode=write_mode,
        item_count=100,
        batch_size=50,
        window=(0, 100) if windowed else None,
    )

    _ingest_slots(
        monkeypatch,
        target_path,
        write_mode=write_mode,
        item_count=200,
        batch_size=50,
        offset=_RESUME_OFFSET,
        resume_existing=True,
        window=(0, 200) if windowed else None,
    )

    (_, first_events), (resume_run, resume_events) = _run_records(target_path)
    first_batches = {
        e["record"]["meta"]["batch_id"] for e in _events_of(first_events, "span_committed")
    }
    skipped = _events_of(resume_events, "span_noop")
    written = _events_of(resume_events, "span_committed")
    assert len(first_batches) == 2
    assert {e["record"]["meta"]["batch_id"] for e in skipped} == first_batches
    assert len(skipped) == 2
    assert {e["record"]["meta"]["batch_id"] for e in written}.isdisjoint(first_batches)
    assert sum(e["record"]["span"]["timestamps_written"] for e in written) == 100
    assert resume_run["timestamps_skipped"] == 100


@pytest.mark.parametrize("write_mode", ["direct", "staged"])
def test_resume_over_several_batches_skips_exactly_the_committed_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write_mode: str
) -> None:
    from firecube.core.controlplane import ChunkManager
    from tests.helpers.storage import make_test_binding

    target_path = tmp_path / "out.zarr"
    # Slots 0-1 and 8-9 are whole batches of two; slot 5 is half of the batch 4-5. The
    # checkpoint holds slots 0-1 and 5; the run of slots 8-9 lies in the tail after it.
    for first, count in ((0, 2), (5, 6), (8, 10)):
        if first == 8:
            manager = ChunkManager(
                binding=make_test_binding(tmp_path, product="out.zarr", label=_RESUME_PRODUCT),
                workspace=tmp_path / "checkpoint-workspace",
            )
            try:
                manager.write_checkpoint(_RESUME_PRODUCT)
            finally:
                manager.close()
        _ingest_slots(
            monkeypatch,
            target_path,
            write_mode=write_mode,
            first_item=first,
            item_count=count,
            batch_size=2,
            resume_existing=first > 0,
        )

    _ingest_slots(
        monkeypatch,
        target_path,
        write_mode=write_mode,
        item_count=10,
        batch_size=2,
        offset=_RESUME_OFFSET,
        resume_existing=True,
    )

    committed = {0, 1, 5, 8, 9}
    expected = [slot if slot in committed else slot + _RESUME_OFFSET for slot in range(10)]
    assert _stored_slot_values(target_path, 10) == expected
    assert _active_slot_coverage(target_path) == dict.fromkeys(range(10), 1)
    assert _run_records(target_path)[-1][0]["timestamps_skipped"] == len(committed)


def _resume_with_negative_time_index(
    monkeypatch: pytest.MonkeyPatch, target_path: Path, write_mode: str
) -> Any:
    """Complete slots 0..99, then resume with a plugin whose legacy 1d intent is slot -1."""
    import direct_zarr_capable_test_plugin as plugin_module
    import numpy as np

    from firecube.plugin_sdk import WriteIntent

    _ingest_slots(monkeypatch, target_path, write_mode=write_mode, item_count=100)

    def last_slot(self: Any, batch: Any, ctx: Any) -> list[Any]:
        data = np.full((10,), 9999.0, dtype="float32")
        return [WriteIntent(group="data", array="data", ts_index=-1, data=data, kind="1d")]

    monkeypatch.setattr(
        plugin_module.DirectZarrCapableTestIngestor, "build_write_intents", last_slot
    )
    args = _ingest_args(
        "direct_zarr_capable_test_plugin",
        _RESUME_PRODUCT,
        target_path,
        resume_existing=True,
        write_mode=write_mode,
    )
    return CliRunner().invoke(cli, args)


def test_direct_resume_refuses_a_negative_time_index_and_keeps_the_last_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target_path = tmp_path / "out.zarr"

    result = _resume_with_negative_time_index(monkeypatch, target_path, "direct")

    assert result.exit_code == 2, result.output
    assert "A resume cannot judge a negative time index" in result.output
    assert _stored_slot_values(target_path, 100)[99] == 99.0
    assert [run["status"] for run, _ in _run_records(target_path)] == ["complete", "failed"]


def test_direct_resume_on_a_store_without_a_span_writes_a_negative_time_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import direct_zarr_capable_test_plugin as plugin_module
    import numpy as np

    from firecube.plugin_sdk import WriteIntent

    target_path = tmp_path / "out.zarr"
    # The preallocated array has its full length and no span, so slot -1 is the last slot.
    preallocated = CliRunner().invoke(
        cli,
        [
            *("zarr", "preallocate", "direct_zarr_capable_test_plugin"),
            *("--target", target_path.as_uri(), "--product-name", _RESUME_PRODUCT),
            *("--storage-type", "local", "--storage-driver", "fsspec"),
            *("--write-mode", "direct"),
        ],
    )
    assert preallocated.exit_code == 0, preallocated.output

    def last_slot(self: Any, batch: Any, ctx: Any) -> list[Any]:
        data = np.full((10,), 9999.0, dtype="float32")
        return [WriteIntent(group="data", array="data", ts_index=-1, data=data, kind="1d")]

    monkeypatch.setattr(
        plugin_module.DirectZarrCapableTestIngestor, "build_write_intents", last_slot
    )
    args = _ingest_args(
        "direct_zarr_capable_test_plugin",
        _RESUME_PRODUCT,
        target_path,
        resume_existing=True,
    )

    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0, result.output
    assert _stored_slot_values(target_path, 1000)[999] == 9999.0


def test_staged_resume_skips_the_slot_of_a_negative_time_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target_path = tmp_path / "out.zarr"

    result = _resume_with_negative_time_index(monkeypatch, target_path, "staged")

    assert result.exit_code == 0, result.output
    assert _stored_slot_values(target_path, 100)[99] == 99.0
    assert [run["status"] for run, _ in _run_records(target_path)] == ["complete", "complete"]


def test_divergent_epoch_raises_conflict(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import direct_zarr_capable_test_plugin as plugin_module

    target_path = tmp_path / "out.zarr"
    _run_ingest(
        "direct_zarr_capable_test_plugin",
        "direct_zarr_capable_test_product",
        target_path,
    )

    def different_epoch_index_spec(self: Any, ctx: Any) -> IndexSpec:
        _ = (self, ctx)
        return IndexSpec(
            name="direct_zarr_capable_fixture_v2",
            groups={
                "data": RegularTimeAxis(
                    coordinate="timestamp",
                    epoch="2025-01-01T00:00:00Z",
                    cadence_s=1,
                    mode="exact",
                    slot_count=1000,
                )
            },
        )

    monkeypatch.setattr(
        plugin_module.DirectZarrCapableTestIngestor,
        "index_spec",
        different_epoch_index_spec,
    )
    result = CliRunner().invoke(
        cli,
        _ingest_args(
            "direct_zarr_capable_test_plugin",
            "direct_zarr_capable_test_product",
            target_path,
            resume_existing=True,
        ),
    )
    assert result.exit_code != 0, result.output
    assert "incompatible resolved index" in result.output, result.output


def test_non_declaring_plugin_unchanged(tmp_path: Path) -> None:
    target_path = tmp_path / "out.zarr"

    _run_ingest(
        "direct_zarr_non_capable_test_plugin",
        "direct_zarr_non_capable_test_product",
        target_path,
    )

    attrs = _root_attrs(target_path)
    assert RESOLVED_INDEX_ATTR not in attrs
    assert RESOLVED_INDEX_IDENTITY_HASH_ATTR not in attrs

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

import datetime as dt
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner

import firecube
from firecube.cli._errors import render
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager, SpanCoverage
from firecube.core.controlplane.types import EVENT_REPLACEMENT_COMMITTED
from firecube.core.errors import ManifestError, StorageError
from firecube.core.filesystem.fsspec_backend import FsspecFilesystem
from firecube.ingestor.registry import loader
from firecube.ingestor.runtime.recording import SpanRecorder
from firecube.ingestor.types.context import (
    IngestResult,
    OutputPaths,
    ResultMetrics,
)
from firecube.ingestor.types.result_metrics import PipelineMetrics, StorageMetrics
from firecube.plugin_sdk import (
    DirectZarrIngestor,
    ExecutionParams,
    GenericZarrIngestor,
    IndexSpec,
    ItemInfo,
    RegularTimeAxis,
    WriteIntent,
    ZarrArraySpec,
    ZarrGroupSpec,
)
from tests.helpers.cli_hints import run_hint
from tests.helpers.fake_stac import FakeStacApi, install_fake_stac, stac_item
from tests.helpers.ledger import ledger_entries
from tests.helpers.rows import table_row
from tests.helpers.storage import make_test_binding

pytestmark = pytest.mark.integration


def _record_completed_span_run(
    manager: ChunkManager,
    *,
    product: str,
    run_id: str,
    group: str,
    time_min: str,
    time_max: str,
    time_index_ranges: list[list[int]] | None = None,
) -> str:
    output_path = f"{manager.base_uri.rstrip('/')}/{product}"
    meta = {"plugin": "test_product", "group": group, "time_min": time_min, "time_max": time_max}
    manager.record_run_started(
        product=product,
        run_id=run_id,
        output_path=output_path,
        output_format="zarr",
        size=0,
        meta={"plugin": "test_product"},
    )
    manager.record_span(
        product=product,
        run_id=run_id,
        batch_id="batch-001",
        group=group,
        status="active",
        coverage=SpanCoverage(
            group=group,
            arrays=[f"{group}/FWI"],
            time_index_ranges=time_index_ranges or [[0, 1]],
            time_min=time_min,
            time_max=time_max,
        ),
        meta=meta,
    )
    manager.record_run_terminal(
        product=product,
        run_id=run_id,
        output_path=output_path,
        output_format="zarr",
        size=1,
        meta={"plugin": "test_product"},
        status="complete",
    )
    return f"span_{run_id}_batch-001_{group}"


def _start_run(manager: ChunkManager, *, product: str, run_id: str, output_path: str) -> None:
    manager.record_run_started(
        product=product,
        run_id=run_id,
        output_path=output_path,
        output_format="zarr",
        size=0,
        meta={"plugin": "test_product"},
    )


def _make_result(
    *,
    output_path: str,
    group: str,
    time_min: str,
    time_max: str,
    time_index_ranges: list[list[int]] | None = None,
) -> IngestResult:
    return IngestResult(
        outputs=OutputPaths(primary=output_path),
        output_format="zarr",
        metrics=ResultMetrics(
            storage=StorageMetrics(bytes=123),
            pipeline=PipelineMetrics(
                coverage=[
                    SpanCoverage(
                        group=group,
                        arrays=[f"{group}/FWI"],
                        time_index_ranges=time_index_ranges or [[0, 1]],
                        time_min=time_min,
                        time_max=time_max,
                    )
                ]
            ),
        ),
    )


def _make_empty_coverage_result(*, output_path: str) -> IngestResult:
    return IngestResult(
        outputs=OutputPaths(primary=output_path),
        output_format="zarr",
        metrics=ResultMetrics(
            storage=StorageMetrics(bytes=123),
            pipeline=PipelineMetrics(coverage=[]),
        ),
    )


def _make_run_level_result(
    *, output_path: str, group: str, time_min: str, time_max: str
) -> IngestResult:
    """An ``IngestResult`` shaped like real run-level metrics.

    ``merge_batch_metrics`` puts coverage under ``zarr.coverage`` and
    ``finalize`` replaces ``pipeline`` with the run summary (no coverage). The
    dict is coerced by ``IngestResult`` exactly as the engine produces it, so
    ``pipeline.coverage`` ends up empty and the only real coverage lives under
    ``zarr``.
    """
    return IngestResult(
        outputs=OutputPaths(primary=output_path),
        output_format="zarr",
        metrics={
            "storage": {"bytes": 123},
            "zarr": {
                "coverage": [
                    {
                        "group": group,
                        "arrays": [f"{group}/FWI"],
                        "time_index_ranges": [[0, 1]],
                        "time_min": time_min,
                        "time_max": time_max,
                    }
                ]
            },
            "pipeline": {"duration_total_s": 1.0},
        },
    )


def _read_run_wal_events(temp_workspace: Path, *, product: str, run_id: str) -> list[dict]:
    run_dir = temp_workspace / product / ".firecube" / "runs" / run_id
    events: list[dict] = []
    for path in sorted(run_dir.glob("events-*.jsonl")):
        events.extend(
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        )
    return events


def _current_state(manager: ChunkManager, *, product: str) -> dict[str, dict]:
    return manager.repo._load_current_state(product)


def _replacement_events(temp_workspace: Path, *, product: str, run_id: str) -> list[dict]:
    return [
        event
        for event in _read_run_wal_events(temp_workspace, product=product, run_id=run_id)
        if event["event_type"] == EVENT_REPLACEMENT_COMMITTED
    ]


# Rows: (old test name, record_spans). The guard must refuse empty coverage
# whether spans are recorded at the run level or were recorded per batch;
# loosening it to ``not coverage`` must not drop the ``record_spans=False`` row.
_EMPTY_COVERAGE_ROWS = (
    ("test_force_reingest_with_empty_coverage_raises_and_does_not_commit_replacement", True),
    ("test_force_reingest_empty_coverage_still_raises_when_spans_not_recorded", False),
)


def test_force_reingest_with_empty_coverage_refuses_and_keeps_prior_span(
    tmp_path: Path, subtests: pytest.Subtests
) -> None:
    """Empty new coverage refuses force_reingest and keeps the prior span active."""
    product = "test_product"
    for row_id, record_spans in _EMPTY_COVERAGE_ROWS:
        with table_row(subtests, row_id, tmp_path) as (workspace, _mp):
            output_path = str(workspace / product)
            manager = ChunkManager(binding=make_test_binding(workspace), workspace=workspace)
            recorder = SpanRecorder(manager)
            prior_key = _record_completed_span_run(
                manager,
                product=product,
                run_id="run-old",
                group="F024",
                time_min="2024-01-01T00:00:00Z",
                time_max="2024-01-02T00:00:00Z",
            )
            _start_run(manager, product=product, run_id="run-new", output_path=output_path)

            with pytest.raises(ManifestError, match="new coverage is empty") as excinfo:
                recorder.register_run(
                    result=_make_empty_coverage_result(output_path=output_path),
                    run_id="run-new",
                    product=product,
                    slice_meta={"plugin": "test_product", "group": "F024"},
                    force_reingest=True,
                    record_spans=record_spans,
                )
            assert "p.chunks.runs.abandon" in str(excinfo.value)
            run_hint(render(excinfo.value), "firecube chunks runs abandon", "--dry-run")

            current = _current_state(manager, product=product)
            assert current[prior_key]["status"] == "active"
            assert _replacement_events(workspace, product=product, run_id="run-new") == []


def test_force_reingest_with_run_level_zarr_coverage_commits_replacement(temp_workspace):
    """Regression: a force_reingest run with run-level ``zarr.coverage`` and
    spans already recorded per-batch (``record_spans=False``) must commit the
    replacement, not raise.

    This reproduces the OPERA-SEVIRI-NORDLIS benchmark failure that was reported
    as a slot-range/parallel bug. The real cause is general: run-level coverage
    lives under ``zarr.coverage`` (not ``pipeline.coverage``), and ``finalize``
    always leaves ``record_spans=False`` because batches recorded their spans.
    The guard previously fired on ``not (record_spans and coverage)``, erasing
    a legitimate replacement; it must fire only when coverage is genuinely empty.
    """
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    prior_key = _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    recorder.register_run(
        result=_make_run_level_result(
            output_path=output_path,
            group="F024",
            time_min="2024-01-01T00:00:00Z",
            time_max="2024-01-02T00:00:00Z",
        ),
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
        record_spans=False,
    )

    # The replacement is committed and the prior span is no longer active.
    assert _replacement_events(temp_workspace, product=product, run_id="run-new") != []
    current = _current_state(manager, product=product)
    assert current[prior_key]["status"] != "active"


def test_force_reingest_of_a_real_run_replaces_prior_spans_and_spans_carry_no_producer(tmp_path):
    """A producer in the register_run meta once hid prior spans from the replacement query."""
    import numpy as np
    import xarray as xr

    from firecube.plugin_sdk import GenericZarrIngestor
    from tests.helpers.storage import make_test_context

    class _Plugin(GenericZarrIngestor):
        PRODUCT_NAME = name = "reingest_producer"
        time_dim_name = "timestamp"

        def discover_source_files(self, ctx):
            return [0, 1]

        def get_batch_groups(self, items, ctx):
            return ["G"]

        def build_dataset(self, group, items, ctx):
            t = np.datetime64("2024-01-01", "ns") + np.asarray(items).astype("timedelta64[D]")
            return xr.Dataset({"v": (("timestamp",), np.ones(len(items)))}, {"timestamp": t})

    for force in (False, True):
        opts = {"pipeline_workers": 1, "no_progress": True}
        _Plugin().run(
            make_test_context(
                tmp_path,
                product="p.zarr",
                options={**opts, "force_reingest": force},
                execution=ExecutionParams(write_mode="direct"),
            )
        )

    manager = ChunkManager(binding=make_test_binding(tmp_path), workspace=tmp_path)
    spans = [
        r for r in _current_state(manager, product="p.zarr").values() if r.get("type") == "span"
    ]
    assert len({r["meta"]["run_id"] for r in spans if r["status"] == "active"}) == 1
    assert all("producer" not in (r.get("meta") or {}) for r in spans)
    assert any(
        e["event_type"] == EVENT_REPLACEMENT_COMMITTED
        for d in (tmp_path / "p.zarr" / ".firecube" / "runs").iterdir()
        for e in _read_run_wal_events(tmp_path, product="p.zarr", run_id=d.name)
    )


_STAC_SOURCE = "stac://stac-a.test/api/collections/coll-a"
_STAC_API = "https://stac-a.test/api"
_STAC_DAYS = {"a-1": 1, "a-2": 2}


class _StacSpans:
    """Mixin for the two span-writing STAC plugins below.

    Each item writes ``day + FORCE_REINGEST_BASE`` into the slot of its day, so a second run
    writes values that tell it from the first. ``FORCE_REINGEST_VARIANT`` adds a key to the
    batch-span meta only: a run with another variant never finds the earlier run's spans to
    replace, which builds the two-span store without relying on the defect.
    """

    SOURCE_ITEMS = True
    time_dim_name = "time"

    @staticmethod
    def _base() -> float:
        return float(os.environ.get("FORCE_REINGEST_BASE", "0"))

    def index_spec(self, ctx):
        return IndexSpec(
            name="stac_spans_v1",
            groups={
                "g": RegularTimeAxis(
                    coordinate="time",
                    epoch="2025-06-01T00:00:00Z",
                    cadence_s=86400,
                    mode="floor",
                    slot_count=5,
                )
            },
        )

    def inspect_item(self, item, ctx):
        return ItemInfo(coordinate=dt.datetime.fromisoformat(item.datetime.replace("Z", "+00:00")))

    def slice_meta(self, ctx):
        meta = super().slice_meta(ctx)  # pyright: ignore[reportAttributeAccessIssue]
        meta |= {"time_min": "2025-06-02T00:00:00Z", "time_max": "2025-06-03T00:00:00Z"}
        variant = os.environ.get("FORCE_REINGEST_VARIANT")
        if variant:
            meta["variant"] = variant
        return meta


class _DirectStacSpans(_StacSpans, DirectZarrIngestor):
    PRODUCT_NAME = name = "stac_spans_direct"

    def zarr_schema(self, ctx):
        array = ZarrArraySpec(
            name="values",
            shape=(5, 2),
            dtype="float32",
            chunks=(1, 2),
            dimension_names=("time", "x"),
            fill_value=-1.0,
        )
        return [ZarrGroupSpec(group="g", arrays=[array])]

    def build_write_intents(self, batch, ctx):
        position = self.resolved_index(ctx)
        return [
            WriteIntent(
                group="g",
                array="values",
                ts_index=position.position("g", self.inspect_item(item, ctx).coordinate),
                data=np.full((2,), _STAC_DAYS[item.item_id] + self._base(), dtype="float32"),
                kind="1d",
            )
            for item in batch.items
        ]


class _GenericStacSpans(_StacSpans, GenericZarrIngestor):
    PRODUCT_NAME = name = "stac_spans_generic"

    def get_batch_groups(self, items, ctx):
        return ["g"]

    def build_dataset(self, group, items, ctx):
        items = sorted(items, key=lambda item: item.item_id)
        times = np.array(
            [
                np.datetime64(self.inspect_item(i, ctx).coordinate.replace(tzinfo=None), "ns")
                for i in items
            ]
        )
        values = np.stack(
            [np.full((2,), _STAC_DAYS[i.item_id] + self._base(), dtype="float32") for i in items]
        )
        return xr.Dataset({"values": (("time", "x"), values)}, coords={"time": times, "x": [0, 1]})


@pytest.fixture
def stac_store(tmp_path, monkeypatch):
    """Serve the fake STAC API; return ``.target`` and ``.ingest(plugin, base, *opts, variant=)``.

    ``ingest`` runs the CLI against ``.target`` and asserts exit code 0.
    """
    items = [
        stac_item(
            item_id,
            "coll-a",
            {"data": (f"https://data.test/coll-a/{item_id}.nc", ["data"])},
            base=_STAC_API,
            datetime=f"2025-06-{day:02d}T00:00:07Z",
        )
        for item_id, day in _STAC_DAYS.items()
    ]
    install_fake_stac(monkeypatch, FakeStacApi(_STAC_API, items))
    for plugin in (_DirectStacSpans, _GenericStacSpans):
        monkeypatch.setitem(loader.AVAILABLE_INGESTORS, plugin.name, plugin)
    target = (tmp_path / "store.zarr").as_uri()

    def ingest(plugin, base, *options, variant=None):
        monkeypatch.setenv("FORCE_REINGEST_BASE", str(base))
        if variant is None:
            monkeypatch.delenv("FORCE_REINGEST_VARIANT", raising=False)
        else:
            monkeypatch.setenv("FORCE_REINGEST_VARIANT", variant)
        args = ["ingest", plugin.name, "-t", target, "-i", _STAC_SOURCE, "-w", "direct"]
        for option in options:
            args += option.split(" ") if option.startswith("--") else ["--option", option]
        result = CliRunner().invoke(cli, args)
        assert result.exit_code == 0, result.output
        return result

    return SimpleNamespace(target=target, ingest=ingest)


def _run_ids(target: str) -> list[str]:
    with firecube.open_product(target, format="zarr") as product:
        return [run.run_id for run in product.records.list_runs() if run.status == "complete"]


def _stored_values(target: str) -> list[float]:
    group = zarr.open_group(target.removeprefix("file://"), mode="r")
    return np.asarray(group["g/values"])[:2, 0].tolist()


# Rows: (cell id, plugin, ingest options). A slot window is a DirectZarr feature, so
# GenericZarr has no slot-window row.
_STAC_REINGEST_ROWS = (
    ("direct-serial", _DirectStacSpans, ()),
    ("direct-slot-window", _DirectStacSpans, ("--slot-start 0", "--slot-end 2")),
    ("generic-serial", _GenericStacSpans, ()),
)


@pytest.mark.parametrize(
    ("plugin", "window"),
    [pytest.param(p, w, id=row_id) for row_id, p, w in _STAC_REINGEST_ROWS],
)
def test_force_reingest_from_stac_replaces_the_earlier_span_and_keeps_run_two_data(
    stac_store, plugin, window
):
    """The earlier span is recorded replaced, so deleting it cannot remove run 2's chunks."""
    target = stac_store.target
    stac_store.ingest(plugin, 0, *window)
    stac_store.ingest(plugin, 100, "force_reingest=true", *window)
    first, second = _run_ids(target)
    assert _stored_values(target) == [101.0, 102.0]

    with firecube.open_product(target, format="zarr") as product:
        active = {run_id: len(product.records.spans_of_run(run_id)) for run_id in (first, second)}
        second_spans = product.records.spans_of_run(second)
    assert active[first] == 0, "the earlier run still holds active spans"
    assert [span.slot_ranges for span in second_spans] == [((0, 2),)]
    store = Path(target.removeprefix("file://"))
    replaced_keys = [
        key
        for event in _read_run_wal_events(store.parent, product=store.name, run_id=second)
        if event["event_type"] == EVENT_REPLACEMENT_COMMITTED
        for key in event["record"]["replaced_span_keys"]
    ]
    assert any(key.startswith(f"span_{first}_") for key in replaced_keys), replaced_keys

    delete = CliRunner().invoke(
        cli,
        [
            "chunks", "delete-span", "-t", target, "--run-id", first,
            "--include-replaced", "--yes-i-really-mean-it",
        ],
    )  # fmt: skip
    assert _stored_values(target) == [101.0, 102.0], delete.output


def _two_span_store(stac_store) -> tuple[str, str, str]:
    """Two runs, both active over slots 0 and 1 of group ``g``; returns target and run ids.

    The second run's spans carry another ``variant`` key, so no build of the engine finds
    the first run's spans to replace: the store is what a 0.1.8 force-reingest left behind.
    """
    stac_store.ingest(_DirectStacSpans, 0)
    stac_store.ingest(_DirectStacSpans, 100, "force_reingest=true", variant="b")
    first, second = _run_ids(stac_store.target)
    with firecube.open_product(stac_store.target, format="zarr") as product:
        assert [len(product.records.spans_of_run(r)) for r in (first, second)] == [1, 1]
    return stac_store.target, first, second


def test_delete_span_refuses_a_span_whose_slots_another_active_span_covers(stac_store):
    """Deleting the earlier span of two active spans over the same slots wiped run 2's data."""
    target, first, second = _two_span_store(stac_store)

    result = CliRunner().invoke(
        cli, ["chunks", "delete-span", "-t", target, "--run-id", first, "--yes-i-really-mean-it"]
    )

    assert result.exit_code != 0, result.output
    assert second in result.output
    assert _stored_values(target) == [101.0, 102.0]
    with firecube.open_product(target, format="zarr") as product:
        assert len(product.records.spans_of_run(first)) == 1
        assert len(product.records.spans_of_run(second)) == 1


def test_chunks_list_names_duplicate_active_spans_and_the_recovery(stac_store):
    """The words asserted: "duplicate", both run ids, group ``g`` and ``force_reingest``."""
    target, first, second = _two_span_store(stac_store)

    result = CliRunner().invoke(cli, ["chunks", "list", "-t", target])

    assert "duplicate" in result.output.lower(), result.output
    assert first in result.output
    assert second in result.output
    assert "force_reingest" in result.output


def test_list_spans_with_duplicates_names_both_twins_of_a_pair(stac_store):
    """The listing hides one twin of an exact-slice pair; the duplicates must still name both."""
    target, first, second = _two_span_store(stac_store)

    with firecube.open_product(target, format="zarr") as product:
        listing = product.records.list_spans_with_duplicates()

    assert [{(span.meta or {})["run_id"] for span in pair} for pair in listing.duplicates] == [
        {first, second}
    ]
    assert len(listing.spans) == 1, "the listing is the deduplicated one"


def test_chunks_list_prints_no_duplicates_warning_when_the_filters_select_neither_twin(
    stac_store,
):
    """A group filter naming another group selects no span of the pair, so it warns of none."""
    target, first, second = _two_span_store(stac_store)

    result = CliRunner().invoke(cli, ["chunks", "list", "-t", target, "--meta", "group=other"])

    assert result.exit_code == 0, result.output
    assert "duplicate" not in result.output.lower(), result.output
    assert first not in result.output and second not in result.output


def test_chunks_list_pattern_matching_one_twin_still_warns_of_the_duplicates_pair(stac_store):
    """Regression guard: the twin the pattern leaves out is still named, since it holds the data."""
    target, first, second = _two_span_store(stac_store)

    result = CliRunner().invoke(
        cli, ["chunks", "list", "-t", target, "--pattern", f"span_{second}_*"]
    )

    assert result.exit_code == 0, result.output
    assert "duplicate" in result.output.lower(), result.output
    assert first in result.output and second in result.output


def test_list_spans_with_duplicates_include_replaced_does_not_pair_a_trimmed_span_with_its_overwriter(
    tmp_path,
):
    """A span trimmed by an overwrite marker is not paired with the span that overwrote it.

    The store is the legacy shape, built through the manager: raw history keeps the old span at
    slots 0-9 and the overwriter at 4-5 with ``overwrites_index_ranges``, as a v0.1.8 recorder
    left it. The listing has to apply the trim before it sweeps for duplicates.
    """
    product_name = "test_product"
    out = str(tmp_path / product_name)
    manager = ChunkManager(binding=make_test_binding(tmp_path), workspace=tmp_path)
    _record_completed_span_run(
        manager,
        product=product_name,
        run_id="old",
        group="g",
        time_index_ranges=[[0, 9]],
        **_BOUNDS,
    )
    _start_run(manager, product=product_name, run_id="carrier", output_path=out)
    manager.record_span(
        product=product_name,
        run_id="carrier",
        batch_id="b0",
        group="g",
        status="active",
        coverage=SpanCoverage(
            group="g",
            arrays=["g/FWI"],
            time_index_ranges=[[4, 5]],
            time_min=_BOUNDS["time_min"],
            time_max=_BOUNDS["time_max"],
        ),
        meta={
            "plugin": "test_product",
            "group": "g",
            "overwrites_index_ranges": [[4, 5]],
            **_BOUNDS,
        },
    )
    manager.record_run_terminal(
        product=product_name,
        run_id="carrier",
        output_path=out,
        output_format="zarr",
        size=1,
        meta={"plugin": "test_product"},
        status="complete",
    )
    raw = manager.repo.list_chunks(product=product_name, chunk_type="span", include_replaced=True)
    manager.close()
    first, second = (set(range(a, b)) for span in raw for a, b in span.slot_ranges[:1])
    assert len(raw) == 2 and first & second, "the raw history has no overlap to trim away"

    with firecube.open_product((tmp_path / product_name).as_uri(), format="zarr") as product:
        listing = product.records.list_spans_with_duplicates(include_replaced=True)

    assert len(listing.spans) == 2
    assert listing.duplicates == ()


def test_force_reingest_first_time_no_prior_spans_does_not_raise(temp_workspace):
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    recorder.register_run(
        result=_make_result(
            output_path=output_path,
            group="F024",
            time_min="2024-01-01T00:00:00Z",
            time_max="2024-01-02T00:00:00Z",
        ),
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
    )

    current = _current_state(manager, product=product)
    assert current["span_run-new_single_F024"]["status"] == "active"


def test_force_reingest_with_coverage_records_spans_before_replacement(temp_workspace):
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    recorder.register_run(
        result=_make_result(
            output_path=output_path,
            group="F024",
            time_min="2024-01-01T00:00:00Z",
            time_max="2024-01-02T00:00:00Z",
        ),
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
    )

    event_types = [
        event["event_type"]
        for event in _read_run_wal_events(temp_workspace, product=product, run_id="run-new")
    ]
    # Replacement must commit after new span coverage exists in the WAL; the
    # previous order could erase prior coverage if no replacement span followed.
    assert event_types.index("span_committed") < event_types.index(EVENT_REPLACEMENT_COMMITTED)


def test_crash_preserves_prior_spans(temp_workspace):
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    prior_key = _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    _start_run(manager, product=product, run_id="run-failed", output_path=output_path)

    recorder.register_run_failure(
        run_id="run-failed",
        product=product,
        output_path=output_path,
        output_format="zarr",
        slice_meta={"plugin": "test_product"},
        error="boom",
    )
    manager.close()
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)

    current = _current_state(manager, product=product)
    assert current[prior_key]["status"] == "active"
    assert not any(
        event["event_type"] == EVENT_REPLACEMENT_COMMITTED
        for event in _read_run_wal_events(temp_workspace, product=product, run_id="run-failed")
    )


def test_success_replaces_prior_spans(temp_workspace):
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    prior_key = _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    other_key = _record_completed_span_run(
        manager,
        product=product,
        run_id="run-other",
        group="F048",
        time_min="2024-02-01T00:00:00Z",
        time_max="2024-02-02T00:00:00Z",
    )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    recorder.register_run(
        result=_make_result(
            output_path=output_path,
            group="F024",
            time_min="2024-01-01T00:00:00Z",
            time_max="2024-01-02T00:00:00Z",
        ),
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
    )
    manager.close()
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    manager.write_checkpoint(product)

    current = _current_state(manager, product=product)
    assert current[prior_key]["status"] == "replaced"
    assert current[prior_key]["replaced_by"] == "run-new"
    assert current[other_key]["status"] == "active"
    assert current["span_run-new_single_F024"]["status"] == "active"


def test_replacement_idempotent(temp_workspace):
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    result = _make_result(
        output_path=output_path,
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )

    recorder.register_run(
        result=result,
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
    )
    recorder.register_run(
        result=result,
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
    )

    replacement_events = [
        event
        for event in _read_run_wal_events(temp_workspace, product=product, run_id="run-new")
        if event["event_type"] == EVENT_REPLACEMENT_COMMITTED
    ]
    assert len(replacement_events) == 1


def test_coverage_dedup(temp_workspace):
    product = "test_product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)

    _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    _record_completed_span_run(
        manager,
        product=product,
        run_id="run-new",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )

    assert not any(
        event["event_type"] == EVENT_REPLACEMENT_COMMITTED
        for event in _read_run_wal_events(temp_workspace, product=product, run_id="run-new")
    )

    current = _current_state(manager, product=product)
    active_spans_for_slice = [
        record
        for record in current.values()
        if record.get("type") == "span"
        and record.get("status") == "active"
        and (record.get("meta") or {}).get("group") == "F024"
    ]
    assert len(active_spans_for_slice) == 2

    summary = manager.time_coverage_summary(product=product)

    assert len(summary) == 1
    assert summary[0]["group"] == "F024"
    assert summary[0]["span_count"] == 1
    assert summary[0]["time_min"] == "2024-01-01T00:00:00Z"
    assert summary[0]["time_max"] == "2024-01-02T00:00:00Z"


def test_replacement_only_at_terminal(temp_workspace):
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    prior_key = _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    with (
        patch.object(
            ChunkManager,
            "record_run_terminal",
            side_effect=StorageError("simulated terminal write failure"),
        ),
        pytest.raises(StorageError, match="simulated terminal write failure"),
    ):
        recorder.register_run(
            result=_make_result(
                output_path=output_path,
                group="F024",
                time_min="2024-01-01T00:00:00Z",
                time_max="2024-01-02T00:00:00Z",
            ),
            run_id="run-new",
            product=product,
            slice_meta={"plugin": "test_product", "group": "F024"},
            force_reingest=True,
        )

    manager.close()
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)

    current = _current_state(manager, product=product)
    assert current[prior_key]["status"] == "active"
    entries = ledger_entries(temp_workspace / product)
    assert [entry["run_id"] for entry in entries] == ["run-old"], "run-new took a ledger number"


def test_idempotent_replay(temp_workspace):
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    prior_key = _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    recorder.register_run(
        result=_make_result(
            output_path=output_path,
            group="F024",
            time_min="2024-01-01T00:00:00Z",
            time_max="2024-01-02T00:00:00Z",
        ),
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
    )
    manager.record_replacement_committed(
        product=product,
        run_id="run-new",
        replacing_run_id="run-new",
        replaced_span_keys=[prior_key],
    )

    replacement_events = _replacement_events(temp_workspace, product=product, run_id="run-new")
    assert len(replacement_events) == 1


def test_force_reingest_keeps_prior_spans_until_completion_and_rebuilds_replacement_state(
    temp_workspace,
):
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    prior_key = _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )

    initial_spans = manager.list_spans(product=product, chunk_type="span")
    assert [span.key for span in initial_spans] == [prior_key]
    assert initial_spans[0].status == "active"

    _start_run(manager, product=product, run_id="run-new", output_path=output_path)
    manager.record_run_started_with_replacement(
        product=product,
        run_id="run-new",
        replaces=[prior_key],
    )

    in_flight_current = _current_state(manager, product=product)
    assert in_flight_current[prior_key]["status"] == "active"
    assert _replacement_events(temp_workspace, product=product, run_id="run-new") == []

    recorder.register_run(
        result=_make_result(
            output_path=output_path,
            group="F024",
            time_min="2024-01-01T00:00:00Z",
            time_max="2024-01-02T00:00:00Z",
        ),
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
    )
    manager.close()
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    manager.write_checkpoint(product)

    final_current = _current_state(manager, product=product)
    assert final_current[prior_key]["status"] == "replaced"
    assert final_current[prior_key]["replaced_by"] == "run-new"
    assert final_current["span_run-new_single_F024"]["status"] == "active"

    final_spans = manager.list_spans(product=product, chunk_type="span")
    assert [span.key for span in final_spans] == ["span_run-new_single_F024"]
    assert final_spans[0].status == "active"
    assert (final_spans[0].meta or {})["run_id"] == "run-new"

    summary = manager.time_coverage_summary(product=product)

    assert len(summary) == 1
    assert summary[0]["group"] == "F024"
    assert summary[0]["span_count"] == 1
    assert summary[0]["time_min"] == "2024-01-01T00:00:00Z"
    assert summary[0]["time_max"] == "2024-01-02T00:00:00Z"


def test_replacement_independent_of_run_id_ordering(temp_workspace):
    """Dedupe winner must be the run with the highest ``started_at``, NOT the
    lexicographically-greatest ``run_id``.

    Regression: ``_dedupe_active_spans`` previously compared ``run_id``
    strings, so a newer run with an earlier-sorting id (e.g. "aaa" after
    "zzz") was silently discarded from ``list_spans`` output. The
    replacement recorder also went through the deduped facade, so the
    prior span it should mark replaced was hidden and never sealed. This
    test uses run_ids that sort in the reverse of temporal order to prove
    the fix is temporal-based, not lex-based.
    """
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    recorder = SpanRecorder(manager)

    prior_key = _record_completed_span_run(
        manager,
        product=product,
        run_id="zzz-older",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )

    _start_run(manager, product=product, run_id="aaa-newer", output_path=output_path)
    recorder.register_run(
        result=_make_result(
            output_path=output_path,
            group="F024",
            time_min="2024-01-01T00:00:00Z",
            time_max="2024-01-02T00:00:00Z",
        ),
        run_id="aaa-newer",
        product=product,
        slice_meta={"plugin": "test_product", "group": "F024"},
        force_reingest=True,
    )

    replacement_events = _replacement_events(temp_workspace, product=product, run_id="aaa-newer")
    assert len(replacement_events) == 1
    assert prior_key in replacement_events[0]["record"]["replaced_span_keys"]

    manager.close()
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    manager.write_checkpoint(product)

    current = _current_state(manager, product=product)
    assert current[prior_key]["status"] == "replaced"
    assert current[prior_key]["replaced_by"] == "aaa-newer"
    assert current["span_aaa-newer_single_F024"]["status"] == "active"

    final_spans = manager.list_spans(product=product, chunk_type="span")
    assert [span.key for span in final_spans] == ["span_aaa-newer_single_F024"]
    assert final_spans[0].status == "active"
    assert (final_spans[0].meta or {})["run_id"] == "aaa-newer"


def test_force_reingest_leaves_other_groups_active(temp_workspace):
    """A force_reingest of group_a slots 5 to 14 must not touch the spans of group_b."""
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    bounds = {"time_min": "2024-01-01T00:00:00Z", "time_max": "2024-01-02T00:00:00Z"}
    for run_id, group, slots in (("run-a0", "group_a", [[0, 9]]), ("run-b0", "group_b", [[5, 14]])):
        b_key = _record_completed_span_run(
            manager,
            product=product,
            run_id=run_id,
            group=group,
            time_index_ranges=slots,
            **bounds,
        )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    SpanRecorder(manager).register_run(
        result=_make_result(
            output_path=output_path, group="group_a", time_index_ranges=[[5, 14]], **bounds
        ),
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product"},
        force_reingest=True,
    )

    group_b = manager.list_spans(product=product, group="group_b")
    assert [span.key for span in group_b] == [b_key]
    assert manager.slot_coverage(product=product, group="group_b") == {"group_b": ((5, 15),)}


def test_force_reingest_footprint_is_exact_per_batch(
    temp_workspace,
):
    """Spans of ga at [0, 14] and [20, 29] give that footprint, not their hull, and none for gb."""
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    bounds = {"time_min": "2024-01-01T00:00:00Z", "time_max": "2024-01-02T00:00:00Z"}
    for run_id, group, slots in (
        ("run-a0", "ga", [[0, 14]]),
        ("run-a1", "ga", [[20, 29]]),
        ("run-b0", "gb", [[0, 29]]),
    ):
        b_key = _record_completed_span_run(
            manager, product=product, run_id=run_id, group=group, time_index_ranges=slots, **bounds
        )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)
    for batch_id, slots in (("batch-001", [[0, 14]]), ("batch-002", [[20, 29]])):
        manager.record_span(
            product=product,
            run_id="run-new",
            batch_id=batch_id,
            group="ga",
            status="active",
            coverage=SpanCoverage(
                group="ga",
                arrays=["ga/FWI"],
                time_index_ranges=slots,
                time_min=bounds["time_min"],
                time_max=bounds["time_max"],
            ),
            meta={"plugin": "test_product", "group": "ga", **bounds},
        )

    SpanRecorder(manager).register_run(
        result=_make_result(
            output_path=output_path, group="ga", time_index_ranges=[[0, 14], [20, 29]], **bounds
        ),
        run_id="run-new",
        product=product,
        slice_meta={"plugin": "test_product", "group": "ga"},
        force_reingest=True,
    )

    (entry,) = [e for e in ledger_entries(temp_workspace / product) if e["run_id"] == "run-new"]
    assert entry["footprint"] == {"ga": [[0, 14], [20, 29]]}
    assert manager.slot_coverage(product=product) == {"ga": ((0, 15), (20, 30)), "gb": ((0, 30),)}
    assert [s.key for s in manager.list_spans(product=product, group="gb")] == [b_key]


_BOUNDS = {"time_min": "2024-01-01T00:00:00Z", "time_max": "2024-01-02T00:00:00Z"}


def _force_partial(
    manager: ChunkManager, run_id: str, slots: list[list[int]], per_batch: bool = False
) -> None:
    """A force_reingest of group ``g`` that overwrites the inclusive ``slots``.

    With ``per_batch`` each range is recorded as its own batch span before the run ends.
    """
    output_path = f"{manager.base_uri.rstrip('/')}/test_product"
    _start_run(manager, product="test_product", run_id=run_id, output_path=output_path)
    for index, pair in enumerate(slots if per_batch else []):
        manager.record_span(
            product="test_product",
            run_id=run_id,
            batch_id=f"b{index}",
            group="g",
            status="active",
            coverage=SpanCoverage(
                group="g",
                arrays=["g/FWI"],
                time_index_ranges=[pair],
                time_min=_BOUNDS["time_min"],
                time_max=_BOUNDS["time_max"],
            ),
            meta={"plugin": "test_product", "group": "g", **_BOUNDS},
        )
    SpanRecorder(manager).register_run(
        result=_make_result(output_path=output_path, group="g", time_index_ranges=slots, **_BOUNDS),
        run_id=run_id,
        product="test_product",
        slice_meta={"plugin": "test_product"},
        force_reingest=True,
        record_spans=not per_batch,
    )


def _slots(manager: ChunkManager) -> dict[str, tuple[tuple[int, int], ...]]:
    return {s.key: s.slot_ranges for s in manager.list_spans(product="test_product")}


@pytest.mark.parametrize(
    ("rival", "old_slots"),
    [
        ("same_slots", ((0, 4), (6, 10))),
        ("other_slot", ((0, 4), (6, 7), (8, 10))),
        ("replaces_old", None),
    ],
)
def test_a_replanned_force_reingest_keeps_what_the_rival_did(
    temp_workspace, monkeypatch, rival, old_slots
):
    """Old covers [0, 9]; this force_reingest of [4, 5] plans, then a rival entry lands first."""
    product = "test_product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    other = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    old = _record_completed_span_run(
        manager, product=product, run_id="old", group="g", time_index_ranges=[[0, 9]], **_BOUNDS
    )
    fired: list[bool] = []
    real = FsspecFilesystem.create_if_absent

    def before_the_create(self, uri, *args, **kwargs):
        if "/.firecube/ledger/" in str(uri) and not fired:
            fired.append(True)
            if rival == "replaces_old":
                other.mark_chunks_replaced([old], product, 1.0)
            else:
                _force_partial(other, "rival", [[7, 7]] if rival == "other_slot" else [[4, 5]])
        return real(self, uri, *args, **kwargs)

    monkeypatch.setattr(FsspecFilesystem, "create_if_absent", before_the_create)

    _force_partial(manager, "force", [[4, 5]])

    (entry,) = [e for e in ledger_entries(temp_workspace / product) if e["run_id"] == "force"]
    assert (entry["n"], entry["base"]) == (3, 2), "the entry was not planned on the rival's entry"
    assert entry["replans"] >= 1
    fresh = _slots(
        ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    )
    assert fresh.get(old) == old_slots
    assert fresh["span_force_single_g"] == ((4, 6),)


@pytest.mark.parametrize("case", ["second_force", "carrier_removed"])
def test_replacing_a_trim_carrier_leaves_the_old_span_trimmed(temp_workspace, case):
    """The span that overwrote [4, 5] of old is replaced or removed: old must not cover them again."""
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    old = _record_completed_span_run(
        manager,
        product="test_product",
        run_id="old",
        group="g",
        time_index_ranges=[[0, 9]],
        **_BOUNDS,
    )
    _force_partial(manager, "first", [[4, 5]])

    if case == "second_force":
        _force_partial(manager, "second", [[4, 5]])
    else:
        manager.mark_chunks_replaced(["span_first_single_g"], "test_product", 1.0)

    assert _slots(manager)[old] == ((0, 4), (6, 10))


def test_a_span_delete_over_overwritten_slots_leaves_old_trimmed(
    temp_workspace,
):
    """Deleting the span that overwrote slots 4 and 5 removes their payload; old must not claim it."""
    import numpy as np
    import zarr

    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    group = zarr.open_group(str(temp_workspace / "test_product"), mode="a", zarr_format=3)
    array = group.require_group("g").create_array(
        "FWI",
        shape=(10,),
        chunks=(2,),
        dtype="f4",
        fill_value=float("nan"),
        dimension_names=("timestamp",),
    )
    array[:] = np.arange(10, dtype="f4")
    old = _record_completed_span_run(
        manager,
        product="test_product",
        run_id="old",
        group="g",
        time_index_ranges=[[0, 9]],
        **_BOUNDS,
    )
    _force_partial(manager, "force", [[4, 5]])
    target = next(s for s in manager.list_spans(product="test_product") if "force" in s.key)

    result = manager.delete_spans([target], time_dim_name="timestamp")

    assert not result["errors"], result["errors"]
    assert np.isnan(array[4:6]).all()
    assert _slots(manager)[old] == ((0, 4), (6, 10))


@pytest.mark.parametrize("per_batch", [False, True], ids=["run_spans", "batch_spans"])
def test_a_third_run_after_the_first_replan_leaves_no_old_span(
    temp_workspace, monkeypatch, per_batch
):
    """Old covers [0, 9]. A rival trims it before the first create and a third run replaces the
    rest before the second: the run plans three times, old stays gone, and so do the slots of
    the third run once it is deleted."""
    import numpy as np
    import zarr

    product = "test_product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    other = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    array = zarr.open_group(str(temp_workspace / product), mode="a", zarr_format=3)
    array = array.require_group("g").create_array(
        "FWI", shape=(10,), chunks=(1,), dtype="f4", fill_value=float("nan"),
        dimension_names=("timestamp",),
    )  # fmt: skip
    array[:] = np.arange(10, dtype="f4")
    old = _record_completed_span_run(
        manager, product=product, run_id="old", group="g", time_index_ranges=[[0, 9]], **_BOUNDS
    )
    rivals = iter([("rival", [[4, 5]]), ("third", [[0, 3], [6, 9]])])
    busy: list[bool] = []
    real = FsspecFilesystem.create_if_absent

    def before_the_create(self, uri, *args, **kwargs):
        if "/.firecube/ledger/" in str(uri) and not busy:
            busy.append(True)
            if rival := next(rivals, None):
                _force_partial(other, *rival, per_batch)
            busy.clear()
        return real(self, uri, *args, **kwargs)

    monkeypatch.setattr(FsspecFilesystem, "create_if_absent", before_the_create)

    _force_partial(manager, "force", [[4, 5]], per_batch)

    (entry,) = [e for e in ledger_entries(temp_workspace / product) if e["run_id"] == "force"]
    assert (entry["n"], entry["base"]) == (4, 3)
    assert entry["replans"] >= 2
    fresh = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    assert old not in _slots(fresh), "the trims of the earlier plan brought old back"
    third = [s for s in fresh.list_spans(product=product) if "third" in s.key]
    result = fresh.delete_spans(third, time_dim_name="timestamp")
    assert not result["errors"], result["errors"]
    assert fresh.slot_coverage(product=product) == {"g": ((4, 6),)}


def test_refused_commit_after_complete_is_never_complete(
    temp_workspace,
):
    """A force_reingest whose commit is refused must not leave the run complete."""
    product = "test_product"
    output_path = str(temp_workspace / product)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_completed_span_run(
        manager,
        product=product,
        run_id="run-old",
        group="F024",
        time_min="2024-01-01T00:00:00Z",
        time_max="2024-01-02T00:00:00Z",
    )
    _start_run(manager, product=product, run_id="run-new", output_path=output_path)

    with pytest.raises(ManifestError, match="new coverage is empty"):
        SpanRecorder(manager).register_run(
            result=_make_empty_coverage_result(output_path=output_path),
            run_id="run-new",
            product=product,
            slice_meta={"plugin": "test_product", "group": "F024"},
            force_reingest=True,
        )

    run_json = temp_workspace / product / ".firecube" / "runs" / "run-new" / "run.json"
    assert json.loads(run_json.read_text(encoding="utf-8"))["status"] != "complete"
    assert [r.status for r in manager.list_runs(product=product) if r.run_id == "run-new"] != [
        "complete"
    ]


def test_list_spans_with_duplicates_include_replaced_after_a_wider_force_reingest(tmp_path):
    """Spans replaced whole by a wider force_reingest are listed replaced and paired with nothing."""
    manager = ChunkManager(binding=make_test_binding(tmp_path), workspace=tmp_path)
    for run_id, ranges in (("one", [[2, 2]]), ("two", [[3, 3]])):
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id=run_id,
            group="g",
            time_index_ranges=ranges,
            **_BOUNDS,
        )
    _force_partial(manager, "wide", [[2, 3]])
    manager.close()

    with firecube.open_product((tmp_path / "test_product").as_uri(), format="zarr") as product:
        current = product.records.list_spans_with_duplicates()
        everything = product.records.list_spans_with_duplicates(include_replaced=True)
    assert [span.key for span in current.spans] == ["span_wide_single_g"]
    assert current.duplicates == ()
    assert {span.key: span.status for span in everything.spans} == {
        "span_one_batch-001_g": "replaced",
        "span_two_batch-001_g": "replaced",
        "span_wide_single_g": "active",
    }
    assert everything.duplicates == ()


@pytest.mark.parametrize("include_replaced", [False, True])
def test_list_spans_with_duplicates_reports_two_active_spans_over_one_slot(
    stac_store, include_replaced
):
    target, first, second = _two_span_store(stac_store)
    with firecube.open_product(target, format="zarr") as product:
        listing = product.records.list_spans_with_duplicates(include_replaced=include_replaced)
    assert [{(span.meta or {})["run_id"] for span in pair} for pair in listing.duplicates] == [
        {first, second}
    ]

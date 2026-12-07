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

import copy
import dataclasses
import json
import time
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any

import pytest
import zarr
from click.testing import CliRunner

from firecube import open_product
from firecube._api import chunks as chunks_module
from firecube.cli.chunks._claims import claims_group
from firecube.cli.chunks._compact import compact_group
from firecube.cli.chunks._runs import runs_group
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane import types as cp
from firecube.core.controlplane._wal_writer import StalePlanAfterDeletionError, StalePlanError
from firecube.core.controlplane.deletion import DeletionEngine
from firecube.core.controlplane.types import ClaimInfo, RunInfo, SpanCoverage, SpanInfo
from firecube.core.errors import ConfigurationError, FirecubeError, ManifestError
from firecube.core.product.open import open_product as open_core_product
from firecube.core.storage.driver_config import StorageDriverConfig
from tests.helpers.chunks import bound
from tests.helpers.runs import damage_run, run_dir_of
from tests.helpers.storage import make_test_binding


class _FakeClaimsManager:
    def __init__(self) -> None:
        self.cleared: list[tuple[str, str, bool]] = []

    def held_claims(self, *, product=None):
        _ = product
        return [
            ClaimInfo(
                product="TEST_PRODUCT.zarr",
                domain="TEST_PRODUCT.zarr:zarr_group:F024",
                owner_id="run-001",
                claim_path="s3://bucket/TEST_PRODUCT.zarr/.firecube/claims/abc.json",
                acquired_at=time.time(),
                last_heartbeat_at=time.time(),
                heartbeat_interval_s=30,
                stale_threshold_s=120,
            )
        ]

    def clear_claim(self, *, product, domain_id, force=False):
        self.cleared.append((product, domain_id, force))
        return True


class _FakeSnapshotManager:
    def write_checkpoint(self, product):
        return {
            "product": product,
            "checkpoint": 123,
            "head": 123,
            "written": True,
            "manifest": None,
            "repaired": [],
        }


class _FakeRunsManager:
    def __init__(self) -> None:
        self.abandoned: list[tuple[str, str, str]] = []

    def list_runs(self, *, product, status=None):
        _ = status
        return [
            RunInfo(
                product=product,
                run_id="run-001",
                status="started",
                run_dir="/tmp/run-001",
                run_uri="file:///tmp/run-001",
                started_at=time.time(),
                updated_at=time.time(),
                completed_at=None,
                events=2,
                parts=1,
            )
        ]

    def abandon_run(self, *, product, run_id, reason, meta=None):
        _ = meta
        self.abandoned.append((product, run_id, reason))
        return {"product": product, "run_id": run_id, "status": "abandoned", "abandoned": True}


def test_chunks_claims_list_json(monkeypatch):
    runner = CliRunner()
    monkeypatch.setattr(
        "firecube.cli.chunks._claims.scoped_products",
        lambda *args, **kwargs: [bound(_FakeClaimsManager())],
    )

    result = runner.invoke(
        claims_group,
        ["list", "--target", "file:///tmp/TEST_PRODUCT.zarr", "--format", "json"],
        obj={},
    )

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload[0]["domain"] == "TEST_PRODUCT.zarr:zarr_group:F024"
    assert payload[0]["stale"] is False


def test_chunks_claims_clear(monkeypatch):
    runner = CliRunner()
    manager = _FakeClaimsManager()
    product_uri = "file:///tmp/TEST_PRODUCT.zarr"
    monkeypatch.setattr(
        "firecube.cli.chunks._claims.target_product",
        lambda *args, **kwargs: bound(manager),
    )

    result = runner.invoke(
        claims_group,
        [
            "clear",
            "--target",
            product_uri,
            "--domain",
            "TEST_PRODUCT.zarr:zarr_group:F024",
            "--force",
            "--yes-i-really-mean-it",
        ],
        obj={},
    )

    assert result.exit_code == 0
    assert manager.cleared == [("TEST_PRODUCT.zarr", "TEST_PRODUCT.zarr:zarr_group:F024", True)]


def test_chunks_compact_rebuild_json(monkeypatch):
    runner = CliRunner()
    product_uri = "file:///tmp/TEST_PRODUCT.zarr"
    monkeypatch.setattr(
        "firecube.cli.chunks._compact.target_product",
        lambda *args, **kwargs: bound(_FakeSnapshotManager()),
    )

    result = runner.invoke(
        compact_group,
        ["rebuild", "--target", product_uri, "--format", "json"],
        obj={},
    )

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["checkpoint"] == 123


def test_chunks_runs_list_json(monkeypatch):
    runner = CliRunner()
    product_uri = "file:///tmp/TEST_PRODUCT.zarr"
    monkeypatch.setattr(
        "firecube.cli.chunks._runs.target_product",
        lambda *args, **kwargs: bound(_FakeRunsManager()),
    )

    result = runner.invoke(
        runs_group,
        ["list", "--target", product_uri, "--format", "json"],
        obj={},
    )

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload[0]["run_id"] == "run-001"
    assert payload[0]["stale"] is False


def test_chunks_runs_list_help_shows_status():
    runner = CliRunner()

    result = runner.invoke(runs_group, ["list", "--help"], obj={})

    assert result.exit_code == 0
    assert "--status" in result.output


def test_chunks_runs_list_filters_status_with_real_manager(tmp_path, monkeypatch):
    runner = CliRunner()
    manager = ChunkManager(binding=make_test_binding(tmp_path), workspace=tmp_path)
    product = "TEST_PRODUCT.zarr"

    manager.record_run_started(
        product=product,
        run_id="run-started",
        output_path=str(tmp_path / product),
        output_format="zarr",
        size=0,
        meta={"plugin": "test"},
    )
    manager.record_run_started(
        product=product,
        run_id="run-complete",
        output_path=str(tmp_path / product),
        output_format="zarr",
        size=0,
        meta={"plugin": "test"},
    )
    manager.record_run_terminal(
        product=product,
        run_id="run-complete",
        output_path=str(tmp_path / product),
        output_format="zarr",
        size=1,
        meta={"plugin": "test"},
        status="complete",
    )
    monkeypatch.setattr(
        "firecube.cli.chunks._runs.target_product",
        lambda *args, **kwargs: bound(manager, product),
    )

    product_uri = (tmp_path / product).as_uri()
    result = runner.invoke(
        runs_group, ["list", "--target", product_uri, "--status", "started"], obj={}
    )

    assert result.exit_code == 0
    assert "run-started" in result.output
    assert "run-complete" not in result.output


def test_chunks_runs_abandon(monkeypatch):
    runner = CliRunner()
    manager = _FakeRunsManager()
    product_uri = "file:///tmp/TEST_PRODUCT.zarr"
    monkeypatch.setattr(
        "firecube.cli.chunks._runs.target_product",
        lambda *args, **kwargs: bound(manager),
    )

    result = runner.invoke(
        runs_group,
        [
            "abandon",
            "--target",
            product_uri,
            "--run-id",
            "run-001",
            "--reason",
            "stale",
            "--yes-i-really-mean-it",
        ],
        obj={},
    )

    assert result.exit_code == 0
    assert manager.abandoned == [("TEST_PRODUCT.zarr", "run-001", "stale")]


METHODS = ["delete", "delete_span"]


@contextmanager
def _store(path):
    """A product at `path` holding one span of run "old" over slots 0 and 1."""
    root = zarr.open_group(str(path), mode="w", zarr_format=3, use_consolidated=False)
    root.create_array("data/value", shape=(3,), chunks=(1,), dtype="f4", dimension_names=("timestamp",))[:] = 1.0  # fmt: skip
    with open_product(path.as_uri(), format="zarr", product_name="same", require_label=False) as p:
        _record(p, "old", 0, 1)
        yield p


@contextmanager
def _manager(p):
    uri, label = p.identity.product_uri, p.label
    with open_core_product(uri, format="zarr", product_name=label, require_label=False) as core:
        yield core.manager


def _run_args(p, run_id) -> dict[str, Any]:
    uri = p.identity.product_uri.to_str()
    return {"product": p.label, "run_id": run_id, "output_path": uri, "output_format": "zarr", "size": 0, "meta": {}}  # fmt: skip


def _record(p, run_id, first, last=None):
    ranges = [[first, first if last is None else last]]
    coverage = SpanCoverage(group="data", arrays=["data/value"], aligned=True, time_index_ranges=ranges, time_dim_name="timestamp")  # fmt: skip
    with _manager(p) as m:
        m.record_run_started(**_run_args(p, run_id))
        m.record_span(product=p.label, run_id=run_id, batch_id="b", group="data", status="active", coverage=coverage, meta={"group": "data"})  # fmt: skip
        m.record_run_terminal(**_run_args(p, run_id), status="complete")


def _record_chunk(p, stamp):
    record = {"type": "chunk", "key": "data/value/c/0", "size": 4, "timestamp": stamp, "status": "active", "schema_version": cp.SCHEMA_VERSION}  # fmt: skip
    with _manager(p) as m:
        m.record_run_started(**_run_args(p, "chunk-run"))
        m.repo._writer(p.label, "chunk-run", resume_existing=True).append(cp.EVENT_RECORD_UPSERT, record, meta={}, flush=True)  # fmt: skip
        m.record_run_terminal(**_run_args(p, "chunk-run"), status="complete")


def _plan(p, method):
    return p.chunks.delete_plan(chunk_type="span") if method == "delete" else p.chunks.delete_span_plan()  # fmt: skip


def _run(p, method, plan):
    return p.chunks.delete(plan, manifest_only=True) if method == "delete" else p.chunks.delete_span(plan)  # fmt: skip


def _state(p, path):
    spans = [(s.key, s.timestamp, s.slot_ranges) for s in p.records.list_spans(chunk_type="span")]
    return spans, sorted(f.name for f in (path / "data/value/c").iterdir())


@pytest.fixture
def product(tmp_path):
    with _store(tmp_path / "a") as p:
        yield p


def _trim(p):
    (old,) = p.records.list_spans(chunk_type="span")
    with _manager(p) as m:
        m.repo._wal_writer.record_span_removals(
            product=p.label, removals={old.key: [[0, 0]]}, replacement_timestamp=time.time()
        )
    (new,) = p.records.list_spans(chunk_type="span")
    assert new.timestamp == old.timestamp and new.slot_ranges != old.slot_ranges


@pytest.mark.contract
@pytest.mark.parametrize("method", METHODS)
def test_delete_executes_its_plan_and_leaves_a_span_added_since(product, tmp_path, method):
    plan = _plan(product, method)
    _record(product, "new", 2)

    _run(product, method, plan)

    assert {s.meta["run_id"] for s in product.records.list_spans(chunk_type="span")} == {"new"}
    if method == "delete_span":
        assert [f.name for f in (tmp_path / "a/data/value/c").iterdir()] == ["2"]


@pytest.mark.contract
@pytest.mark.parametrize("method", METHODS)
def test_a_plan_of_another_store_is_refused_and_changes_nothing(product, tmp_path, method):
    with _store(tmp_path / "b") as other:
        plan = _plan(other, method)
        before = _state(product, tmp_path / "a"), _state(other, tmp_path / "b")

        with pytest.raises(ConfigurationError):
            _run(product, method, plan)

        assert (_state(product, tmp_path / "a"), _state(other, tmp_path / "b")) == before


class _Recorder:
    def __init__(self):
        self.calls = []
        span = SpanInfo(key="k", product="same", chunk_type="span", size=0, timestamp=1.0, manifest_path="m")  # fmt: skip
        self.create_deletion_plan = lambda **kw: SimpleNamespace(chunks=[span], bases={})
        self.list_spans = lambda **kw: [span]
        self.execute_deletion = lambda plan, **kw: self.calls.append("delete") or {}
        self.delete_spans = lambda spans, **kw: self.calls.append("delete_span") or {}


@pytest.mark.contract
@pytest.mark.parametrize("method", METHODS)
def test_a_plan_is_refused_by_the_same_store_reached_through_another_port(method):
    uri = "s3://bucket/same.zarr"  # one store; the endpoints share a host and differ in port
    first, second = _Recorder(), _Recorder()
    one = bound(first, "same", uri, StorageDriverConfig(endpoint_url="http://moto.local:5001"))
    two = bound(second, "same", uri, StorageDriverConfig(endpoint_url="http://moto.local:5002"))
    plan_one, plan_two = _plan(one, method), _plan(two, method)

    _run(one, method, plan_one)
    with pytest.raises(ConfigurationError):
        _run(one, method, plan_two)
    with pytest.raises(ConfigurationError):
        _run(two, method, plan_one)
    assert (first.calls, second.calls) == ([method], [])
    _run(two, method, plan_two)
    assert second.calls == [method]


@pytest.mark.contract
@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize(
    "change",
    [
        lambda p: _record(p, "old", 1),  # a successor at the planned key
        _trim,  # the same timestamp, another extent
        lambda p: p.chunks.delete(p.chunks.delete_plan(chunk_type="span"), manifest_only=True),
    ],
    ids=["successor", "trim", "removed"],
)
def test_a_changed_span_refuses_its_plan_and_changes_nothing(product, tmp_path, method, change):
    plan = _plan(product, method)
    change(product)
    before = _state(product, tmp_path / "a")

    with pytest.raises(StalePlanError):
        _run(product, method, plan)

    assert _state(product, tmp_path / "a") == before


@pytest.mark.contract
def test_a_planned_run_record_survives_unrelated_ledger_activity(product):
    plan = product.chunks.delete_plan(chunk_type="run")
    assert [c.key for c in plan.chunks] == ["run_old"]
    _record(product, "other", 2)

    product.chunks.delete(plan, manifest_only=True)

    runs = {r.key for r in product.records.list_spans(chunk_type="run")}
    assert "run_other" in runs and "run_old" not in runs


@pytest.mark.contract
def test_a_span_plan_with_replaced_spans_is_still_accepted(product):
    product.chunks.delete_span(product.chunks.delete_span_plan())
    plan = product.chunks.delete_span_plan(include_replaced=True)

    assert [s.status for s in plan.spans] == ["replaced"]
    assert not product.chunks.delete_span(plan).errors


@pytest.mark.contract
def test_a_late_successor_raises_after_deletion_and_keeps_its_records(
    product, tmp_path, monkeypatch
):
    payload = tmp_path / "a/data/value/c/0"
    _record_chunk(product, 1.0)
    plan = product.chunks.delete_plan(chunk_type="chunk")
    delete_from_storage = DeletionEngine._delete_from_storage

    def successor_lands(self, *args, **kwargs):
        payload.write_bytes(b"successor")
        _record_chunk(product, 2.0)
        return delete_from_storage(self, *args, **kwargs)

    monkeypatch.setattr(DeletionEngine, "_delete_from_storage", successor_lands)
    with pytest.raises(StalePlanAfterDeletionError) as refused:
        product.chunks.delete(plan)

    assert refused.value.deleted == ("data/value/c/0",)
    assert isinstance(refused.value, StalePlanError) and isinstance(refused.value, ManifestError)
    assert [c.timestamp for c in product.records.list_spans(chunk_type="chunk")] == [2.0]


@pytest.mark.contract
def test_dry_run_sweeps_write_nothing(product, tmp_path, monkeypatch):
    domain = cp.WriteDomain(product=product.label, category="zarr_group", name="held")
    with _manager(product) as m:
        m.record_run_started(**_run_args(product, "live"))
        held = m.acquire_claim(product=product.label, domain=domain, owner_id="held")
        files = lambda: {f: f.read_bytes() for f in (tmp_path / "a").rglob("*") if f.is_file()}  # noqa: E731
        before = files()
        monkeypatch.setattr(time, "time", lambda now=time.time: now() + 10**7)

        runs = product.chunks.runs.abandon_stale(reason="r", dry_run=True)
        claims = product.chunks.claims.clear_stale(dry_run=True)

        assert runs.previewed == ("live",) and runs.abandoned == ()
        assert claims.previewed == (domain.identifier,) and claims.cleared == ()
        assert files() == before and held


def _bytes_under(root):
    return {f: f.read_bytes() for f in root.rglob("*") if f.is_file()}


@pytest.mark.contract
def test_abandon_dry_run_reports_the_run_and_writes_nothing(product, tmp_path):
    domain = cp.WriteDomain(product=product.label, category="zarr_group", name="held")
    with _manager(product) as m:
        m.record_run_started(**_run_args(product, "live"))
        m.acquire_claim(product=product.label, domain=domain, owner_id="live")
        before = _bytes_under(tmp_path / "a")

        result = product.chunks.runs.abandon("live", reason="gone", dry_run=True)

        assert (result.run_id, result.status, result.abandoned) == ("live", "started", False)
        assert result.released_claims == ()
        assert result.dry_run is True
        assert result.confirmation_required is False
        assert result.damage is None
        assert _bytes_under(tmp_path / "a") == before
        assert product.records.read_run("live").status == "started"


@pytest.mark.contract
def test_abandon_dry_run_of_a_damaged_run_with_segments_reports_and_writes_nothing(
    product, tmp_path
):
    run_dir = run_dir_of(tmp_path / "a", "old")
    segments = len(list(run_dir.glob("events-*.jsonl")))
    damage_run(run_dir, "run_json_missing_with_segments")
    before = _bytes_under(tmp_path / "a")

    result = product.chunks.runs.abandon("old", reason="r", dry_run=True)

    assert result.run_id == "old" and result.abandoned is False
    assert result.dry_run is True and result.confirmation_required is True
    assert result.damage == "missing_run_meta" and result.event_segments == segments > 0
    assert _bytes_under(tmp_path / "a") == before


@pytest.mark.contract
def test_abandon_dry_run_of_a_damaged_unfinished_run_reports_the_confirmation(product, tmp_path):
    with _manager(product) as m:
        m.record_run_started(**_run_args(product, "live"))
    damage_run(run_dir_of(tmp_path / "a", "live"), "run_json_missing_with_segments")
    before = _bytes_under(tmp_path / "a")

    result = product.chunks.runs.abandon("live", reason="r", dry_run=True)

    assert result.dry_run is True and result.confirmation_required is True
    assert result.event_segments > 0
    assert _bytes_under(tmp_path / "a") == before


@pytest.mark.contract
def test_abandon_without_dry_run_still_abandons_the_run(product):
    with _manager(product) as m:
        m.record_run_started(**_run_args(product, "live"))

        result = product.chunks.runs.abandon("live", reason="gone", dry_run=False)

        assert (result.status, result.abandoned) == ("abandoned", True)
        assert product.records.read_run("live").status == "abandoned"


@pytest.mark.contract
def test_rebuild_dry_run_reports_the_head_and_writes_no_checkpoint(product, tmp_path):
    before = _bytes_under(tmp_path / "a")

    plan = product.chunks.compact.rebuild(dry_run=True)

    assert plan.written is False and plan.head > 0
    assert plan.dry_run is True and plan.checkpoint == 0 and plan.manifest is None
    assert _bytes_under(tmp_path / "a") == before
    assert product.chunks.compact.status().exists is False


@pytest.mark.contract
def test_rebuild_dry_run_reads_the_head_past_an_unreadable_checkpoint_hint(product, tmp_path):
    head = product.chunks.compact.rebuild(dry_run=True).head
    (tmp_path / "a/.firecube/checkpoint").mkdir(parents=True, exist_ok=True)
    (tmp_path / "a/.firecube/checkpoint/_hint.json").mkdir()
    before = _bytes_under(tmp_path / "a")

    plan = product.chunks.compact.rebuild(dry_run=True)

    assert plan.head == head > 0 and plan.written is False
    assert _bytes_under(tmp_path / "a") == before


@pytest.mark.contract
def test_rebuild_without_dry_run_still_writes_the_checkpoint(product):
    result = product.chunks.compact.rebuild(dry_run=False)

    assert result.written is True and result.checkpoint == result.head > 0
    assert product.chunks.compact.status().exists is True


@pytest.mark.contract
def test_claims_clear_without_a_claim_reports_not_cleared(product):
    assert product.chunks.claims.clear("same:zarr_group:none").cleared is False


@pytest.mark.contract
def test_compact_status_reports_no_checkpoint_before_a_rebuild(product):
    assert product.chunks.compact.status().exists is False
    product.chunks.compact.rebuild()
    assert product.chunks.compact.status().exists is True


@pytest.mark.contract
@pytest.mark.parametrize("cls", [c for c in vars(chunks_module).values() if dataclasses.is_dataclass(c) and c.__module__ == chunks_module.__name__], ids=lambda c: c.__name__)  # fmt: skip
def test_chunk_result_types_refuse_assignment(cls):
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(object.__new__(cls), dataclasses.fields(cls)[0].name, None)


@pytest.mark.contract
@pytest.mark.parametrize("method", METHODS)
def test_opaque_plan_cannot_be_constructed_by_a_caller(product, method):
    plan = _plan(product, method)

    with pytest.raises(TypeError):
        type(plan)(**{f.name: getattr(plan, f.name) for f in dataclasses.fields(plan) if f.init})


@pytest.mark.contract
@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize(
    "forge",
    [
        lambda plan: dataclasses.replace(plan, identity=plan.identity),
        copy.copy,
        copy.deepcopy,
        lambda plan: object.__new__(type(plan)),
    ],
    ids=["replace", "copy", "deepcopy", "unregistered"],
)
def test_opaque_plan_not_returned_by_delete_plan_is_refused_and_changes_nothing(
    product, tmp_path, method, forge
):
    plan = _plan(product, method)
    before = _state(product, tmp_path / "a")
    try:
        forged = forge(plan)
    except (TypeError, ValueError):
        return  # the construction itself is refused: the other way to close the door
    with pytest.raises(ConfigurationError, match="was not made by"):
        _run(product, method, forged)

    assert _state(product, tmp_path / "a") == before


@pytest.mark.contract
def test_opaque_plan_bases_refuse_item_assignment(product):
    plan = product.chunks.delete_plan(chunk_type="span")

    with pytest.raises(TypeError):
        plan.bases[product.label] = 0  # type: ignore[index]


@pytest.mark.contract
@pytest.mark.parametrize(
    "edit",
    [
        lambda s: s.record["span"]["time_index_ranges"].append([2, 2]),  # a slot no span covers
        lambda s: s.meta.update(group="elsewhere"),
    ],
    ids=["slot-range", "meta"],
)
def test_opaque_plan_display_edit_changes_nothing_that_delete_span_removes(product, tmp_path, edit):
    chunks = tmp_path / "a/data/value/c"
    payload = {f.name: f.read_bytes() for f in chunks.iterdir()}
    product.chunks.delete_span(product.chunks.delete_span_plan())
    for name in ("0", "1"):  # the planned payload is back, so the retry has work to do
        (chunks / name).write_bytes(payload[name])
    # A replaced span is acted on as listed, so its display is what a retry would read.
    plan = product.chunks.delete_span_plan(include_replaced=True)
    edit(plan.spans[0])

    product.chunks.delete_span(plan)

    assert [f.name for f in chunks.iterdir()] == ["2"]


@pytest.mark.contract
def test_opaque_plan_display_edit_changes_nothing_that_delete_removes(product):
    _record(product, "new", 2)
    plan = product.chunks.delete_plan(chunk_type="span", meta={"run_id": "old"})
    (shown,) = plan.chunks
    (other,) = [s for s in product.records.list_spans(chunk_type="span") if s.key != shown.key]
    shown.key, shown.manifest_path, shown.record = other.key, other.manifest_path, other.record

    product.chunks.delete(plan, manifest_only=True)

    assert {s.meta["run_id"] for s in product.records.list_spans(chunk_type="span")} == {"new"}


@pytest.mark.contract
@pytest.mark.parametrize("method", METHODS)
def test_opaque_plan_survives_its_handle_into_a_second_handle_on_the_store(tmp_path, method):
    with _store(tmp_path / "a") as origin:
        plan = _plan(origin, method)
    uri = (tmp_path / "a").as_uri()

    with open_product(uri, format="zarr", product_name="same", require_label=False) as second:
        _run(second, method, plan)

        assert not second.records.list_spans(chunk_type="span")


@pytest.mark.contract
@pytest.mark.parametrize("call", ["abandon", "abandon_stale"])
def test_abandon_with_an_empty_reason_is_refused_and_writes_nothing(product, monkeypatch, call):
    with _manager(product) as m:
        m.record_run_started(**_run_args(product, "live"))
        monkeypatch.setattr(time, "time", lambda now=time.time: now() + 10**7)
        runs = product.chunks.runs

        with pytest.raises(ConfigurationError, match="reason"):
            runs.abandon("live", reason="") if call == "abandon" else runs.abandon_stale(reason="")

        assert product.records.read_run("live").status == "started"


@pytest.mark.contract
def test_abandon_of_a_damaged_run_with_segments_needs_the_acknowledgement(product, tmp_path):
    damage_run(run_dir_of(tmp_path / "a", "old"), "run_json_missing_with_segments")
    before = _state(product, tmp_path / "a")
    assert before[0]

    with pytest.raises(FirecubeError):
        product.chunks.runs.abandon("old", reason="r")

    assert _state(product, tmp_path / "a") == before


def _public(record) -> dict[str, Any]:
    return {f.name: getattr(record, f.name) for f in dataclasses.fields(record)}


def _identity_dict(identity) -> dict[str, Any]:
    return {
        "product_name": identity.product_name,
        "product_uri": identity.product_uri.to_str(),
        "control_root_uri": identity.control_root_uri.to_str(),
        "format": identity.format,
    }


@pytest.mark.contract
def test_chunk_deletion_plan_to_dict_is_json_ready_and_holds_only_public_fields(product):
    plan = product.chunks.delete_plan(chunk_type="span")
    assert plan.chunks

    data = plan.to_dict()

    json.dumps(data)
    assert set(data) == {"identity", "chunks", "total_size", "products_affected", "records_without_storage", "bases"}  # fmt: skip
    assert data["total_size"] == plan.total_size
    assert sorted(data["products_affected"]) == sorted(plan.products_affected) == ["same"]
    assert data["records_without_storage"] == plan.records_without_storage
    assert len(data["chunks"]) == len(plan.chunks)
    assert data["chunks"] == [_public(c) for c in plan.chunks]
    assert data["bases"] == {str(k): v for k, v in dict(plan.bases).items()}
    assert data["identity"] == _identity_dict(plan.identity)


@pytest.mark.contract
def test_span_deletion_plan_to_dict_is_json_ready_and_holds_only_public_fields(product):
    plan = product.chunks.delete_span_plan()
    assert plan.spans

    data = plan.to_dict()

    json.dumps(data)
    assert set(data) == {"identity", "spans"}
    assert data["spans"] == [_public(s) for s in plan.spans]
    assert data["identity"] == _identity_dict(plan.identity)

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
import gzip
import hashlib
import json
import re
import shutil
import time
from types import SimpleNamespace
from typing import Any

import pytest

from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.repo import ManifestRepository
from firecube.core.controlplane.types import SpanCoverage
from firecube.core.errors import ControlPlaneCorruptionError, ManifestError
from tests.helpers.storage import make_test_binding


def _record_completed_span(
    repo: ManifestRepository,
    *,
    product: str,
    run_id: str,
    group: str,
    batch_id: str,
) -> str:
    repo.record_run_started(
        product=product,
        run_id=run_id,
        output_path=f"/tmp/{product}",
        output_format="zarr",
        size=0,
        meta={"plugin": "test"},
    )
    repo.record_span_event(
        product=product,
        run_id=run_id,
        batch_id=batch_id,
        group=group,
        status="active",
        coverage=SpanCoverage(
            group=group,
            arrays=[f"{group}/FWI"],
            time_index_ranges=[[0, 1]],
            time_min="2024-01-01T00:00:00",
            time_max="2024-01-02T00:00:00",
        ),
        meta={"plugin": "test", "group": group},
    )
    repo.record_run_terminal(
        product=product,
        run_id=run_id,
        output_path=f"/tmp/{product}",
        output_format="zarr",
        size=1,
        meta={"plugin": "test"},
        status="complete",
    )
    return f"span_{run_id}_{batch_id}_{group}"


def _record_nonterminal_span(
    repo: ManifestRepository,
    *,
    product: str,
    run_id: str,
    group: str,
    batch_id: str,
) -> None:
    repo.record_run_started(
        product=product,
        run_id=run_id,
        output_path=f"/tmp/{product}",
        output_format="zarr",
        size=0,
        meta={"plugin": "test"},
    )
    repo.record_span_event(
        product=product,
        run_id=run_id,
        batch_id=batch_id,
        group=group,
        status="active",
        coverage=SpanCoverage(
            group=group,
            arrays=[f"{group}/FWI"],
            time_index_ranges=[[0, 1]],
        ),
        meta={"plugin": "test", "group": group},
    )
    repo.record_span_event(
        product=product,
        run_id=run_id,
        batch_id=f"{batch_id}-extra",
        group=f"{group}-extra",
        status="active",
        coverage=SpanCoverage(
            group=f"{group}-extra",
            arrays=[f"{group}-extra/FWI"],
            time_index_ranges=[[2, 3]],
        ),
        meta={"plugin": "test", "group": f"{group}-extra"},
    )
    repo.close()


def _truncate_last_segment(
    temp_workspace, product: str, run_id: str, *, trim_bytes: int = 5
) -> None:
    run_dir = temp_workspace / product / ".firecube" / "runs" / run_id
    event_files = sorted(run_dir.glob("events-*.jsonl"))
    payload = event_files[-1].read_bytes()
    event_files[-1].write_bytes(payload[:-trim_bytes])


def test_mark_chunks_replaced_records_replacement_event_and_hides_key(temp_workspace):
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    key = _record_completed_span(
        repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )

    result = repo.mark_chunks_replaced([key], product, 123.0)

    assert result["marked_count"] == 1
    active = repo.list_chunks(product=product, include_replaced=False)
    assert active == []
    history = repo.list_chunks(product=product, include_replaced=True)
    assert [chunk.status for chunk in history if chunk.key == key] == ["replaced"]


def test_parse_manifest_returns_projected_history_from_control_root(temp_workspace):
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    key = _record_completed_span(
        repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )

    chunks = list(repo.parse_manifest((temp_workspace / product / ".firecube").as_uri()))

    assert len(chunks) == 1
    assert chunks[0].key == key
    assert chunks[0].manifest_path.endswith("/.firecube")


def test_torn_tail_in_last_segment_of_non_terminal_run_is_recovered(temp_workspace):
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_nonterminal_span(repo, product=product, run_id="run-001", group="F024", batch_id="b001")
    _truncate_last_segment(temp_workspace, product, "run-001")

    history = repo.list_chunks(product=product, include_replaced=True)

    assert len(history) == 1
    assert history[0].meta is not None
    assert history[0].meta["group"] == "F024"


def test_abandon_run_appends_after_existing_segments_even_if_parts_is_stale(temp_workspace):
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_nonterminal_span(repo, product=product, run_id="run-001", group="F024", batch_id="b001")

    control_root = temp_workspace / product / ".firecube"
    run_dir = control_root / "runs" / "run-001"
    run_meta_path = run_dir / "run.json"
    run_meta = json.loads(run_meta_path.read_text(encoding="utf-8"))
    run_meta["parts"] = 0
    run_meta_path.write_text(json.dumps(run_meta), encoding="utf-8")

    attempt = run_meta["attempt"]
    own = [f"events-{attempt}-00000.jsonl", f"events-{attempt}-00001.jsonl"]
    assert sorted(path.name for path in run_dir.glob("events-*.jsonl")) == own

    repo.abandon_run(product=product, run_id="run-001", reason="worker-crash")

    event_files = sorted(path.name for path in run_dir.glob("events-*.jsonl"))
    assert event_files == [*own, f"events-{attempt}-abandon.jsonl"]


def test_torn_tail_followed_by_abandon_terminal_segment_is_recovered(temp_workspace):
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_nonterminal_span(repo, product=product, run_id="run-001", group="F024", batch_id="b001")
    _truncate_last_segment(temp_workspace, product, "run-001")

    result = repo.abandon_run(product=product, run_id="run-001", reason="worker-crash")

    assert result["abandoned"] is True
    history = repo.list_chunks(product=product, include_replaced=True)
    assert len(history) == 1
    assert history[0].meta is not None
    assert history[0].meta["group"] == "F024"
    assert repo.list_runs(product=product)[0].status == "abandoned"
    assert repo.list_chunks(product=product) == []


def test_malformed_middle_line_fails_closed(temp_workspace):
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_completed_span(repo, product=product, run_id="run-001", group="F024", batch_id="b001")

    run_dir = temp_workspace / product / ".firecube" / "runs" / "run-001"
    event_file = sorted(run_dir.glob("events-*.jsonl"))[0]
    payload = event_file.read_text(encoding="utf-8").splitlines()
    payload[0] = "{not-json}"
    event_file.write_text("\n".join(payload) + "\n", encoding="utf-8")

    with pytest.raises(ControlPlaneCorruptionError):
        repo.list_chunks(product=product, include_replaced=True)


@pytest.mark.parametrize("damage", ["missing", "garbage"])
@pytest.mark.parametrize("groups", [("F024",), ("F024", "F048")], ids=["one_run", "two_runs"])
def test_damaged_checkpoint_block_falls_back_to_the_full_fold(temp_workspace, damage, groups):
    """A missing or unreadable block answers as the full fold does, with one run or several."""
    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    keys = {
        _record_completed_span(
            manager.repo, product=product, run_id=f"run-00{n}", group=group, batch_id=f"b00{n}"
        )
        for n, group in enumerate(groups, start=1)
    }
    manager.write_checkpoint(product)

    blocks = list((temp_workspace / product / ".firecube" / "checkpoint").rglob("*.json.gz"))
    assert blocks, "the checkpoint must hold a block to damage"
    for block in blocks:
        if damage == "missing":
            block.unlink()
        else:
            block.write_bytes(b"{not-json}\n")

    assert {c.key for c in manager.list_spans(product=product)} == keys


def test_missing_run_json_is_surfaced_as_damaged_and_blocks_checkpoint(temp_workspace):
    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_nonterminal_span(
        manager.repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )

    run_dir = temp_workspace / product / ".firecube" / "runs" / "run-001"
    (run_dir / "run.json").unlink()

    runs = manager.list_runs(product=product)
    assert len(runs) == 1
    assert runs[0].status == "damaged"
    assert runs[0].error == "missing_run_meta"

    with pytest.raises(ManifestError, match="damaged") as refusal:
        manager.write_checkpoint(product)
    assert "run-001" in str(refusal.value)


def test_unreadable_run_json_is_surfaced_as_damaged(temp_workspace):
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_nonterminal_span(repo, product=product, run_id="run-001", group="F024", batch_id="b001")

    run_dir = temp_workspace / product / ".firecube" / "runs" / "run-001"
    (run_dir / "run.json").write_text("{not-json}", encoding="utf-8")

    runs = repo.list_runs(product=product)
    assert len(runs) == 1
    assert runs[0].status == "damaged"
    assert runs[0].error == "unreadable_run_meta"


def test_non_terminal_runs_block_checkpoint_until_abandoned(temp_workspace):
    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_nonterminal_span(
        manager.repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )

    with pytest.raises(ManifestError, match="non-terminal runs"):
        manager.write_checkpoint(product)

    manager.abandon_run(product=product, run_id="run-001", reason="stale")
    manager.write_checkpoint(product)

    assert manager.list_spans(product=product) == ()


def test_no_checkpoint_is_written_before_the_tenth_entry(temp_workspace):
    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_completed_span(
        manager.repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )

    checkpoint = temp_workspace / product / ".firecube" / "checkpoint"
    assert not checkpoint.exists()

    manager.write_checkpoint(product)
    assert (checkpoint / "_hint.json").is_file()


def test_parallel_replay_propagates_corrupt_run_error(temp_workspace):
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_completed_span(repo, product=product, run_id="run-001", group="F024", batch_id="b001")
    _record_completed_span(repo, product=product, run_id="run-002", group="F048", batch_id="b002")

    run_dir = temp_workspace / product / ".firecube" / "runs" / "run-002"
    event_file = sorted(run_dir.glob("events-*.jsonl"))[0]
    payload = event_file.read_text(encoding="utf-8").splitlines()
    payload[0] = "{not-json}"
    event_file.write_text("\n".join(payload) + "\n", encoding="utf-8")

    with pytest.raises(ControlPlaneCorruptionError, match=re.escape(event_file.name)):
        repo.list_chunks(product=product)


def test_digestless_entry_with_unparseable_segment_line_raises_corrupt_wal_event(temp_workspace):
    """A run whose entry records no segment digests is refused on a non-JSON line, naming the event."""
    product = "product"
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_completed_span(repo, product=product, run_id="run-001", group="F024", batch_id="b001")
    control_root = temp_workspace / product / ".firecube"
    (entry,) = control_root.glob("ledger/*/*.json")
    document = json.loads(entry.read_text(encoding="utf-8"))
    assert document["run"].pop("segment_digests", None) is not None
    entry.write_text(json.dumps(document), encoding="utf-8")
    segment = sorted((control_root / "runs" / "run-001").glob("events-*.jsonl"))[0]
    lines = segment.read_text(encoding="utf-8").splitlines()
    lines[0] = "{not-json}"
    segment.write_text("\n".join(lines) + "\n", encoding="utf-8")

    with pytest.raises(ControlPlaneCorruptionError, match="Corrupt WAL event"):
        repo.list_chunks(product=product, include_replaced=True)


def _set_completed_at(temp_workspace, product: str, run_id: str, completed_at: float) -> None:
    """Skew the informational completion time that run.json records for a run."""
    run_json = temp_workspace / product / ".firecube" / "runs" / run_id / "run.json"
    run_meta = json.loads(run_json.read_text(encoding="utf-8"))
    run_meta["completed_at"] = completed_at
    run_json.write_text(json.dumps(run_meta), encoding="utf-8")


def test_fold_follows_ledger_number_not_completed_at(temp_workspace):
    """The run numbered later wins, whatever completed_at its run.json records."""
    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    old_key = _record_completed_span(
        manager.repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )
    common: dict[str, Any] = {"product": product, "run_id": "run-002"}
    manager.record_run_started(
        **common, output_path="/tmp/p", output_format="zarr", size=0, meta={"plugin": "test"}
    )
    manager.record_span(
        **common,
        batch_id="b002",
        group="F024",
        status="active",
        coverage=_span_coverage("F024", [[0, 1]]),
        meta={"plugin": "test", "group": "F024", "run_id": "run-002"},
    )
    manager.record_replacement_committed(
        **common, replacing_run_id="run-002", replaced_span_keys=[old_key]
    )
    manager.record_run_terminal(
        **common,
        output_path="/tmp/p",
        output_format="zarr",
        size=1,
        meta={"plugin": "test"},
        status="complete",
    )
    new_key = "span_run-002_b002_F024"
    # run-001 reads as completed after run-002: the old order would apply its span last.
    _set_completed_at(temp_workspace, product, "run-001", time.time() + 3600)

    assert [c.key for c in manager.list_spans(product=product)] == [new_key]


def test_run_numbered_after_a_checkpoint_stays_visible(temp_workspace):
    """A run numbered after the checkpoint is visible even if run.json dates it before."""
    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_completed_span(
        manager.repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )
    manager.write_checkpoint(product)

    _record_completed_span(
        manager.repo, product=product, run_id="run-002", group="F048", batch_id="b002"
    )
    _set_completed_at(temp_workspace, product, "run-002", 0.0)

    assert len(manager.list_spans(product=product)) == 2


def test_custom_stale_threshold_persisted_to_run_json(temp_workspace):
    """Non-default run_stale_threshold_s must be written to run.json, not the default."""
    product = "product"
    custom_threshold = 7200
    repo = ManifestRepository(
        binding=make_test_binding(temp_workspace),
        workspace=temp_workspace,
        run_stale_threshold_s=custom_threshold,
    )
    _record_completed_span(repo, product=product, run_id="run-001", group="F024", batch_id="b001")

    run_dir = temp_workspace / product / ".firecube" / "runs" / "run-001"
    run_meta = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    assert run_meta["run_stale_threshold_s"] == custom_threshold, (
        f"Expected {custom_threshold}, got {run_meta['run_stale_threshold_s']}"
    )


@pytest.mark.contract
def test_v018_cache_layout_is_ignored_and_wal_replayed(temp_workspace):
    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    key = _record_completed_span(
        manager.repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )
    manager.write_checkpoint(product)
    control_root = temp_workspace / product / ".firecube"
    shutil.rmtree(control_root / "checkpoint")
    (control_root / "snapshots").mkdir()
    old_cache = control_root / "snapshots" / "snapshot-1.jsonl"
    old_meta = old_cache.with_suffix(".meta.json")
    ghost = {"key": "span_ghost", "type": "span", "size": 0, "timestamp": 1.0, "status": "active"}
    old_cache.write_text(json.dumps({**ghost, "schema_version": "v2"}) + "\n", encoding="utf-8")
    old_meta.write_text(json.dumps({"schema_version": "v2", "records": 1}), encoding="utf-8")
    pointer = json.dumps(
        {
            "schema_version": "v2",
            "generation": "1",
            "snapshot_path": str(old_cache),
            "snapshot_meta_path": str(old_meta),
            "completed_before": 1e18,
        }
    )
    (control_root / "compact").mkdir()
    for latest in (control_root / "LATEST.json", control_root / "compact" / "LATEST.json"):
        latest.write_text(pointer, encoding="utf-8")

    assert [c.key for c in manager.list_spans(product=product)] == [key]


@pytest.mark.contract
def test_write_checkpoint_writes_a_valid_chain_that_a_fresh_reader_consumes(
    temp_workspace, monkeypatch
):
    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    key = _record_completed_span(
        manager.repo, product=product, run_id="run-001", group="F024", batch_id="b001"
    )

    manager.write_checkpoint(product)

    control_root = temp_workspace / product / ".firecube"
    checkpoint = control_root / "checkpoint"
    hint = json.loads((checkpoint / "_hint.json").read_text(encoding="utf-8"))
    manifest_file = next((checkpoint / "manifests").glob("*/*.json"))
    manifest_bytes = manifest_file.read_bytes()
    assert hint["N"] == int(manifest_file.stem)
    assert hint["sha256"] == hashlib.sha256(manifest_bytes).hexdigest()
    blocks = list((checkpoint / "blocks").glob("*/*/*.json.gz"))
    assert blocks
    records = []
    for block in blocks:
        data = block.read_bytes()
        assert hashlib.sha256(data).hexdigest().startswith(block.stem.split("-")[-1].split(".")[0])
        records.extend(gzip.decompress(data).splitlines())
    assert records
    assert not (control_root / "compact").exists()

    def forbidden(*_args, **_kwargs):
        raise AssertionError("a healthy checkpoint must answer without reading run segments")

    monkeypatch.setattr(ManifestRepository, "_read_run_events", forbidden)
    fresh = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    assert [c.key for c in fresh.list_spans(product=product)] == [key]


@pytest.mark.contract
def test_new_control_root_creates_no_cache_directory(temp_workspace):
    repo = ManifestRepository(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    _record_completed_span(repo, product="product", run_id="run-001", group="F", batch_id="b")

    control_root = temp_workspace / "product" / ".firecube"
    assert not (control_root / "snapshots").exists()
    assert not (control_root / "compact").exists()


def _span_coverage(group: str, slots: list[list[int]]) -> SpanCoverage:
    return SpanCoverage(
        group=group,
        arrays=[f"{group}/counts"],
        time_index_ranges=slots,
        time_min="2024-01-01T00:00:00",
        time_max="2024-01-02T00:00:00",
    )


def test_zombie_run_abandoned_elsewhere_shows_no_spans(temp_workspace):
    """A run another process abandoned must show no span when its owner completes it afterwards."""
    product = "product"
    owner = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    other = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    common: dict[str, Any] = {"product": product, "run_id": "run-zombie"}
    owner.record_run_started(
        **common, output_path="/tmp/p", output_format="zarr", size=0, meta={"plugin": "test"}
    )
    owner.record_span(
        **common,
        batch_id="b001",
        group="F024",
        status="active",
        coverage=_span_coverage("F024", [[0, 1]]),
        meta={"plugin": "test", "group": "F024", "run_id": "run-zombie"},
    )
    other.abandon_run(**common, reason="stale")

    with contextlib.suppress(ManifestError):
        owner.record_run_terminal(
            **common,
            output_path="/tmp/p",
            output_format="zarr",
            size=1,
            meta={"plugin": "test"},
            status="complete",
            refuse_ended=False,
        )

    observer = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    assert observer.list_spans(product=product) == ()
    assert [r.status for r in observer.list_runs(product=product)] != ["complete"]


def test_skew_span_from_a_fast_clock_stays_deleted(temp_workspace, monkeypatch):
    """A delete made with a correct clock outlasts a span completed with a clock 120 s fast."""
    from firecube.core.controlplane import events

    product = "product"
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    real_time = time.time
    with monkeypatch.context() as skewed:
        skewed.setattr(events, "time", SimpleNamespace(time=lambda: real_time() + 120))
        key = _record_completed_span(
            manager.repo, product=product, run_id="run-001", group="F024", batch_id="b001"
        )

    manager.mark_chunks_replaced([key], product, time.time())

    fresh = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    assert fresh.list_spans(product=product) == ()


def test_stale_base_delete_and_active_spans_agree_after_replan(
    temp_workspace,
):
    """A delete planned before a force_reingest took the same slots leaves payload and manifest
    in agreement: the payload is gone only if no span is active over it."""
    import numpy as np
    import zarr

    product = "product"
    store = temp_workspace / product
    group = zarr.open_group(store=str(store), mode="w", zarr_format=3).require_group("data")
    counts = group.create_array(
        "counts", shape=(4, 2), chunks=(4, 2), dtype="f4", dimension_names=("timestamp", "x")
    )
    counts[:] = np.ones((4, 2), dtype=np.float32)
    manager = ChunkManager(binding=make_test_binding(temp_workspace), workspace=temp_workspace)
    old_key = "span_run-old_b001_data"
    planned_on: tuple = ()
    # The second run is a force_reingest that takes the next number on the same slots, after
    # the delete was planned on the view that holds only the first span.
    for run_id, batch_id, replaces in (("run-old", "b001", []), ("run-new", "b002", [old_key])):
        common: dict[str, Any] = {"product": product, "run_id": run_id}
        manager.record_run_started(
            **common, output_path=str(store), output_format="zarr", size=0, meta={"plugin": "t"}
        )
        manager.record_span(
            **common,
            batch_id=batch_id,
            group="data",
            status="active",
            coverage=_span_coverage("data", [[0, 3]]),
            meta={"plugin": "t", "group": "data", "run_id": run_id},
        )
        if replaces:
            manager.record_replacement_committed(
                **common, replacing_run_id=run_id, replaced_span_keys=replaces
            )
        manager.record_run_terminal(
            **common,
            output_path=str(store),
            output_format="zarr",
            size=1,
            meta={"plugin": "t"},
            status="complete",
        )
        planned_on = planned_on or manager.list_spans(product=product)
    assert [s.key for s in planned_on] == [old_key]
    assert manager.slot_coverage(product=product, group="data") == {"data": ((0, 4),)}

    manager.delete_spans(planned_on, dry_run=False, force=False)

    assert (store / "data" / "counts" / "c" / "0" / "0").exists()
    active = manager.list_spans(product=product, include_replaced=False)
    assert [s.key for s in active] == ["span_run-new_b002_data"]
    assert manager.slot_coverage(product=product, group="data") == {"data": ((0, 4),)}

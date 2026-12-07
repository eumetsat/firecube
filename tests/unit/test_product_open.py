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

"""Open-product handle; a new module because no test covers ``core/product/open.py``."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import uuid
import warnings
import zipfile
from collections.abc import Callable, Iterator
from contextlib import ExitStack, suppress
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import boto3
import numpy as np
import pyarrow as pa
import pytest
import s3fs
import xarray as xr
import zarr
from click.testing import CliRunner

import firecube
from firecube import Product
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.releases import CURRENT_REF_KEY
from firecube.core.errors import ProductLabelMismatchError, ProductLabelMissingError
from firecube.core.product.open import open_product
from firecube.core.product.records import RevisionReaderNotBoundError
from firecube.core.storage.uri import StorageUri
from firecube.core.uris import local_path_from_target
from firecube.core.zarr.migration import ReleaseRecord
from firecube.core.zarr.region_writer import RegionZarrWriter, open_root_read_only
from firecube.ingestor.registry import loader
from firecube.ingestor.runtime.zarr.resume_cache import clear_resume_cache
from firecube.plugin_sdk import ConfigurationError, GenericParquetIngestor
from tests.helpers.storage import stamp_test_label
from tests.unit._helpers.counting_fs import CountingMotoServer
from tests.unit.test_chunk_manager import (  # noqa: F401
    HISTORY_PRODUCT,
    question_history,
)

pytestmark = pytest.mark.unit

GENERATOR = Path(__file__).resolve().parents[1] / "fixtures" / "gen_synthetic_precip_daily.py"
_CLI_EXPORTED_ENV = (
    "AWS_S3_ADDRESSING_STYLE",
    "FIRECUBE_PATH_STYLE",
    "FIRECUBE_S3_ANONYMOUS",
    "FIRECUBE_STORAGE_DRIVER",
    "FIRECUBE_STORAGE_TYPE",
)


def _store(base: Path, label: str | None = "p") -> str:
    store = base / "p.zarr"
    store.mkdir()
    (store / "zarr.json").write_text("{}")
    if label is not None:
        stamp_test_label(store, label)
    return store.as_uri()


def _tree(root: Path) -> dict[str, bytes | None]:
    return {
        p.relative_to(root).as_posix(): p.read_bytes() if p.is_file() else None
        for p in root.rglob("*")
    }


@pytest.mark.parametrize("fmt", ["zarr", "parquet"])
def test_open_product_reads_back_the_recorded_label_and_keeps_the_format(
    tmp_path: Path, fmt: str
) -> None:
    with open_product(_store(tmp_path, "recorded"), format=fmt) as product:
        assert (product.label, product.identity.format) == ("recorded", fmt)


@pytest.mark.parametrize(
    ("recorded", "name", "error", "match"),
    [
        ("recorded", "other", ProductLabelMismatchError, None),
        (None, None, ProductLabelMissingError, None),
        ("recorded", "", ValueError, "product_name"),
    ],
)
def test_open_product_refuses_a_bad_label_and_writes_nothing(
    tmp_path: Path,
    recorded: str | None,
    name: str | None,
    error: type[Exception],
    match: str | None,
) -> None:
    uri = _store(tmp_path, recorded)
    before = _tree(tmp_path / "p.zarr")
    with pytest.raises(error, match=match), open_product(uri, format="zarr", product_name=name):
        pytest.fail("the block must not run")
    assert _tree(tmp_path / "p.zarr") == before


@pytest.mark.parametrize("given", [None, "chosen"])
def test_open_product_opens_an_unlabelled_store_under_the_given_name_or_the_uri(
    tmp_path: Path, given: str | None
) -> None:
    uri = _store(tmp_path, None)
    with open_product(uri, format="zarr", product_name=given, require_label=False) as product:
        assert product.label == (given or uri)


@pytest.mark.parametrize(("touch", "fails"), [(False, False), (True, False), (True, True)])
def test_open_product_closes_only_the_manager_it_built_exactly_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, touch: bool, fails: bool
) -> None:
    closed: list[ChunkManager] = []
    real = ChunkManager.close
    monkeypatch.setattr(ChunkManager, "close", lambda self: (closed.append(self), real(self)))
    manager = None
    with suppress(KeyError), open_product(_store(tmp_path), format="zarr") as product:
        manager = product.manager if touch else None
        if fails:
            raise KeyError("boom")
    assert closed == ([manager] if touch else [])
    with pytest.raises(RuntimeError):
        _ = product.manager


def test_open_product_binds_local_and_leaves_the_environment_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    uri = _store(tmp_path)
    monkeypatch.setenv("FIRECUBE_STORAGE_TYPE", "s3")
    before = dict(os.environ)
    with open_product(uri, format="zarr") as product:
        assert product.identity.product_uri.to_str() == uri
        assert getattr(product.manager.storage_config, "storage_type", None) == "local"
    assert dict(os.environ) == before


# The read view. The history is the one that tests/unit/test_chunk_manager.py builds once:
# two groups, replaced and deleted spans, failed, abandoned and stale runs, held and stale
# claims, a snapshot and one current release.


@pytest.fixture(scope="module")
def quiet_history(
    question_history: SimpleNamespace,  # noqa: F811
    tmp_path_factory: pytest.TempPathFactory,
) -> SimpleNamespace:
    """A file copy of the history store. The two claim handles of the original renew its claim
    files every 30 seconds; the copy has no handle, so nothing writes to it between two reads."""
    root = tmp_path_factory.mktemp("quiet_history")
    shutil.copytree(question_history.root / HISTORY_PRODUCT, root / HISTORY_PRODUCT)
    return SimpleNamespace(
        root=root, product=HISTORY_PRODUCT, held_domain=question_history.held_domain
    )


@pytest.fixture
def history(quiet_history: SimpleNamespace) -> Iterator[tuple[SimpleNamespace, Product]]:
    uri = StorageUri.from_local_path(quiet_history.root / HISTORY_PRODUCT).to_str()
    with (
        firecube.open_product(uri, format="zarr") as product,
        open_product(uri, format="zarr") as core,
    ):
        snapshot_id = product.records.list_snapshots()[0].snapshot_id
        yield SimpleNamespace(**vars(quiet_history), snapshot_id=snapshot_id, core=core), product


_AGE_FIELDS = ("started_at", "timestamp", "acquired_at", "taken_at", "created_at")
_RELEASE_FIELDS = (
    "version",
    "created_at",
    "kind",
    "snapshot",
    "inventory",
    "artifact",
    "metadata_revisions",
    "note",
    "created_by_run",
)
_RELEASE_ROWS = {"list_releases", "read_release", "find_release", "current_release"}


def _age(record: Any) -> float:
    """The time the record carries: run start, span time, claim acquisition, snapshot or release."""
    return next(getattr(record, f) for f in _AGE_FIELDS if hasattr(record, f))


def _release_view(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, tuple):
        return tuple(_release_view(v) for v in value)
    return tuple(getattr(value, name) for name in _RELEASE_FIELDS)


def _check(name: str, answer: Any, expected: Any) -> None:
    """Assert the view's answer is the manager's, as tuples, oldest first by `_age`."""
    if hasattr(expected, "unreadable"):
        assert isinstance(answer.runs, tuple)
        assert isinstance(answer.unreadable, tuple)
        answer = (answer.runs, answer.unreadable)
        expected = (tuple(sorted(expected.runs, key=_age)), tuple(expected.unreadable))
    elif isinstance(expected, list | tuple):
        assert isinstance(answer, tuple)
        expected = tuple(sorted(expected, key=_age))
    if name in _RELEASE_ROWS:
        for record in answer if isinstance(answer, tuple) else (answer,):
            assert record is None or isinstance(record, ReleaseRecord)
        answer, expected = _release_view(answer), _release_view(expected)
    assert answer == expected


_SPAN_WINDOW = ("2024-01-01T00:00:00", "2024-01-12T00:00:00")
# name -> (the view's answer, the manager's answer, the answer may be empty)
_ASKS: dict[str, tuple[Callable[..., Any], Callable[..., Any], bool]] = {
    "list_runs": (lambda r, h: r.list_runs(), lambda m, h: m.list_runs(product=h.product), False),
    "list_runs_failed": (
        lambda r, h: r.list_runs(status="failed"),
        lambda m, h: m.list_runs(product=h.product, status="failed"),
        False,
    ),
    "read_run": (
        lambda r, h: r.read_run("run-a1"),
        lambda m, h: m.read_run(product=h.product, run_id="run-a1"),
        False,
    ),
    "unfinished_runs": (
        lambda r, h: r.unfinished_runs(),
        lambda m, h: m.unfinished_runs(product=h.product),
        False,
    ),
    "stale_runs": (
        lambda r, h: r.stale_runs(),
        lambda m, h: m.stale_runs(product=h.product),
        False,
    ),
    "has_runs": (lambda r, h: r.has_runs(), lambda m, h: m.has_runs(product=h.product), False),
    "latest_producer": (
        lambda r, h: r.latest_producer(),
        lambda m, h: m.latest_producer(product=h.product),
        False,
    ),
    "list_spans": (
        lambda r, h: r.list_spans(),
        lambda m, h: m.list_spans(product=h.product),
        False,
    ),
    "list_spans_filtered": (
        lambda r, h: r.list_spans(group="g1", plugin="plugA", time_overlaps=_SPAN_WINDOW),
        lambda m, h: m.list_spans(
            product=h.product, group="g1", plugin="plugA", time_overlaps=_SPAN_WINDOW
        ),
        False,
    ),
    "list_spans_with_replaced": (
        lambda r, h: r.list_spans(include_replaced=True),
        lambda m, h: m.list_spans(product=h.product, include_replaced=True),
        False,
    ),
    "spans_overlapping": (
        lambda r, h: r.spans_overlapping("g1", 0, 5),
        lambda m, h: m.spans_overlapping(product=h.product, group="g1", start=0, end=5),
        False,
    ),
    "spans_of_run": (
        lambda r, h: r.spans_of_run("run-a4"),
        lambda m, h: m.spans_of_run(product=h.product, run_id="run-a4"),
        False,
    ),
    "has_active_spans": (
        lambda r, h: r.has_active_spans(plugin="plugA"),
        lambda m, h: m.has_active_spans(product=h.product, plugin="plugA"),
        False,
    ),
    "slot_coverage": (
        lambda r, h: r.slot_coverage(),
        lambda m, h: m.slot_coverage(product=h.product),
        False,
    ),
    "slot_coverage_of_group": (
        lambda r, h: r.slot_coverage("g1"),
        lambda m, h: m.slot_coverage(product=h.product, group="g1"),
        False,
    ),
    "held_claims": (
        lambda r, h: r.held_claims(),
        lambda m, h: m.held_claims(product=h.product),
        False,
    ),
    "stale_claims": (
        lambda r, h: r.stale_claims(),
        lambda m, h: m.stale_claims(product=h.product),
        False,
    ),
    "find_claim": (
        lambda r, h: r.find_claim(h.held_domain),
        lambda m, h: m.find_claim(product=h.product, domain_id=h.held_domain),
        False,
    ),
    "find_index_record": (
        lambda r, h: r.find_index_record(),
        lambda m, h: m.find_index_record(product=h.product),
        True,
    ),
    "list_releases": (
        lambda r, h: r.list_releases(),
        lambda m, h: m.list_releases(h.product),
        False,
    ),
    "read_release": (
        lambda r, h: r.read_release("v1"),
        lambda m, h: m.read_release(h.product, "v1"),
        False,
    ),
    "find_release": (
        lambda r, h: r.find_release("v1"),
        lambda m, h: m.find_release(h.product, "v1"),
        False,
    ),
    "current_release": (
        lambda r, h: r.current_release(),
        lambda m, h: m.current_release(h.product),
        False,
    ),
    "list_snapshots": (
        lambda r, h: r.list_snapshots(),
        lambda m, h: m.list_snapshots(h.product),
        False,
    ),
    "read_snapshot": (
        lambda r, h: r.read_snapshot(h.snapshot_id),
        lambda m, h: m.read_snapshot(h.product, h.snapshot_id),
        False,
    ),
    # the history holds no metadata revision run, so the oracle is the empty answer
    "list_applied_metadata_revisions": (
        lambda r, h: r.list_applied_metadata_revisions(mark_undone=True),
        lambda m, h: (),
        True,
    ),
}


@pytest.mark.parametrize("name", _ASKS)
def test_product_records_answers_as_the_manager_method_it_delegates_to(
    history: tuple[SimpleNamespace, Product], name: str
) -> None:
    h, product = history
    view, manager, may_be_empty = _ASKS[name]
    answer, expected = view(product.records, h), manager(h.core.manager, h)
    assert may_be_empty or expected not in (None, (), [], {}, False)
    _check(name, answer, expected)


def test_records_readonly_every_method_leaves_the_control_plane_unchanged(
    history: tuple[SimpleNamespace, Product],
) -> None:
    h, product = history
    control = h.root / HISTORY_PRODUCT / ".firecube"
    before = _tree(control)
    for view, _manager, _may_be_empty in _ASKS.values():
        view(product.records, h)
    product.records.list_applied_metadata_revisions()
    assert _tree(control) == before


def test_product_records_read_release_requires_a_version(
    history: tuple[SimpleNamespace, Product],
) -> None:
    with pytest.raises(TypeError):
        history[1].records.read_release()  # pyright: ignore[reportCallIssue]


def test_product_records_current_release_follows_the_current_ref(
    history: tuple[SimpleNamespace, Product], tmp_path: Path
) -> None:
    store = tmp_path / HISTORY_PRODUCT
    shutil.copytree(history[0].root / HISTORY_PRODUCT, store)
    with open_product(store.as_uri(), format="zarr") as product:
        assert [r.version for r in product.records.list_releases()] == ["v1"]
        current = product.records.current_release()
        assert current is not None
        assert current.version == "v1"
    (store / CURRENT_REF_KEY).unlink()
    with open_product(store.as_uri(), format="zarr") as product:
        assert product.records.find_release("v1") is not None
        assert product.records.current_release() is None


def test_core_open_product_refuses_the_revision_list_and_names_the_public_door(
    quiet_history: SimpleNamespace,
) -> None:
    uri = StorageUri.from_local_path(quiet_history.root / HISTORY_PRODUCT).to_str()
    with (
        open_product(uri, format="zarr") as product,
        pytest.raises(RevisionReaderNotBoundError, match=r"firecube\.open_product"),
    ):
        product.records.list_applied_metadata_revisions()


def test_public_open_product_lists_the_revisions_as_an_empty_tuple(
    history: tuple[SimpleNamespace, Product],
) -> None:
    assert history[1].records.list_applied_metadata_revisions() == ()


def test_firecube_exports_exactly_the_public_surface_and_drops_the_release_readers() -> None:
    expected = {
        "__version__",
        # the door
        "open_product",
        "Product",
        "restore_archive",
        "discover",
        "list_products",
        "load_zarr_metadata_revisions",
        # the family classes
        "ProductArchive",
        "ProductRelease",
        "ProductSnapshot",
        "ProductZarr",
        "ProductZarrMetadata",
        "ProductZarrIndex",
        "ProductChunks",
        "ProductChunkRuns",
        "ProductChunkClaims",
        "ProductChunkCompact",
        "ProductAdvise",
        "ProductCatalog",
        "ProductParquet",
        # the definition types
        "ZarrArraySpec",
        "ZarrGroupSpec",
        "IndexSpec",
        "AxisSpec",
        "TimeAxis",
        "RegularTimeAxis",
        "IrregularTimeAxis",
        "IntegerAxis",
        # constants
        "FULL_EXTENT",
        "STORED",
        "ATTR_COORD_MANAGED",
        "ATTR_PREALLOCATED",
        # result and request types
        "AdoptionResult",
        "ArchiveCreatePlan",
        "ArchiveCreateResult",
        "ArchiveRestorePlan",
        "ArchiveRestoreResult",
        "ArchiveRestoreSource",
        "ArrayLayout",
        "AttributeVerdict",
        "ChainBackup",
        "ClaimInfo",
        "ConsolidationSummary",
        "DtypeCodecs",
        "ExtentChange",
        "GroupSlotPlan",
        "Hours",
        "IndexRebuildResult",
        "IndexVerification",
        "InstalledZarrMetadataRevision",
        "KeyEncoding",
        "LayoutProfile",
        "LayoutRule",
        "MetadataConsolidationResult",
        "MultiresPlan",
        "MultiresResult",
        "ObjectDiff",
        "ObjectVerification",
        "PreallocateDryRunGroup",
        "ProductIdentity",
        "ProductLocation",
        "ProductRecords",
        "RechunkPlan",
        "RechunkResult",
        "ReleaseCheck",
        "ReleaseCreateResult",
        "ReleaseDiff",
        "ReleaseExportResult",
        "ReleasePlan",
        "ReleaseRecord",
        "RevisionRun",
        "RunInfo",
        "RunProducer",
        "Snapshot",
        "SnapshotConsistency",
        "SnapshotPlan",
        "SnapshotPreview",
        "SnapshotRecord",
        "SnapshotRestoreResult",
        "SpanInfo",
        "SpanListing",
        "StorageDriverConfig",
        "StorageUri",
        "UnfinishedRuns",
        "UpgradeResult",
        "ZarrMetadataRevisionResult",
        "ZarrMetadataRevisionRun",
        "ChunkDeletionPlan",
        "ChunkDeletionResult",
        "SpanDeletionPlan",
        "SpanDeletionResult",
        "RunAbandonResult",
        "StaleRunSweep",
        "ClaimClearResult",
        "StaleClaimSweep",
        "CheckpointResult",
        "CheckpointStatus",
        "SnapshotDiff",
        "NodeDiff",
        "ZarrValidation",
        "BatchSizeAdvice",
        "ComplianceReport",
        "ComplianceFinding",
        "ParquetValidation",
        "ParquetFileIssue",
        "ParquetConsolidation",
        "IngestResult",
        "DiscoveryRequest",
        "SourceItem",
        "ResolvedIndexRecord",
    }
    exported = set(firecube.__all__)
    gone = {
        "list_releases_for_product",
        "read_release_for_product",
        "list_applied_zarr_metadata_revisions",
        "ReleaseListing",
        "verify_retention",
        "RetentionVerification",
        "ChunkManager",
    }
    assert (exported - expected, expected - exported, exported & gone) == (set(), set(), set())


@pytest.mark.contract
def test_import_firecube_loads_no_maintenance_or_ingestor_module() -> None:
    src = str(Path(firecube.__file__).parent.parent)
    code = (
        "import sys, firecube; print(firecube.__file__); "
        "print(sorted(m for p in ('firecube.maintenance', 'firecube.ingestor') "
        "for m in sys.modules if m == p or m.startswith(p + '.')))"
    )
    env = {**os.environ, "PYTHONPATH": src}
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True, env=env
    )
    child_file, loaded = out.stdout.splitlines()
    assert child_file == firecube.__file__, "child imported a different firecube"
    assert loaded == "[]", f"import firecube loaded: {loaded}"


# Parity of `Product.ingest` with `firecube ingest`: the same input into two fresh targets.


class _LineParquetIngestor(GenericParquetIngestor):
    """One row per line of every ``.txt`` file in the source directories."""

    PRODUCT_NAME = name = "line_parquet_parity"

    def discover_source_files(self, ctx: Any) -> list[str]:
        return [
            str(p) for s in ctx.sources for p in sorted(local_path_from_target(s).glob("*.txt"))
        ]

    def build_dataset(self, group: str, batch: Any, ctx: Any) -> pa.Table:
        rows = [
            {"file": Path(i).name, "line": n, "text": line}
            for i in batch.items
            for n, line in enumerate(Path(i).read_text().splitlines())
        ]
        return pa.Table.from_pylist(rows)


_NO_PROGRESS = {"no_progress": True}
_PARITY_CASES = [
    pytest.param(
        "precip_daily",
        "direct",
        {"layout": "areastats", **_NO_PROGRESS},
        "precip",
        False,
        id="generic_direct",
    ),
    pytest.param(
        "precip_daily",
        "staged",
        {"layout": "areastats", **_NO_PROGRESS},
        "precip",
        False,
        id="generic_staged",
    ),
    pytest.param(
        "direct_zarr_capable_test_plugin", "direct", _NO_PROGRESS, None, False, id="direct_serial"
    ),
    pytest.param(
        "direct_zarr_capable_test_plugin",
        "direct",
        _NO_PROGRESS,
        None,
        True,
        id="direct_slot_window",
    ),
    pytest.param(
        _LineParquetIngestor.name, "direct", _NO_PROGRESS, "text", False, id="parquet_direct"
    ),
]


def _outside_control_plane(root: Path) -> dict[str, str]:
    return {
        p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in root.rglob("*")
        if p.is_file() and ".firecube" not in p.relative_to(root).parts[:1]
    }


@pytest.mark.parametrize(
    ("plugin", "write_mode", "options", "inputs", "slot_window"), _PARITY_CASES
)
def test_product_ingest_writes_the_same_files_as_the_cli(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    plugin: str,
    write_mode: str,
    options: dict[str, Any],
    inputs: str | None,
    slot_window: bool,
) -> None:
    # The CLI exports storage settings to os.environ; setenv first so teardown restores them.
    for key in _CLI_EXPORTED_ENV:
        monkeypatch.setenv(key, "")
        monkeypatch.delenv(key)
    monkeypatch.setitem(loader.AVAILABLE_INGESTORS, _LineParquetIngestor.name, _LineParquetIngestor)
    source_dir = tmp_path / "in"
    source_dir.mkdir()
    if inputs == "precip":
        subprocess.run(
            [sys.executable, str(GENERATOR), str(source_dir), "1", "10"],
            check=True,
            capture_output=True,
        )
    elif inputs == "text":
        for i in range(25):
            (source_dir / f"f{i:02d}.txt").write_text("".join(f"row {i} {j}\n" for j in range(3)))
    sources = (source_dir.as_uri(),) if inputs else ()
    fmt = "parquet" if plugin == _LineParquetIngestor.name else "zarr"
    lib, cli_target = tmp_path / "lib.store", tmp_path / "cli.store"
    window: dict[str, Any] = {}
    if slot_window:
        for target in (lib, cli_target):
            with firecube.open_product(
                target.as_uri(),
                format=fmt,
                require_label=False,
                product_name="direct_zarr_capable_test_product",
            ) as p:
                p.zarr.preallocate(plugin, write_mode="direct", run_id="prealloc-fixed")
                plan = p.zarr.slots(plugin, write_mode="direct", slot_size=100)[0]
        start, end = next(iter(plan.ranges()))
        window = {"start": start, "end": end, "group": plan.name, "size": plan.slot_size}

    clear_resume_cache()
    with firecube.open_product(lib.as_uri(), format=fmt, require_label=False) as p:
        kwargs = (
            {
                "slot_window": (window["start"], window["end"]),
                "slot_group": window["group"],
                "slot_size": window["size"],
            }
            if window
            else {}
        )
        result = p.ingest(plugin, sources=sources, write_mode=write_mode, options=options, **kwargs)

    clear_resume_cache()
    args = ["ingest", plugin, "--target", cli_target.as_uri(), "--write-mode", write_mode]
    for source in sources:
        args += ["--input-data", source]
    for key, value in options.items():
        args += ["--option", f"{key}={str(value).lower()}"]
    if window:
        args += [
            *("--slot-start", str(window["start"]), "--slot-end", str(window["end"])),
            *("--slot-group", window["group"], "--slot-size", str(window["size"])),
        ]
    from firecube.cli.main import cli

    invoked = CliRunner().invoke(cli, args)
    assert invoked.exit_code == 0, invoked.output

    lib_files, cli_files = _outside_control_plane(lib), _outside_control_plane(cli_target)
    assert lib_files
    assert lib_files == cli_files
    if plugin == "direct_zarr_capable_test_plugin":
        # The plugin discovers the integers 0..199 (a slot window keeps 0..99); item n
        # writes a row of ten values equal to n. Check the payload on each target alone.
        rows = 100 if window else 200
        expected = np.repeat(np.arange(rows, dtype="float32")[:, None], 10, axis=1)
        for store in (lib, cli_target):
            root = zarr.open_group(str(store), mode="r", use_consolidated=False)
            data = np.asarray(cast("Any", root["data/data"])[:])
            assert data.shape == ((1000, 10) if window else (200, 10))
            np.testing.assert_array_equal(data[:rows], expected)
    recorded = {json.loads(f.read_text())["run_id"] for f in lib.glob(".firecube/runs/*/run.json")}
    assert {r for r in recorded if not r.startswith("prealloc")} == {result.run_id}


# The Python surface of `Product.ingest` and `Product.zarr`: what each call refuses and what it leaves.

_DIRECT_PLUGIN = "direct_zarr_capable_test_plugin"
_DIRECT_PRODUCT = "direct_zarr_capable_test_product"
_built: list[object] = []


class _CountingIngestor(_LineParquetIngestor):
    """Records each construction, to show that a refused call builds no plugin."""

    PRODUCT_NAME = name = "counting_parquet"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        _built.append(self)


class _RunOverridingIngestor(_CountingIngestor):
    """A plugin that replaces the engine's ``run``."""

    PRODUCT_NAME = name = "run_overriding_parquet"

    def run(self, ctx: Any) -> Any:
        raise AssertionError("a refused call must not reach run")


@pytest.fixture
def sandbox(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A directory that holds the target and the temporary directory of the process.

    A refusal test compares the whole of it, so a target directory or a workspace that a
    refused call creates, next to the target or in the temporary directory, shows."""
    box = tmp_path / "box"
    (box / "tmp").mkdir(parents=True)
    monkeypatch.setenv("TMPDIR", str(box / "tmp"))
    monkeypatch.setattr(tempfile, "tempdir", str(box / "tmp"))
    return box


def test_product_ingest_without_write_mode_raises_and_writes_nothing(sandbox: Path) -> None:
    with firecube.open_product(
        (sandbox / "s").as_uri(), format="zarr", require_label=False
    ) as product:
        before = _tree(sandbox)
        with pytest.raises(TypeError, match="write_mode"):
            product.ingest(_DIRECT_PLUGIN, sources=())  # pyright: ignore[reportCallIssue]
    assert _tree(sandbox) == before


@pytest.mark.parametrize(
    ("plugin", "absent_source", "kwargs", "error"),
    [
        pytest.param("instance", False, {}, TypeError, id="plugin_instance"),
        pytest.param("class", True, {}, FileNotFoundError, id="missing_local_source"),
        pytest.param("class", False, {"upload_workers": 0}, ValueError, id="zero_upload_workers"),
        pytest.param("overrides_run", False, {"dry_run": True}, ConfigurationError, id="dry_run"),
    ],
)
def test_product_ingest_refuses_before_building_the_plugin_or_writing(
    tmp_path: Path,
    sandbox: Path,
    plugin: str,
    absent_source: bool,
    kwargs: dict[str, Any],
    error: type[Exception],
) -> None:
    target = sandbox / "s"
    sources = ((tmp_path / "absent").as_uri(),) if absent_source else ()
    ref: Any = {
        "instance": lambda: _CountingIngestor(),
        "class": lambda: _CountingIngestor,
        "overrides_run": lambda: _RunOverridingIngestor,
    }[plugin]()
    _built.clear()
    with firecube.open_product(target.as_uri(), format="parquet", require_label=False) as product:
        before = _tree(sandbox)
        built_before = len(_built)
        with pytest.raises(error):
            product.ingest(ref, sources=sources, write_mode="direct", **kwargs)
    assert _tree(sandbox) == before
    assert len(_built) == built_before


def test_product_ingest_refuses_an_unregistered_plugin_name_and_writes_nothing(
    sandbox: Path,
) -> None:
    with firecube.open_product(
        (sandbox / "s").as_uri(), format="zarr", require_label=False
    ) as product:
        before = _tree(sandbox)
        with pytest.raises(ValueError, match="no_such_plugin"):
            product.ingest("no_such_plugin", sources=(), write_mode="direct")
    assert _tree(sandbox) == before


@pytest.mark.parametrize("named_by_uri", [False, True])
def test_product_ingest_labels_a_fresh_store_from_the_plugin_unless_the_handle_was_named(
    tmp_path: Path, named_by_uri: bool
) -> None:
    uri = (tmp_path / "s").as_uri()
    clear_resume_cache()
    with firecube.open_product(
        uri, format="zarr", require_label=False, product_name=uri if named_by_uri else None
    ) as product:
        product.ingest(_DIRECT_PLUGIN, sources=(), write_mode="direct", options=_NO_PROGRESS)
    with firecube.open_product(uri, format="zarr") as reopened:
        assert reopened.label == (uri if named_by_uri else _DIRECT_PRODUCT)


@pytest.fixture
def preallocated(tmp_path: Path) -> Iterator[tuple[Path, firecube.Product]]:
    """A store the direct plugin preallocated, open under its product name."""
    store = tmp_path / "pre.store"
    with firecube.open_product(
        store.as_uri(), format="zarr", require_label=False, product_name=_DIRECT_PRODUCT
    ) as product:
        product.zarr.preallocate(_DIRECT_PLUGIN, write_mode="direct")
        yield store, product


def test_product_zarr_preallocate_requires_write_mode_then_creates_the_arrays(
    sandbox: Path,
) -> None:
    store = sandbox / "s"
    with firecube.open_product(
        store.as_uri(), format="zarr", require_label=False, product_name=_DIRECT_PRODUCT
    ) as product:
        before = _tree(sandbox)
        with pytest.raises(TypeError, match="write_mode"):
            product.zarr.preallocate(_DIRECT_PLUGIN)  # pyright: ignore[reportCallIssue]
        assert _tree(sandbox) == before
        product.zarr.preallocate(_DIRECT_PLUGIN, write_mode="direct")
    root = zarr.open_group(str(store), mode="r", use_consolidated=False)
    assert cast("Any", root["data/data"]).shape == (1000, 10)


def test_product_zarr_slots_plan_feeds_ingest_one_window_and_leaves_the_rest(
    preallocated: tuple[Path, firecube.Product],
) -> None:
    store, product = preallocated
    plans = product.zarr.slots(_DIRECT_PLUGIN, write_mode="direct", slot_size=100)
    assert all(isinstance(p, firecube.GroupSlotPlan) for p in plans)
    plan = plans[0]
    root = zarr.open_group(str(store), mode="r", use_consolidated=False)
    untouched = np.asarray(cast("Any", root["data/data"])[:100])
    start, end = sorted(plan.ranges())[1]
    clear_resume_cache()
    product.ingest(
        _DIRECT_PLUGIN,
        sources=(),
        write_mode="direct",
        options=_NO_PROGRESS,
        slot_window=(start, end),
        slot_group=plan.name,
        slot_size=plan.slot_size,
    )
    data = np.asarray(cast("Any", zarr.open_group(str(store), mode="r")["data/data"])[:])
    expected = np.repeat(np.arange(start, end, dtype="float32")[:, None], 10, axis=1)
    np.testing.assert_array_equal(data[start:end], expected)
    np.testing.assert_array_equal(data[:100], untouched)


def test_product_zarr_index_verify_and_a_consolidation_dry_run_answer_with_typed_results(
    preallocated: tuple[Path, firecube.Product],
) -> None:
    store, product = preallocated
    assert product.zarr.index.verify(_DIRECT_PLUGIN).outcome == "verified"
    before = _tree(store)
    summary = product.zarr.consolidate_time_coord(dry_run=True)
    assert isinstance(summary, firecube.ConsolidationSummary)
    assert summary.scanned >= 1
    assert summary.consolidated_groups == ()
    assert _tree(store) == before


# A closed handle refuses every operation, ingest and adopt included, and leaves the store unchanged.


@pytest.mark.contract
@pytest.mark.parametrize(
    "use",
    [
        lambda p: p.ingest(_DIRECT_PLUGIN, sources=(), write_mode="direct"),
        lambda p: p.adopt(dry_run=True),
    ],
    ids=["ingest", "adopt"],
)
def test_closed_product_refuses_ingest_and_adopt(sandbox: Path, use: Callable[[Any], Any]) -> None:
    target = sandbox / "s"
    with firecube.open_product(
        target.as_uri(), format="zarr", require_label=False, product_name=_DIRECT_PRODUCT
    ) as product:
        pass
    before = _tree(sandbox)
    with pytest.raises(RuntimeError, match="closed"):
        use(product)
    assert _tree(sandbox) == before


@pytest.mark.contract
def test_closed_product_refuses_archive_create(sandbox: Path) -> None:
    uri = _store(sandbox, "closed")
    with firecube.open_product(uri, format="zarr") as product:
        pass
    archive = sandbox / "out.zip"
    before = _tree(sandbox)
    with pytest.raises(RuntimeError, match="closed"):
        product.archive.create(archive.as_uri())
    assert _tree(sandbox) == before
    assert not archive.exists()


@pytest.mark.contract
@pytest.mark.parametrize(
    ("family", "use"),
    [
        ("archive", lambda f: f.create("file:///absent/out.zip")),
        ("release", lambda f: f.verify()),
        ("snapshot", lambda f: f.diff("a", "b")),
        ("zarr", lambda f: f.upgrade(dry_run=True)),
        ("zarr", lambda f: f.metadata),
        ("chunks", lambda f: f.delete_plan()),
        ("advise", lambda f: f.batch_size(group="g")),
        ("catalog", lambda f: f.intake("p", collection_id="c")),
        ("parquet", lambda f: f.validate()),
        ("records", lambda f: f.has_runs()),
    ],
)
def test_closed_product_refuses_retained_family(sandbox: Path, family: str, use: Any) -> None:
    uri = _store(sandbox, "closed")
    with firecube.open_product(uri, format="zarr") as product:
        retained = getattr(product, family)
    before = _tree(sandbox)
    with pytest.raises(RuntimeError, match="closed") as refused:
        use(retained)
    with pytest.raises(RuntimeError, match="closed"):
        getattr(product, family)
    with pytest.raises(RuntimeError, match="closed") as reference:
        _ = product.records
    assert "manager" not in str(refused.value)
    assert str(refused.value) == str(reference.value)
    assert _tree(sandbox) == before


@pytest.mark.contract
def test_public_product_has_no_session_or_manager() -> None:
    assert not {"session", "manager"} & set(dir(Product))


@pytest.mark.contract
def test_closed_product_keeps_identity_and_label(tmp_path: Path) -> None:
    uri = _store(tmp_path, "closed")
    with firecube.open_product(uri, format="zarr") as product:
        inside = (product.label, product.identity.product_uri.to_str(), product.identity.format)
    assert (product.label, product.identity.product_uri.to_str(), product.identity.format) == inside
    assert inside == ("closed", uri, "zarr")


@pytest.mark.contract
def test_ingest_refuses_run_id_in_options(sandbox: Path) -> None:
    target = sandbox / "s"
    with firecube.open_product(
        target.as_uri(), format="zarr", require_label=False, product_name=_DIRECT_PRODUCT
    ) as product:
        before = _tree(sandbox)
        with pytest.raises(ValueError, match="run_id"):
            product.ingest(
                _DIRECT_PLUGIN,
                sources=(),
                write_mode="direct",
                options={**_NO_PROGRESS, "run_id": "chosen-by-caller"},
            )
    assert _tree(sandbox) == before
    assert not list(target.glob(".firecube/runs/*/run.json"))


# What `firecube ingest` printed at c12827b6 for each rule now in `Product.ingest` (guard
# baseline.json). The key list is the exact baseline text: a new `precip_daily` option changes it.
_USAGE = "Usage: cli ingest [OPTIONS] PLUGIN\nTry 'cli ingest --help' for help.\n\nError: "
_KEYS = (
    "Valid keys (34): allow_empty_source, cleanup_workspace, dask_scheduler, dask_write_threads, "
    "duckdb_persist_batches, extract_workers, force_reingest, incremental, input_filters, layout, "
    "no_progress, pipeline_batch_size, pipeline_workers, resume_existing, skip_preflight, "
    "stac_search, upload_workers, validate_zarr, validate_zarr_group, validate_zarr_max_chunks, "
    "validate_zarr_on_timeout, validate_zarr_timeout_s, workspace, zarr_async_concurrency, "
    "zarr_chunk_shape, zarr_codecs, zarr_compression, zarr_consolidate, "
    "zarr_region_write_concurrency, zarr_shard_shape, zarr_sharding, zarr_time_encoding, "
    "zarr_unit_write_buffer, zarr_write_empty_chunks\n"
    "Hint: run `firecube ingest precip_daily --show-options` to inspect. "
    "Experimental options must use the x_ prefix (e.g. --option x_foo=...).\n"
)
_EXEC = "'write_mode' is an execution parameter, not an option or a plugin configuration key. "
# (CLI arguments, config-file line, exit code, stderr, "error class:ingest_rule")
# fmt: off
_ROWS = [
    ("run_override_probe --dry-run", "", 2, _USAGE + "--dry-run needs a BaseIngestor plugin that keeps run(): run_override_probe\n", "DryRunPluginError:dry_run"),
    ("precip_daily --input-data {work}/no_dir", "", 1, "Error: Input data not found: file://<WORK>/no_dir\n", "SourceNotFoundError:source"),
    ("precip_daily --option upload_workers=0", "", 2, _USAGE + "Invalid value: upload_workers must be at least 1.\n", "UploadWorkersError:upload_workers"),
    ("precip_daily", 'write_mode = "staged"', 2, "Error: " + _EXEC + "Pass --write-mode instead; an SDK caller sets IngestContext.execution.\n", "ReservedOptionError:reserved_options"),
]
# fmt: on


@pytest.mark.contract
@pytest.mark.parametrize(
    "row", _ROWS, ids=["dry_run", "local_source", "upload_workers", "reserved_key_in_config_file"]
)
def test_cli_prints_the_baseline_text_for_the_error_product_ingest_raised(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, row: tuple[Any, ...]
) -> None:
    from firecube._api import product as product_module
    from firecube.cli.main import cli

    argv, config, code, stderr, rule = row
    raised: list[Exception] = []
    real = product_module.run_ingest

    def spy(*args: Any, **kwargs: Any) -> Any:
        try:
            return real(*args, **kwargs)
        except Exception as exc:
            raised.append(exc)
            raise

    monkeypatch.setattr(product_module, "run_ingest", spy)
    monkeypatch.setitem(loader.AVAILABLE_INGESTORS, "run_override_probe", _RunOverridingIngestor)
    (tmp_path / "c.toml").write_text(f"[plugins.precip_daily]\n{config}\n")
    args = [
        "--config-file",
        str(tmp_path / "c.toml"),
        "ingest",
        *argv.format(work=tmp_path.as_uri()).split(),
    ]
    done = CliRunner().invoke(
        cli, [*args, "-t", (tmp_path / "s").as_uri(), "--write-mode", "direct"]
    )
    seen = (done.exit_code, done.stdout, done.stderr.replace(str(tmp_path), "<WORK>"))
    assert seen == (code, "", stderr)
    assert [f"{type(e).__name__}:{getattr(e, 'ingest_rule', None)}" for e in raised] == [rule]


@pytest.mark.contract
def test_cli_option_run_id_is_refused_by_the_parser_before_the_library_with_the_baseline_text(
    tmp_path: Path,
) -> None:
    from firecube.cli.main import cli

    args = ["ingest", "precip_daily", "-t", (tmp_path / "s").as_uri(), "--write-mode", "direct"]
    done = CliRunner().invoke(cli, [*args, "--option", "run_id=r1"])
    text = _USAGE + "Invalid value: Unknown option 'run_id' for plugin 'precip_daily'.\n" + _KEYS
    assert (done.exit_code, done.stdout, done.stderr) == (2, "", text)


@pytest.mark.contract
def test_missing_write_mode_error_names_product_ingest(sandbox: Path) -> None:
    with (
        firecube.open_product(
            (sandbox / "s").as_uri(), format="zarr", require_label=False
        ) as product,
        pytest.raises(TypeError, match=r"\bProduct\.ingest\(\)") as raised,
    ):
        product.ingest(_DIRECT_PLUGIN, sources=())  # pyright: ignore[reportCallIssue]
    assert "_IngestMethod" not in str(raised.value)


@pytest.fixture
def archivable(tmp_path: Path) -> Iterator[Any]:
    zarr.open_group(str(tmp_path / "s"), mode="w", zarr_format=3).create_array(
        "t", data=np.ones((4, 3)), chunks=(1, 3)
    )
    uri = (tmp_path / "s").as_uri()
    with firecube.open_product(uri, format="zarr", product_name="s", require_label=False) as p:
        p.adopt()
        yield p


@pytest.mark.contract
@pytest.mark.parametrize(
    ("name", "fmt", "expected"),
    [("a.zip", None, "zip"), ("a.tgm", None, "tensogram"), ("a.dat", "zip", "zip"),
     ("b", "zip", "zip"), ("c", "tensogram", "tensogram")],
)  # fmt: skip
def test_archive_format_follows_the_suffix_unless_format_overrides_it(
    tmp_path: Path, archivable: Any, name: str, fmt: str | None, expected: str
) -> None:
    uri = (tmp_path / name).as_uri()
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        if expected == "tensogram":
            with pytest.warns(DeprecationWarning, match="tensogram is deprecated"):
                created = archivable.archive.create(uri, format=fmt)
        else:
            created = archivable.archive.create(uri, format=fmt)
    assert created.archive_format == expected
    firecube.restore_archive(uri, (tmp_path / "r").as_uri(), format=fmt)
    assert np.asarray(zarr.open_group(str(tmp_path / "r"), mode="r")["t"][:]).sum() == 12  # pyright: ignore[reportArgumentType]


@pytest.mark.contract
@pytest.mark.parametrize("template", ["file://{}/a.dat", "{}/a.zip"], ids=["suffix", "plain_path"])
def test_archive_refuses_an_unknown_suffix_and_a_plain_path(
    tmp_path: Path, archivable: Any, template: str
) -> None:
    with pytest.raises(ValueError, match=r"format|file://"):
        archivable.archive.create(template.format(tmp_path))
    with pytest.raises(ValueError, match=r"format|file://"):
        firecube.restore_archive(template.format(tmp_path), (tmp_path / "r").as_uri())


@pytest.mark.contract
def test_archive_uri_is_recorded_as_given_in_events_journal_and_predecessor(
    tmp_path: Path, archivable: Any
) -> None:
    full, inc = f"file://{tmp_path}//full.zip", f"file://{tmp_path}//inc.zip"
    first = archivable.archive.create(full)
    (tmp_path / "s/t/c/0/0").write_bytes(b"re-ingested")
    archivable.archive.create(inc, since=first.snapshot)
    firecube.restore_archive(full, (tmp_path / "r").as_uri())
    logs = tmp_path.glob("*/.firecube/runs/archive-*/[ep]*")  # events and the create journal
    docs = [json.loads(ln) for f in logs for ln in f.read_text().splitlines()]
    metas = [d["record"]["meta"] for d in docs if "record" in d]
    assert {m["target_archive"] for m in metas if "target_archive" in m} == {full, inc}
    assert {m["source_archive"] for m in metas if "source_archive" in m} == {full}
    with zipfile.ZipFile(tmp_path / "inc.zip") as z:
        assert json.loads(z.read("firecube-archive.json"))["previous_backup_uri"] == full
    assert {(d["archive"], d["predecessor"]) for d in docs if "archive" in d} == {
        (full, None),
        (inc, full),
    }


@pytest.mark.contract
@pytest.mark.parametrize("door", ["create", "restore"])
def test_archive_refuses_a_host_in_the_file_uri_as_the_cli_does(
    tmp_path: Path, archivable: Any, door: str
) -> None:
    hosted = f"file://localhost{tmp_path}/a.zip"
    if door == "restore":
        archivable.archive.create((tmp_path / "a.zip").as_uri())
    before = _tree(tmp_path)
    with pytest.raises(ValueError, match="must not name a host"):
        if door == "create":
            archivable.archive.create(hosted)
        else:
            firecube.restore_archive(hosted, (tmp_path / "r").as_uri())
    assert _tree(tmp_path) == before


@pytest.mark.contract
@pytest.mark.parametrize(("name", "fmt"), [("b.tgm", "zip"), ("b.zip", "tensogram")])
def test_archive_create_refuses_a_format_that_contradicts_the_suffix_and_writes_nothing(
    tmp_path: Path, archivable: Any, name: str, fmt: str
) -> None:
    before = _tree(tmp_path)
    with pytest.raises(ValueError, match="format"):
        archivable.archive.create((tmp_path / name).as_uri(), format=fmt)
    assert _tree(tmp_path) == before


@pytest.mark.contract
def test_archive_create_by_tgm_suffix_warns_with_the_notice_the_cli_prints(
    tmp_path: Path, archivable: Any
) -> None:
    notice = (
        "--archive-format tensogram is deprecated. v0.2.0 removes creation "
        "of .tgm archives; restore of existing .tgm files stays. Use zip."
    )
    with pytest.warns(DeprecationWarning) as seen:
        archivable.archive.create((tmp_path / "a.tgm").as_uri())
    assert [str(w.message) for w in seen if w.category is DeprecationWarning] == [notice]


@pytest.mark.contract
@pytest.mark.parametrize("door", ["create", "restore"])
def test_archive_unknown_format_error_names_format_not_archive_format(
    tmp_path: Path, archivable: Any, door: str
) -> None:
    uri = (tmp_path / "a.dat").as_uri()
    with pytest.raises(ValueError, match="format") as raised:
        if door == "create":
            archivable.archive.create(uri, format="rar")
        else:
            firecube.restore_archive(uri, (tmp_path / "r").as_uri(), format="rar")
    assert "archive_format" not in str(raised.value)


# S3 settings only in `driver=`. Moto servers of one process share bucket state: read each log.
_AWS_ENV = (
    *("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION"),
    *("AWS_ENDPOINT_URL", "AWS_S3_ADDRESSING_STYLE"),
)


def _s3_client(server: CountingMotoServer) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=server.endpoint,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )


@pytest.fixture
def s3_servers() -> Iterator[Callable[[], tuple[CountingMotoServer, str]]]:
    """Start a moto server with one bucket and an empty request log, for each call."""
    with ExitStack() as stack:

        def start() -> tuple[CountingMotoServer, str]:
            server = stack.enter_context(CountingMotoServer())
            bucket = f"b{uuid.uuid4().hex[:12]}"
            _s3_client(server).create_bucket(Bucket=bucket)
            server.clear()
            return server, bucket

        yield start


def _ambient_aws(monkeypatch: pytest.MonkeyPatch, endpoint: str | None = None) -> None:
    """No AWS_* variable and no cached s3fs client; with ``endpoint``, keys and that endpoint."""
    for name in _AWS_ENV:
        monkeypatch.delenv(name, raising=False)
    if endpoint is not None:
        monkeypatch.setenv("AWS_ENDPOINT_URL", endpoint)
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    s3fs.S3FileSystem.clear_instance_cache()


def _s3_door_call(op: str, server: CountingMotoServer, bucket: str) -> None:
    """Run ``preallocate`` or a direct ``ingest`` of the fixture plugin on a fresh S3 product."""
    clear_resume_cache()
    with firecube.open_product(
        f"s3://{bucket}/p.zarr",
        format="zarr",
        driver=server.binding(bucket, "p.zarr").driver,
        require_label=False,
        product_name=_DIRECT_PRODUCT,
    ) as product:
        if op == "preallocate":
            product.zarr.preallocate(_DIRECT_PLUGIN, write_mode="direct")
        else:
            product.ingest(_DIRECT_PLUGIN, sources=(), write_mode="direct", options=_NO_PROGRESS)


@pytest.mark.s3
@pytest.mark.parametrize("op", ["preallocate", "ingest"])
@pytest.mark.parametrize("ambient", ["no_aws_variable", "endpoint_names_another_server"])
def test_driver_settings_alone_send_the_array_writes_to_the_product_server(
    s3_servers: Callable[[], tuple[CountingMotoServer, str]],
    monkeypatch: pytest.MonkeyPatch,
    op: str,
    ambient: str,
) -> None:
    server, bucket = s3_servers()
    other, _ = s3_servers()
    _ambient_aws(
        monkeypatch, other.endpoint if ambient == "endpoint_names_another_server" else None
    )
    _s3_door_call(op, server, bucket)
    assert other.requests == []
    assert server.count("data/data/", "PutObject") > 0


@pytest.mark.s3
def test_driver_settings_of_a_second_product_never_reach_the_first_product_server(
    s3_servers: Callable[[], tuple[CountingMotoServer, str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    (a, bucket_a), (b, bucket_b) = s3_servers(), s3_servers()
    _ambient_aws(monkeypatch, a.endpoint)
    _s3_door_call("ingest", a, bucket_a)
    requests_of_a = list(a.requests)
    _s3_door_call("ingest", b, bucket_b)
    assert a.requests == requests_of_a
    assert b.count("data/data/", "PutObject") > 0


@pytest.mark.s3
@pytest.mark.parametrize("read", ["multires_dry_run", "advise_compliance"])
def test_driver_settings_obstore_allow_http_endpoint_reads_a_dataset_without_a_panic(
    s3_servers: Callable[[], tuple[CountingMotoServer, str]],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    read: str,
) -> None:
    server, bucket = s3_servers()
    _ambient_aws(monkeypatch)
    local = tmp_path / "p.zarr"
    xr.Dataset(
        {"FWI": (["lat", "lon"], np.ones((2, 2), dtype="f4"))},
        coords={"lat": [0.0, 1.0], "lon": [0.0, 1.0]},
    ).to_zarr(local, zarr_format=3, consolidated=False)
    stamp_test_label(local, "p")
    for path in (p for p in local.rglob("*") if p.is_file()):
        key = f"p.zarr/{path.relative_to(local).as_posix()}"
        _s3_client(server).put_object(Bucket=bucket, Key=key, Body=path.read_bytes())
    driver = server.binding(bucket, "p.zarr", driver="obstore").driver
    with firecube.open_product(f"s3://{bucket}/p.zarr", format="zarr", driver=driver) as product:
        if read == "multires_dry_run":
            product.zarr.multires(dry_run=True)
        else:
            product.advise.compliance(profile="cf-18", group="/")
    assert server.count(r"zarr\.json$", "GetObject") > 0


@pytest.mark.s3
@pytest.mark.parametrize("opener", ["writer_given_a_string_store", "root_read_without_a_store"])
def test_driver_settings_refuse_a_remote_string_store_and_send_no_request(
    s3_servers: Callable[[], tuple[CountingMotoServer, str]],
    monkeypatch: pytest.MonkeyPatch,
    opener: str,
) -> None:
    server, bucket = s3_servers()
    other, _ = s3_servers()
    _ambient_aws(monkeypatch, other.endpoint)
    uri = f"s3://{bucket}/p.zarr"
    with pytest.raises(TypeError):
        if opener == "writer_given_a_string_store":
            RegionZarrWriter(uri, store=uri).describe_array("g", "a")
        else:
            open_root_read_only(uri)
    assert (server.requests, other.requests) == ([], [])

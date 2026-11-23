"""Open-product handle; a new module because no test covers ``core/product/open.py``."""

from __future__ import annotations

import os
import shutil
from collections.abc import Callable, Iterator
from contextlib import suppress
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import firecube.operations as operations
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.releases import CURRENT_REF_KEY
from firecube.core.errors import ProductLabelMismatchError, ProductLabelMissingError
from firecube.core.product.open import Product, open_product
from firecube.core.product.records import RevisionReaderNotBoundError
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.migration import ReleaseRecord
from tests.helpers.storage import stamp_test_label
from tests.unit.test_chunk_manager import (  # noqa: F401
    HISTORY_PRODUCT,
    question_history,
)

pytestmark = pytest.mark.unit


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
    with operations.open_product(uri, format="zarr") as product:
        snapshot_id = product.manager.list_snapshots(quiet_history.product)[0].snapshot_id
        yield SimpleNamespace(**vars(quiet_history), snapshot_id=snapshot_id), product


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
def test_product_records_answers_as_the_manager_method_it_delegates_to_p23fix_d1(
    history: tuple[SimpleNamespace, Product], name: str
) -> None:
    h, product = history
    view, manager, may_be_empty = _ASKS[name]
    answer, expected = view(product.records, h), manager(product.manager, h)
    assert may_be_empty or expected not in (None, (), [], {}, False)
    _check(name, answer, expected)


def test_symptom_p23_records_readonly_every_method_leaves_the_control_plane_unchanged_p23fix_d1(
    history: tuple[SimpleNamespace, Product],
) -> None:
    h, product = history
    control = h.root / HISTORY_PRODUCT / ".firecube"
    before = _tree(control)
    for view, _manager, _may_be_empty in _ASKS.values():
        view(product.records, h)
    product.records.list_applied_metadata_revisions()
    assert _tree(control) == before


def test_product_records_read_release_requires_a_version_p23fix_d1(
    history: tuple[SimpleNamespace, Product],
) -> None:
    with pytest.raises(TypeError):
        history[1].records.read_release()  # pyright: ignore[reportCallIssue]


def test_product_records_current_release_follows_the_current_ref_p23fix_d1(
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


def test_core_open_product_refuses_the_revision_list_and_names_the_public_door_p23fix_d1(
    quiet_history: SimpleNamespace,
) -> None:
    uri = StorageUri.from_local_path(quiet_history.root / HISTORY_PRODUCT).to_str()
    with (
        open_product(uri, format="zarr") as product,
        pytest.raises(RevisionReaderNotBoundError, match=r"firecube\.operations\.open_product"),
    ):
        product.records.list_applied_metadata_revisions()


def test_public_open_product_lists_the_revisions_as_an_empty_tuple_p23fix_d1(
    history: tuple[SimpleNamespace, Product],
) -> None:
    assert history[1].records.list_applied_metadata_revisions() == ()


def test_operations_exports_the_read_view_and_drops_the_release_readers_p23fix_d1() -> None:
    exported = set(operations.__all__)
    gone = {
        "list_releases_for_product",
        "read_release_for_product",
        "list_applied_zarr_metadata_revisions",
        "ReleaseListing",
    }
    added = {
        "ProductRecords",
        "RunInfo",
        "SpanInfo",
        "ClaimInfo",
        "RunProducer",
        "UnfinishedRuns",
        "ReleaseRecord",
        "Snapshot",
    }
    assert (exported & gone, added - exported) == (set(), set())

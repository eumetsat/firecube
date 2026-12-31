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

"""Metadata snapshots under .firecube/metadata/ (new concern: no other test module covers them)."""

import hashlib
import json
import shutil
from contextlib import closing
from typing import Any

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner

from firecube import open_product
from firecube.cli.main import cli
from firecube.cli.snapshot._render import echo_json, echo_snapshot, snapshot_payload
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane import metadata_snapshots as snapshots
from firecube.core.controlplane.metadata_snapshots import (
    SnapshotPreview,
    SnapshotRecord,
    take_snapshot_for_product,
)
from firecube.core.controlplane.snapshot_diff import NodeDiff, SnapshotDiff
from firecube.core.errors import (
    ControlPlaneCorruptionError,
    ExclusiveMaintenanceRefusedError,
    ManifestError,
    ProductLabelMismatchError,
)
from firecube.core.filesystem.conditional import GUARD_FILE_NAME
from firecube.core.product.open import open_product as open_core
from firecube.core.zarr.guard import metadata_authority
from firecube.core.zarr.metadata_documents import ABSENT, MetadataDocumentKind
from firecube.maintenance.zarr.metadata.adopt import adopt_product
from firecube.maintenance.zarr.metadata.errors import (
    MetadataStateError,
    SnapshotRestoreRefusedError,
)
from tests.helpers.maintenance import hold_exclusive_maintenance
from tests.helpers.storage import make_test_binding

pytestmark = pytest.mark.contract
PRODUCT, MAINT = "cube.zarr", "maintenance-run"
NODE_DOCS = {"zarr.json", ".zarray", ".zattrs", ".zgroup", ".zmetadata"}


@pytest.fixture(params=[2, 3], ids=["v2", "v3"])
def store(request, tmp_path):
    ds = xr.Dataset({"v": (("x",), np.arange(4.0))}, coords={"x": np.arange(4)})
    ds.v.attrs["note"] = "before"
    ds.to_zarr(tmp_path / PRODUCT, zarr_format=request.param, consolidated=request.param == 2)
    binding = make_test_binding(tmp_path, product=PRODUCT)
    manager = ChunkManager(binding=binding, workspace=tmp_path)
    yield request.param, tmp_path / PRODUCT, manager
    manager.close()


def _edit(root, rel, mutate):
    doc = json.loads((root / rel).read_text())
    mutate(doc)
    (root / rel).write_text(json.dumps(doc))


def _snap(manager, run_id=None):
    consistency = "observation" if run_id is None else "coherent"
    return manager.take_snapshot(PRODUCT, run_id=run_id, trigger="t", consistency=consistency)


def test_unchanged_store_gives_one_manifest_and_two_records(store):
    _, _, manager = store
    first, second = _snap(manager), _snap(manager)
    assert (first.manifest, first.run_id) == (second.manifest, None)
    assert second.parent == first.snapshot_id != second.snapshot_id
    assert manager.list_snapshots(PRODUCT) == [first, second]


def test_one_attribute_change_diffs_to_that_attribute_on_that_node(store):
    fmt, root, manager = store
    before = _snap(manager)
    rel = "v/.zattrs" if fmt == 2 else "v/zarr.json"
    _edit(root, rel, lambda d: (d if fmt == 2 else d["attributes"]).update(note="after"))
    diff = manager.diff_snapshots(PRODUCT, before.snapshot_id, _snap(manager).snapshot_id)
    assert [n.path for n in diff.nodes] == ["v"]
    node = diff.nodes[0]
    assert dict(node.attributes_changed) == {"note": ("before", "after")}
    assert not (node.attributes_added or node.attributes_removed or node.physical or node.extensions)  # fmt: skip
    assert (node.dimension_names, node.fill_value) == (None, None)
    assert (diff.added, diff.removed, diff.unparsed, diff.changed) == ((), (), (), (rel,))


FACETS = [
    (3, "v/zarr.json", lambda d: d.update(dimension_names=["y"]), "dimension_names", (["x"], ["y"])),
    (3, "v/zarr.json", lambda d: d.update(fill_value=7.0), "fill_value", ("NaN", 7.0)),
    (3, "v/zarr.json", lambda d: d.update(shape=[9]), "physical", {"shape": ([4], [9])}),
    (3, "v/zarr.json", lambda d: d.update(ext={"must_understand": False}), "extensions",
     {"ext": (ABSENT, {"must_understand": False})}),
    (2, "v/.zattrs", lambda d: d.update(_ARRAY_DIMENSIONS=["y"]), "dimension_names", (["x"], ["y"])),
    (2, "v/.zarray", lambda d: d.update(fill_value=7.0), "fill_value", ("NaN", 7.0)),
]  # fmt: skip


@pytest.mark.parametrize(
    ("store", "rel", "mutate", "facet", "expected"),
    [pytest.param(*c, id=f"v{c[0]}-{c[3]}") for c in FACETS],
    indirect=["store"],
)
def test_semantic_facet_change_is_reported_under_its_own_facet(store, rel, mutate, facet, expected):
    _, root, manager = store
    before = _snap(manager)
    _edit(root, rel, mutate)
    diff = manager.diff_snapshots(PRODUCT, before.snapshot_id, _snap(manager).snapshot_id)
    assert [n.path for n in diff.nodes] == ["v"]
    value = getattr(diff.nodes[0], facet)
    assert (dict(value) if isinstance(expected, dict) else value) == expected


def test_unparseable_document_keeps_its_path_level_diff(store):
    fmt, root, manager = store
    rel = "v/.zattrs" if fmt == 2 else "v/zarr.json"
    before = _snap(manager)
    (root / rel).write_text("{not json")
    diff = manager.diff_snapshots(PRODUCT, before.snapshot_id, _snap(manager).snapshot_id)
    assert (diff.changed, diff.unparsed, diff.nodes) == ((rel,), (rel,), ())


def test_coherent_snapshot_needs_the_claim_and_its_holder(store):
    _, root, manager = store
    with pytest.raises(ManifestError):
        _snap(manager, MAINT)
    assert not (root / ".firecube/metadata").exists()
    with hold_exclusive_maintenance(manager, PRODUCT, MAINT):
        with pytest.raises(ManifestError):
            _snap(manager, "someone-else")
        assert manager.list_snapshots(PRODUCT) == []
        assert not (root / ".firecube/metadata").exists()
        record = _snap(manager, MAINT)
    assert (record.consistency, record.run_id) == ("coherent", MAINT)


EXPECTED_PATHS = {
    2: {".zattrs", ".zgroup", ".zmetadata", "v/.zarray", "v/.zattrs", "x/.zarray", "x/.zattrs"},
    3: {"zarr.json", "v/zarr.json", "x/zarr.json"},
}
CONTROL = {".firecube/schema.json", ".firecube/index/current.json", ".firecube/slot_index/current.json"}  # fmt: skip


def test_snapshot_holds_exactly_the_node_documents_and_blobs_equal_disk_bytes(
    store, subtests, monkeypatch
):
    fmt, root, manager = store
    without = _snap(manager).manifest
    monkeypatch.setattr(
        snapshots,
        "_CONTROL_KINDS",
        snapshots._CONTROL_KINDS - {MetadataDocumentKind.FIRECUBE_SCHEMA},
    )
    assert _snap(manager).manifest == without  # an absent control kind adds nothing
    monkeypatch.undo()
    with hold_exclusive_maintenance(manager, PRODUCT, MAINT):
        # Filler beside the node documents. A snapshot is a writing entry point: it reads the
        # layout, so schema.json names the ledger layout and no filler is a damaged ledger entry.
        for rel in (*CONTROL, ".firecube/runs/r1/events.jsonl", ".firecube/wal/0.jsonl", ".firecube/checkpoint/_hint.json"):  # fmt: skip
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text("{}")
        layout = {"schema_version": "v3", "layout": "ledger-v1", "created_at": 0}
        (root / ".firecube/schema.json").write_text(json.dumps(layout))
        documents = manager.read_snapshot(PRODUCT, _snap(manager, MAINT).snapshot_id).documents
    # schema.json is on disk (written above) and the snapshot does not hold it.
    assert {e.path for e in documents} == EXPECTED_PATHS[fmt] | (
        CONTROL - {".firecube/schema.json"}
    )
    for entry in documents:
        with subtests.test(msg=entry.path):
            assert entry.path.rsplit("/", 1)[-1] in NODE_DOCS | {"current.json"}
            blob = manager.read_metadata_blob(PRODUCT, entry.digest.removeprefix("sha256:"))
            assert blob == (root / entry.path).read_bytes()


def test_blob_write_is_create_if_absent_and_a_tampered_blob_is_detected(store):
    _, root, manager = store
    blob_id = manager.write_metadata_blob(PRODUCT, b"payload")
    assert blob_id == hashlib.sha256(b"payload").hexdigest()
    path = root / ".firecube/metadata/blobs/sha256" / blob_id[:2] / blob_id
    before = path.stat()
    assert manager.write_metadata_blob(PRODUCT, b"payload") == blob_id
    after = path.stat()
    assert (after.st_ino, after.st_mtime_ns) == (before.st_ino, before.st_mtime_ns)
    path.write_bytes(b"tampered")
    with pytest.raises(ControlPlaneCorruptionError):
        manager.read_metadata_blob(PRODUCT, blob_id)


def _product_store(tmp_path, *, stamped):
    root = tmp_path / PRODUCT
    xr.Dataset({"v": (("x",), np.arange(4.0))}).to_zarr(root, zarr_format=3)
    if stamped:
        (root / ".firecube").mkdir()
        (root / ".firecube" / "product.json").write_text(json.dumps({"product": "p.zarr"}))
    return root


def _tree(root):
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def _open(root):
    return open_core(root.as_uri(), format="zarr", product_name="p.zarr", require_label=False)


@pytest.mark.parametrize("stamped", [False, True], ids=["unstamped", "stamped"])
def test_snapshot_dry_run_previews_and_writes_nothing(tmp_path, stamped):
    root = _product_store(tmp_path, stamped=stamped)
    with _open(root) as product:
        before = (_tree(root), product.manager.list_snapshots("p.zarr"))
        preview = take_snapshot_for_product(
            product, dry_run=True, trigger="t", consistency="observation"
        )
        after = (_tree(root), product.manager.list_snapshots("p.zarr"))
    assert isinstance(preview, SnapshotPreview)
    assert preview.label_recorded is stamped
    assert after == before


def test_snapshot_take_records_a_listed_snapshot(tmp_path):
    root = _product_store(tmp_path, stamped=True)
    with _open(root) as product:
        record = take_snapshot_for_product(product, trigger="t", consistency="observation")
        assert isinstance(record, SnapshotRecord)
        assert product.manager.list_snapshots("p.zarr") == [record]
    assert (root / ".firecube" / "metadata" / "refs" / "latest.json").is_file()


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry-run", "take"])
def test_snapshot_refuses_a_store_that_records_another_label_and_writes_nothing(tmp_path, dry_run):
    root = _product_store(tmp_path, stamped=True)
    with _open(root) as product:
        stamp = root / ".firecube" / "product.json"
        stamp.write_text(json.dumps({"product": "other"}))
        before = _tree(root)
        with pytest.raises(ProductLabelMismatchError):
            take_snapshot_for_product(
                product, dry_run=dry_run, trigger="t", consistency="observation"
            )
    assert _tree(root) == before


def _sha(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _hand_record(root, snapshot_id, mutate):
    """Write the record `snapshot_id` again, mutated and content-addressed like a real one."""
    records = root / ".firecube/metadata/records"
    payload = json.loads((records / f"{snapshot_id}.json").read_bytes())
    mutate(payload)
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    new_id = hashlib.sha256(raw).hexdigest()
    (records / f"{new_id}.json").write_bytes(raw)
    return new_id


def test_snapshot_inventory_lists_exactly_the_objects_of_the_product(store):
    _, root, manager = store
    record = manager.take_snapshot(PRODUCT, run_id=None, trigger="t", consistency="observation", inventory=True)  # fmt: skip
    assert record.inventory
    inventory = manager.read_inventory(PRODUCT, record.inventory)
    written = (".firecube/metadata/", ".firecube/releases/inventories/")  # what the take adds
    product = {k: _sha(raw) for k, raw in _tree(root).items() if not k.startswith(written)}
    assert {o.key: o.digest for o in inventory.objects} == product
    assert manager.read_snapshot(PRODUCT, record.snapshot_id).record.inventory == record.inventory


def test_snapshot_without_the_flag_writes_no_inventory_file(store):
    _, root, manager = store
    record = _snap(manager)
    assert record.inventory is None
    assert "inventory" not in json.loads((root / f".firecube/metadata/records/{record.snapshot_id}.json").read_bytes())  # fmt: skip
    assert not (root / ".firecube/releases/inventories").exists()


def test_record_without_the_inventory_key_reads_as_no_inventory(store):
    _, root, manager = store
    taken = manager.take_snapshot(PRODUCT, run_id=None, trigger="t", consistency="observation", inventory=True)  # fmt: skip
    old = _hand_record(root, taken.snapshot_id, lambda payload: payload.pop("inventory"))
    assert manager.read_snapshot(PRODUCT, old).record.inventory is None


@pytest.mark.parametrize("value", [None, "", "not-an-id"], ids=["null", "empty", "not-hex"])
def test_record_with_a_present_but_invalid_inventory_is_corrupt(store, value):
    _, root, manager = store
    bad = _hand_record(root, _snap(manager).snapshot_id, lambda payload: payload.update(inventory=value))  # fmt: skip
    with pytest.raises(ControlPlaneCorruptionError):
        manager.read_snapshot(PRODUCT, bad)


@pytest.mark.parametrize("only", ["take_inventory", "write_inventory"])
def test_snapshot_takes_both_inventory_callables_or_neither(tmp_path, only):
    root = _product_store(tmp_path, stamped=True)
    before = _tree(root)
    one: dict[str, Any] = {only: lambda *_: None}
    with _open(root) as product, pytest.raises(ValueError, match="together"):
        snapshots.take_snapshot(
            product.session.fs(),  # pyright: ignore[reportArgumentType]
            product.identity.product_uri, run_id=None, trigger="t",
            consistency="observation", verify_holder=lambda: None, **one,
        )  # fmt: skip
    assert _tree(root) == before


def _take_nested_in_the_inventory_of_a_take(monkeypatch, manager, *, after=lambda record: None):
    """Make the next take with an inventory run a second, later take before it publishes.

    The second take starts after the first and finishes before it, so the first publishes last.
    Returns the list that receives the second take's record.
    """
    original, nested = ChunkManager.take_digest_inventory, []

    def injected(self, *args, **kwargs):
        monkeypatch.setattr(ChunkManager, "take_digest_inventory", original)
        nested.append(_snap(manager))
        after(nested[0])
        return original(self, *args, **kwargs)

    monkeypatch.setattr(ChunkManager, "take_digest_inventory", injected)
    return nested


def _latest_ref(root):
    return json.loads((root / ".firecube/metadata/refs/latest.json").read_bytes())["snapshot"]


def test_latest_ref_names_the_last_snapshot_of_two_concurrent_takes(store, monkeypatch):
    _, root, manager = store
    nested = _take_nested_in_the_inventory_of_a_take(monkeypatch, manager)
    manager.take_snapshot(PRODUCT, run_id=None, trigger="t", consistency="observation", inventory=True)  # fmt: skip

    last = manager.list_snapshots(PRODUCT)[-1]
    assert last.snapshot_id == nested[0].snapshot_id  # the later start sorts last
    assert _latest_ref(root) == last.snapshot_id
    assert manager.read_snapshot(PRODUCT, "latest").record == last


def test_a_take_replaces_a_ref_whose_record_is_missing(store):
    _, root, manager = store
    stale = _snap(manager)
    (root / f".firecube/metadata/records/{stale.snapshot_id}.json").unlink()

    taken = _snap(manager)

    assert _latest_ref(root) == taken.snapshot_id
    assert manager.read_snapshot(PRODUCT, "latest").record == taken


def test_a_take_keeps_a_newer_ref_whose_record_cannot_be_read(store, monkeypatch):
    _, root, manager = store
    records = root / ".firecube/metadata/records"

    def make_unreadable(newer):
        (records / f"{newer.snapshot_id}.json").unlink()
        (records / f"{newer.snapshot_id}.json").mkdir()  # reading it raises IsADirectoryError

    nested = _take_nested_in_the_inventory_of_a_take(monkeypatch, manager, after=make_unreadable)
    with pytest.raises(OSError):
        manager.take_snapshot(PRODUCT, run_id=None, trigger="t", consistency="observation", inventory=True)  # fmt: skip

    assert _latest_ref(root) == nested[0].snapshot_id
    assert len([p for p in records.iterdir() if p.is_file()]) == 1  # the older take wrote its record  # fmt: skip


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry-run", "take"])
def test_metadata_created_and_removed_around_hashing_is_refused_and_writes_nothing(
    tmp_path, monkeypatch, dry_run
):
    root = _product_store(tmp_path, stamped=True)
    original = ChunkManager.take_digest_inventory

    def injected(self, *args, **kwargs):
        (root / "transient").mkdir()
        (root / "transient/zarr.json").write_text('{"zarr_format":3,"node_type":"group"}')
        try:
            return original(self, *args, **kwargs)
        finally:
            shutil.rmtree(root / "transient")

    monkeypatch.setattr(ChunkManager, "take_digest_inventory", injected)
    with _open(root) as product:
        before = _tree(root)
        with pytest.raises(ManifestError):
            take_snapshot_for_product(
                product, dry_run=dry_run, trigger="t", consistency="observation", inventory=True
            )
        assert product.manager.list_snapshots("p.zarr") == []
    assert _tree(root) == before


def test_dry_run_with_inventory_counts_the_objects_and_writes_nothing(tmp_path):
    root = _product_store(tmp_path, stamped=True)
    with _open(root) as product:
        before = _tree(root)
        preview = take_snapshot_for_product(
            product, dry_run=True, trigger="t", consistency="observation", inventory=True
        )
    assert isinstance(preview, SnapshotPreview)
    assert preview.plan.inventory_objects == len(before)
    assert _tree(root) == before


@pytest.mark.parametrize("fmt", [2, 3])
def test_inventory_snapshot_of_a_nested_store_is_not_refused(tmp_path, fmt):
    root = tmp_path / PRODUCT
    group = zarr.open_group(root, mode="w", zarr_format=fmt)
    group.create_group("a").create_group("b").create_array("v", shape=(4,), dtype="f8", chunks=(2,))
    if fmt == 2:
        zarr.consolidate_metadata(root)
    with closing(ChunkManager(binding=make_test_binding(tmp_path, product=PRODUCT), workspace=tmp_path)) as manager:  # fmt: skip
        record = manager.take_snapshot(PRODUCT, run_id=None, trigger="t", consistency="observation", inventory=True)  # fmt: skip
        assert record.inventory
        keys = {o.key for o in manager.read_inventory(PRODUCT, record.inventory).objects}
    assert ("a/b/zarr.json" if fmt == 3 else "a/b/.zgroup") in keys


def test_chunk_and_control_plane_changes_during_hashing_are_not_refused(store, monkeypatch):
    _, root, manager = store
    chunk = next(p for p in (root / "v").rglob("*") if p.is_file() and p.name not in NODE_DOCS)
    original = ChunkManager.take_digest_inventory

    def injected(self, *args, **kwargs):
        chunk.write_bytes(b"rewritten while hashing")
        (root / ".firecube/runs/r1").mkdir(parents=True)
        (root / ".firecube/runs/r1/zarr.json").write_text("{}")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(ChunkManager, "take_digest_inventory", injected)
    record = manager.take_snapshot(PRODUCT, run_id=None, trigger="t", consistency="observation", inventory=True)  # fmt: skip
    assert record.inventory
    by_key = {o.key: o.digest for o in manager.read_inventory(PRODUCT, record.inventory).objects}
    assert by_key[chunk.relative_to(root).as_posix()] == _sha(b"rewritten while hashing")


@pytest.mark.parametrize("with_inventory", [True, False], ids=["inventory", "none"])
def test_snapshot_show_prints_the_inventory_id_or_none(store, capsys, with_inventory):
    _, _, manager = store
    taken = manager.take_snapshot(PRODUCT, run_id=None, trigger="t", consistency="observation", inventory=with_inventory)  # fmt: skip
    snapshot = manager.read_snapshot(PRODUCT, taken.snapshot_id)
    echo_snapshot(snapshot)
    echo_json(snapshot_payload(snapshot))
    out = capsys.readouterr().out
    shown = taken.inventory or "none"
    assert f"Inventory:    {shown}" in out
    assert json.loads(out[out.index("{") :])["inventory"] == taken.inventory


# ---- snapshot restore -------------------------------------------------------------------------

FORMATS = pytest.mark.parametrize("fmt", [2, 3], ids=["v2", "v3"])
ROOT_IMAGE = {2: ".zmetadata", 3: "zarr.json"}
GROUP_IMAGE = {2: "g/.zmetadata", 3: "g/zarr.json"}


def _cube(base, fmt):
    """An adopted cube: array `a` and group `g` holding array `g/b`, an image on `g` and the root."""
    root = base / "p.zarr"
    group = zarr.open_group(root, mode="w", zarr_format=fmt, attributes={"title": "t"})
    array = group.create_array("a", shape=(4,), chunks=(2,), dtype="f8", fill_value=0.0, attributes={"note": "n"})  # fmt: skip
    group.create_group("g", attributes={"k": 1}).create_array("b", shape=(4,), chunks=(2,), dtype="f8")  # fmt: skip
    array[:] = np.arange(4.0)
    if fmt == 2:
        (root / "g/b/.zattrs").unlink()  # a v2 array without attributes has no .zattrs
    zarr.consolidate_metadata(root, path="g")
    zarr.consolidate_metadata(root)
    with _open(root) as product:
        adopt_product(product)
    return root


def _revise(root):
    """What a metadata revision leaves: attributes on every node, a stamp, both images refreshed."""
    group = zarr.open_group(root, mode="r+", use_consolidated=False)
    group.attrs.update(title="revised", firecube_last_modifier={"operation": "revision"})
    group["a"].attrs["note"] = "revised"
    group["g"].attrs["k"] = 2
    group["g/b"].attrs["note"] = "revised"  # v2: this node had no .zattrs before
    zarr.consolidate_metadata(root, path="g")
    zarr.consolidate_metadata(root)


def _take(root):
    with open_core(root.as_uri(), format="zarr") as product:
        record = product.manager.take_snapshot("p.zarr", run_id=None, trigger="t", consistency="observation")  # fmt: skip
        return record.snapshot_id


def _restore(root, snapshot_id, **kwargs):
    with open_product(root.as_uri(), format="zarr") as product:
        return product.snapshot.restore(snapshot_id, **kwargs)


def _live(root):
    """Every file outside `.firecube/` by relative path: documents and chunks."""
    return {k: v for k, v in _tree(root).items() if not k.startswith(".firecube/")}


def _documents(files):
    return {k: v for k, v in files.items() if k.rsplit("/", 1)[-1] in NODE_DOCS}


def _chunks(files):
    return {k: v for k, v in files.items() if k.rsplit("/", 1)[-1] not in NODE_DOCS}


def _restore_runs(root):
    """Run id to the meta and the status of the last event, for every snapshot restore run."""
    found = {}
    for run in sorted((root / ".firecube/runs").glob("snapshot-restore-*")):
        events = [json.loads(line) for p in sorted(run.glob("events-*.jsonl")) for line in p.read_text().splitlines()]  # fmt: skip
        found[run.name] = {**events[-1]["meta"], "status": events[-1]["record"]["status"]}
    return found


def _claim_files(root):
    return [p for p in (root / ".firecube/claims").glob("*") if p.name != GUARD_FILE_NAME]


@FORMATS
def test_restore_puts_every_document_back_byte_for_byte_and_records_the_run(tmp_path, fmt):
    root = _cube(tmp_path, fmt)
    original = _live(root)
    snapshot_id = _take(root)
    _revise(root)
    zarr.open_array(root, path="a", mode="r+")[:] = 7.0  # an ingest after the snapshot: chunks only
    revised = _live(root)

    result = _restore(root, snapshot_id)

    restored = _live(root)
    assert _documents(restored) == _documents(original)  # the stamp and every attribute are gone
    assert _chunks(restored) == _chunks(revised) != _chunks(original)  # a chunk is never written
    assert result.outcome == "restored"
    assert set(result.documents) == {k for k in _documents(original) if original[k] != revised[k]}
    assert (result.removed, result.snapshot) == (() if fmt == 3 else ("g/b/.zattrs",), snapshot_id)
    ((run_id, meta),) = _restore_runs(root).items()
    assert run_id == result.run_id
    assert (meta["op"], meta["status"], meta["snapshot"]) == ("snapshot_restore", "complete", snapshot_id)  # fmt: skip
    assert meta["before_snapshot"] == result.before_snapshot
    with open_core(root.as_uri(), format="zarr") as product:
        records = product.manager.list_snapshots("p.zarr")
    assert [(r.snapshot_id, r.trigger, r.consistency, r.run_id) for r in records] == [
        (snapshot_id, "t", "observation", None),
        (result.before_snapshot, "snapshot-restore-before", "coherent", run_id),
    ]  # no after snapshot
    assert not _claim_files(root)


def _group(root):
    return zarr.open_group(root, mode="r+", use_consolidated=False)


def _array_turned_group(root):
    shutil.rmtree(root / "a")
    _group(root).create_group("a")


# fmt: off
# row: (the v2 fields of a/.zarray, the v3 fields of a/zarr.json); None where a format has no such field
FIELD_CHANGES = {
    "chunks": ({"chunks": [4]}, {"chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [4]}}}),
    "codec": ({"compressor": {"id": "zlib", "level": 1}}, {"codecs": [{"name": "bytes", "configuration": {"endian": "little"}}]}),
    "dtype": ({"dtype": "<f4"}, {"data_type": "float32"}),
    "fill-value": ({"fill_value": 1.0}, {"fill_value": 1.0}),
    "shape": ({"shape": [6]}, {"shape": [6]}),
    "chunk-key-encoding": ({"dimension_separator": "/"}, {"chunk_key_encoding": {"name": "default", "configuration": {"separator": "."}}}),
    "order": ({"order": "F"}, None),
    "storage-transformers": (None, {"storage_transformers": [{"name": "x", "configuration": {}}]}),
}
STRUCTURE_CHANGES = {  # row: (the change to the store, the nodes the refusal names)
    "append-grew-an-array": (lambda root: zarr.open_array(root, path="a", mode="r+").resize((6,)), ("a",)),
    "array-added": (lambda root: _group(root).create_array("new", shape=(4,), chunks=(2,), dtype="f8"), ("new",)),
    "group-added": (lambda root: _group(root).create_group("g2"), ("g2",)),
    "array-deleted": (lambda root: shutil.rmtree(root / "a"), ("a",)),
    "group-deleted": (lambda root: shutil.rmtree(root / "g"), ("g", "g/b")),
    "array-turned-group": (_array_turned_group, ("a",)),
}
# fmt: on


@FORMATS
def test_restore_refuses_a_layout_change_naming_the_nodes_and_writes_nothing(
    tmp_path, fmt, subtests
):
    changes = dict(STRUCTURE_CHANGES)
    for name, fields in FIELD_CHANGES.items():
        if fields[fmt == 3] is not None:
            rel = "a/zarr.json" if fmt == 3 else "a/.zarray"
            changes[name] = (lambda root, rel=rel, f=fields[fmt == 3]: _edit(root, rel, lambda d: d.update(f)), ("a",))  # fmt: skip
    for name, (change, nodes) in changes.items():
        with subtests.test(msg=name):
            root = _cube(tmp_path / name, fmt)
            snapshot_id = _take(root)
            change(root)
            before = _tree(root)
            for dry_run in (False, True):
                with subtests.test(msg=name, dry_run=dry_run):
                    with pytest.raises(SnapshotRestoreRefusedError) as refused:
                        _restore(root, snapshot_id, dry_run=dry_run)
                    assert (refused.value.snapshot_id, refused.value.nodes) == (snapshot_id, nodes)
                    assert _tree(root) == before  # no document, run, snapshot or claim


def _foreign_array_document(fmt):
    """A document of the other Zarr format for array `a`: its path and its content."""
    if fmt == 3:
        doc = {"zarr_format": 2, "shape": [4], "chunks": [2], "dtype": "<f8", "compressor": None, "fill_value": 0.0, "filters": None, "order": "C"}  # fmt: skip
        return "a/.zarray", doc
    doc = {"zarr_format": 3, "node_type": "array", "shape": [4], "data_type": "float64", "fill_value": 0.0, "attributes": {}, "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}}, "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [2]}}, "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}]}  # fmt: skip
    return "a/zarr.json", doc


@FORMATS
def test_restore_refuses_a_store_holding_both_zarr_formats_also_in_a_dry_run(
    tmp_path, fmt, subtests
):
    rel, doc = _foreign_array_document(fmt)
    narrower = {"chunks": [4]} if fmt == 3 else {"chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [4]}}}  # fmt: skip
    rows = {  # row: (documents of the other format at snapshot time, then in the live cube)
        "snapshot": (doc, None),
        "live": (None, doc),
        "both-and-the-second-changed": (doc, {**doc, **narrower}),
    }
    for name, (held, live) in rows.items():
        with subtests.test(msg=name):
            root = _cube(tmp_path / name, fmt)
            if held:
                (root / rel).write_text(json.dumps(held))
            snapshot_id = _take(root)
            (root / rel).unlink(missing_ok=True)
            if live:
                (root / rel).write_text(json.dumps(live))
            before = _tree(root)
            for dry_run in (False, True):
                with subtests.test(msg=name, dry_run=dry_run):
                    with pytest.raises(SnapshotRestoreRefusedError) as refused:
                        _restore(root, snapshot_id, dry_run=dry_run)
                    assert refused.value.snapshot_id == snapshot_id
                    assert rel in str(refused.value)
                    assert _tree(root) == before


def test_restore_refuses_the_alias_an_unknown_id_and_a_malformed_id_and_writes_nothing(
    tmp_path, subtests
):
    root = _cube(tmp_path, 3)
    good = _take(root)
    _revise(root)
    before = _tree(root)
    for given in ("latest", "0" * 64, "abc", good.upper()):
        with subtests.test(msg=given[:8]):
            for dry_run in (False, True):
                with subtests.test(msg=given[:8], dry_run=dry_run):
                    with pytest.raises(SnapshotRestoreRefusedError) as refused:
                        _restore(root, given, dry_run=dry_run)
                    assert (refused.value.snapshot_id, refused.value.nodes) == (given, ())
                    assert _tree(root) == before  # no before snapshot, run or claim


@pytest.mark.parametrize("dry_run", [False, True], ids=["run", "dry-run"])
def test_restore_refuses_a_store_that_records_another_label_and_writes_nothing(tmp_path, dry_run):
    root = _cube(tmp_path, 3)
    snapshot_id = _take(root)
    _revise(root)
    with open_product(
        root.as_uri(), format="zarr", product_name="p.zarr", require_label=False
    ) as product:
        (root / ".firecube/product.json").write_text(json.dumps({"product": "other"}))
        before = _tree(root)
        with pytest.raises(ProductLabelMismatchError):
            product.snapshot.restore(snapshot_id, dry_run=dry_run)
    assert _tree(root) == before


def test_restore_refuses_while_another_owner_holds_the_exclusive_claim(tmp_path):
    root = _cube(tmp_path, 3)
    snapshot_id = _take(root)
    _revise(root)
    with _open(root) as product, hold_exclusive_maintenance(product.manager, "p.zarr", "holder"):
        before = _live(root)
        with pytest.raises(ExclusiveMaintenanceRefusedError):
            _restore(root, snapshot_id)
        assert _live(root) == before
        assert not _restore_runs(root)
    assert _restore(root, snapshot_id).outcome == "restored"  # the claim was the only obstacle


@FORMATS
def test_restore_plans_again_under_the_claim_and_refuses_a_layout_change_made_meanwhile(
    tmp_path, monkeypatch, fmt
):
    root = _cube(tmp_path, fmt)
    snapshot_id = _take(root)
    _revise(root)
    real_acquire, grown = ChunkManager.acquire_claim, []

    def acquire_then_append(self, **kwargs):
        handle = real_acquire(self, **kwargs)
        # An append after the first plan and before the writes.
        zarr.open_array(root, path="a", mode="r+").resize((6,))
        grown.append(_live(root))
        return handle

    monkeypatch.setattr(ChunkManager, "acquire_claim", acquire_then_append)
    with pytest.raises(SnapshotRestoreRefusedError) as refused:
        _restore(root, snapshot_id)

    assert refused.value.nodes == ("a",)
    assert _live(root) == grown[0]  # no document was written
    ((_, meta),) = _restore_runs(root).items()
    assert meta["status"] == "failed" and not _claim_files(root)


@FORMATS
def test_restore_dry_run_lists_the_documents_the_run_writes_and_writes_nothing(tmp_path, fmt):
    root = _cube(tmp_path, fmt)
    snapshot_id = _take(root)
    _revise(root)
    before = _tree(root)

    preview = _restore(root, snapshot_id, dry_run=True)

    assert _tree(root) == before  # no document, run, snapshot or claim
    assert (preview.outcome, preview.run_id, preview.before_snapshot) == ("dry-run", None, None)
    real = _restore(root, snapshot_id)
    assert real.documents
    assert (preview.documents, preview.removed) == (real.documents, real.removed)


def test_restore_removes_a_document_the_snapshot_lacks_and_creates_one_it_has(tmp_path, subtests):
    with subtests.test(msg="creates a .zattrs"):
        root = _cube(tmp_path / "created", 2)
        _revise(root)
        revised = _documents(_live(root))
        snapshot_id = _take(root)
        (root / "g/b/.zattrs").unlink()
        zarr.consolidate_metadata(root, path="g")
        zarr.consolidate_metadata(root)
        result = _restore(root, snapshot_id)
        assert "g/b/.zattrs" in result.documents and result.removed == ()
        assert _documents(_live(root)) == revised
    with subtests.test(msg="removes an image"):
        root = _cube(tmp_path / "image", 2)
        (root / "g/.zmetadata").unlink()  # a group that has no image of its own
        zarr.consolidate_metadata(root)
        original = _documents(_live(root))
        snapshot_id = _take(root)
        zarr.consolidate_metadata(root, path="g")
        result = _restore(root, snapshot_id)
        assert result.removed == ("g/.zmetadata",)
        assert _documents(_live(root)) == original


def test_restore_keeps_a_document_edited_after_it_was_planned_for_removal(
    tmp_path, monkeypatch, subtests
):
    foreign = '{"foreign": 1}'
    real_delete, real_take = metadata_authority.delete_raw, ChunkManager.take_snapshot
    for name in ("edited-before-the-writes", "edited-at-the-delete"):
        with subtests.test(msg=name), monkeypatch.context() as patch:
            root = _cube(tmp_path / name, 2)
            (root / "a/.zattrs").unlink()
            snapshot_id = _take(root)  # a and g/b have no .zattrs: two removal candidates
            _revise(root)
            before = _live(root)

            def edited_at_the_delete(authority, store, path, _root=root, **kwargs):
                if path == "g/b/.zattrs":  # another writer, between the checks and the delete
                    (_root / path).write_text(foreign)
                return real_delete(authority, store, path, **kwargs)

            def edited_after_the_capture(self, *args, _root=root, **kwargs):
                record = real_take(self, *args, **kwargs)
                (_root / "g/b/.zattrs").write_text(foreign)  # drift the plan has not seen
                return record

            if name == "edited-at-the-delete":
                patch.setattr(metadata_authority, "delete_raw", edited_at_the_delete)
            else:
                patch.setattr(ChunkManager, "take_snapshot", edited_after_the_capture)
            with pytest.raises(MetadataStateError):
                _restore(root, snapshot_id)
            # The foreign bytes survive and nothing else is written. A drift seen before the
            # writes also keeps the first candidate; one at the delete comes after its removal.
            expected = {**before, "g/b/.zattrs": foreign.encode()}
            if name == "edited-at-the-delete":
                del expected["a/.zattrs"]
            assert _live(root) == expected
            ((_, meta),) = _restore_runs(root).items()
            assert meta["status"] == "failed" and not _claim_files(root)


@FORMATS
def test_restore_of_a_held_snapshot_is_current_and_records_no_run(tmp_path, fmt):
    root = _cube(tmp_path, fmt)
    snapshot_id = _take(root)
    before = _tree(root)
    first = _restore(root, snapshot_id)
    assert (first.outcome, first.run_id, first.before_snapshot) == ("current", None, None)
    assert (first.documents, first.removed) == ((), ())
    assert _tree(root) == before

    _revise(root)
    _restore(root, snapshot_id)
    done = _tree(root)
    assert _restore(root, snapshot_id).outcome == "current"
    assert _tree(root) == done and len(_restore_runs(root)) == 1


@FORMATS
def test_restoring_the_before_snapshot_of_a_restore_undoes_the_restore(tmp_path, fmt):
    root = _cube(tmp_path, fmt)
    snapshot_id = _take(root)
    _revise(root)
    revised = _live(root)
    first = _restore(root, snapshot_id)
    assert _live(root) != revised

    undo = _restore(root, first.before_snapshot)

    assert _live(root) == revised
    assert (undo.outcome, undo.snapshot) == ("restored", first.before_snapshot)
    assert undo.before_snapshot not in (snapshot_id, first.before_snapshot)


def test_restore_never_writes_a_control_document_under_the_control_plane(tmp_path):
    root = _cube(tmp_path, 3)
    control = root / ".firecube/index/current.json"
    control.parent.mkdir(parents=True, exist_ok=True)
    control.write_text("{}")
    snapshot_id = _take(root)
    with _open(root) as product:
        held = {e.path for e in product.manager.read_snapshot("p.zarr", snapshot_id).documents}
    assert ".firecube/index/current.json" in held  # the snapshot holds it; the restore leaves it
    _revise(root)
    control.write_text('{"later": 1}')

    result = _restore(root, snapshot_id)

    assert control.read_text() == '{"later": 1}'
    assert not [p for p in (*result.documents, *result.removed) if p.startswith(".firecube/")]


@FORMATS
def test_restore_rebuilds_a_snapshot_image_that_disagrees_with_its_documents(tmp_path, fmt):
    root = _cube(tmp_path, fmt)
    _group(root)["a"].attrs["note"] = "drifted"  # a document changed behind its image
    snapshot_id = _take(root)
    _revise(root)

    _restore(root, snapshot_id)

    live = zarr.open_group(root, mode="r", use_consolidated=False)
    image = zarr.open_group(root, mode="r", use_consolidated=True)
    assert dict(live["a"].attrs) == {"note": "drifted"}
    assert dict(image["a"].attrs) == dict(live["a"].attrs)  # the image was rebuilt


@FORMATS
def test_restore_keeps_the_snapshots_image_bytes_when_they_parse_equal_to_a_rebuild(tmp_path, fmt):
    root = _cube(tmp_path, fmt)
    image = root / ROOT_IMAGE[fmt]
    image.write_text(json.dumps(json.loads(image.read_text()), indent=4))  # same image, other bytes
    original = _live(root)
    snapshot_id = _take(root)
    _revise(root)

    _restore(root, snapshot_id)

    assert _live(root) == original


@FORMATS
def test_restore_writes_the_nested_image_before_the_root_image(tmp_path, fmt):
    root = _cube(tmp_path, fmt)
    snapshot_id = _take(root)
    _revise(root)

    documents = _restore(root, snapshot_id).documents

    assert documents.index(GROUP_IMAGE[fmt]) < documents.index(ROOT_IMAGE[fmt])
    assert documents[-1] == ROOT_IMAGE[fmt]


# ---- to_dict of the diff types ----------------------------------------------------------------


def _hand_node_diff() -> NodeDiff:
    return NodeDiff(
        path="v",
        attributes_added={"new": 1},
        attributes_removed={"old": "x"},
        attributes_changed={"note": ("before", "after")},
        dimension_names=(["x"], ["y"]),
        fill_value=("NaN", 7.0),
        physical={"shape": ([4], [9])},
        extensions={"ext": (ABSENT, {"must_understand": False}), "gone": (None, ABSENT)},
    )


_HAND_NODE_DICT = {
    "path": "v",
    "attributes_added": {"new": 1},
    "attributes_removed": {"old": "x"},
    "attributes_changed": {"note": {"before": "before", "after": "after"}},
    "dimension_names": {"before": ["x"], "after": ["y"]},
    "fill_value": {"before": "NaN", "after": 7.0},
    "physical": {"shape": {"before": [4], "after": [9]}},
    "extensions": {
        "ext": {"after": {"must_understand": False}},
        "gone": {"before": None},
    },
}


def test_node_diff_to_dict_drops_the_key_of_an_absent_side_and_keeps_a_present_none():
    assert _hand_node_diff().to_dict() == _HAND_NODE_DICT


def test_snapshot_diff_to_dict_is_json_ready_and_nests_the_node_dicts():
    diff = SnapshotDiff(
        before="b" * 8,
        after="a" * 8,
        added=("n/zarr.json",),
        removed=("o/zarr.json",),
        changed=("v/zarr.json",),
        nodes=(_hand_node_diff(),),
        unparsed=("u/zarr.json",),
    )
    expected = {
        "before": "bbbbbbbb",
        "after": "aaaaaaaa",
        "added": ["n/zarr.json"],
        "removed": ["o/zarr.json"],
        "changed": ["v/zarr.json"],
        "nodes": [_HAND_NODE_DICT],
        "unparsed": ["u/zarr.json"],
    }
    assert diff.to_dict() == expected
    assert json.loads(json.dumps(diff.to_dict())) == expected


def test_snapshot_diff_json_stdout_is_the_documented_payload(tmp_path):
    root = _product_store(tmp_path, stamped=True)
    runner = CliRunner()

    def run(*args):
        result = runner.invoke(cli, [*args, "--target", root.as_uri()])
        assert result.exit_code == 0, result.output
        return result

    run("snapshot", "take")
    doc = json.loads((root / "v" / "zarr.json").read_text())
    doc["attributes"]["note"] = "after"
    (root / "v" / "zarr.json").write_text(json.dumps(doc))
    run("snapshot", "take")
    first, second = (s["snapshot_id"] for s in json.loads(run("snapshot", "list", "-f", "json").output))  # fmt: skip
    out = json.loads(run("snapshot", "diff", first, second, "-f", "json").output)
    assert out == {
        "before": first,
        "after": second,
        "added": [],
        "removed": [],
        "changed": ["v/zarr.json"],
        "nodes": [
            {
                "path": "v",
                "attributes_added": {"note": "after"},
                "attributes_removed": {},
                "attributes_changed": {},
                "dimension_names": None,
                "fill_value": None,
                "physical": {},
                "extensions": {},
            }
        ],
        "unparsed": [],
    }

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

from firecube.cli.snapshot._render import echo_json, echo_snapshot, snapshot_payload
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane import metadata_snapshots as snapshots
from firecube.core.controlplane.metadata_snapshots import (
    SnapshotPreview,
    SnapshotRecord,
    take_snapshot_for_product,
)
from firecube.core.errors import (
    ControlPlaneCorruptionError,
    ManifestError,
    ProductLabelMismatchError,
)
from firecube.core.product.open import open_product
from firecube.core.zarr.metadata_documents import ABSENT, MetadataDocumentKind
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
    claim = manager.acquire_exclusive_maintenance(product=PRODUCT, run_id=MAINT)
    try:
        with pytest.raises(ManifestError):
            _snap(manager, "someone-else")
        assert manager.list_snapshots(PRODUCT) == []
        assert not (root / ".firecube/metadata").exists()
        record = _snap(manager, MAINT)
    finally:
        claim.release()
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
    claim = manager.acquire_exclusive_maintenance(product=PRODUCT, run_id=MAINT)
    try:
        for rel in (*CONTROL, ".firecube/runs/r1/events.jsonl", ".firecube/wal/0.jsonl", ".firecube/compact/LATEST.json"):  # fmt: skip
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text("{}")
        documents = manager.read_snapshot(PRODUCT, _snap(manager, MAINT).snapshot_id).documents
    finally:
        claim.release()
    assert {e.path for e in documents} == EXPECTED_PATHS[fmt] | CONTROL
    for entry in documents:
        with subtests.test(msg=entry.path):
            assert entry.path.rsplit("/", 1)[-1] in NODE_DOCS | {"schema.json", "current.json"}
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
    return open_product(root.as_uri(), format="zarr", product_name="p.zarr", require_label=False)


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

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

"""``firecube snapshot`` and ``release`` on Zarr v2 and v3 stores: snapshot diffs, the copied release
(a zip or Zarr-store artifact that is full, carries its own release record and is verified), the
version attribute check, resume and the failures of a run, ``release verify`` against the artifact
alone, and the pinned release on a versioned bucket served by moto (marked ``s3``)."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import shutil
import subprocess
import sys
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import numpy as np
import pytest
import xarray as xr
from click.testing import CliRunner

from firecube import ObjectVerification, open_product
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.releases import ReleaseNotFoundError
from firecube.core.errors import ManifestError
from firecube.core.filesystem import create_filesystem, fsspec_backend, obstore_backend
from firecube.core.filesystem.conditional import GUARD_FILE_NAME
from firecube.core.filesystem.fsspec_backend import FsspecFilesystem
from firecube.core.product.open import open_product as open_core
from firecube.core.storage.uri import StorageUri
from firecube.maintenance.release import verify_release_for_product
from firecube.maintenance.release.admission import (
    NO_PLUGIN_LINE,
    NO_PLUGIN_RESOLVED,
    VersionAttribute,
    resolve_version_attribute,
)
from firecube.maintenance.release.errors import ReleaseNotPinnedError
from tests.helpers.storage import make_test_binding, make_test_session
from tests.integration._staged_helpers import s3_env

pytestmark = [pytest.mark.integration, pytest.mark.contract]

FORMATS = pytest.mark.parametrize("fmt", [2, 3], ids=["v2", "v3"])
ARRAY_DOC = {2: "temp/.zattrs", 3: "temp/zarr.json"}
ARTIFACTS = pytest.mark.parametrize("name", ["a.zip", "a"], ids=["zip", "store"])
_VERSIONED = {"plugin": {"name": "cli_test_versioned"}}  # declares VERSION_ATTRIBUTE
_PLAIN = {"plugin": {"name": "cli_test_plugin"}}  # declares none
_RELEASES = ".firecube/releases"
_PUBLISH_TMP = ".firecube-publish-0123456789abcdef.tmp"  # a literal publication-temporary key name


def _needs_confirmation(args: tuple[str, ...]) -> bool:
    asks = (
        args[:1] == ("adopt",)
        or args[:3] in {("zarr", "metadata", "apply"), ("zarr", "metadata", "set")}
        or args[:2] == ("release", "create")
    )
    return asks and "--dry-run" not in args


def _store(base: Path, fmt: int, *, adopt: bool = True) -> Path:
    store = base / "p.zarr"
    data = {"temp": (("time", "x"), np.arange(12.0).reshape(4, 3), {"units": "K"})}
    xr.Dataset(data, attrs={"source": "orig"}).to_zarr(store, zarr_format=fmt, consolidated=True)
    if adopt:
        _cli(store, "adopt")
    return store


def _cli(store: Path, *args: str, exit_code: int = 0):
    label = ["--product-name", "p.zarr"] if args[:1] == ("adopt",) else []
    confirm = ["--yes-i-really-mean-it"] if _needs_confirmation(args) else []
    out = CliRunner().invoke(cli, [*args, "--target", store.as_uri(), *label, *confirm])
    assert out.exit_code == exit_code, out.output
    return out


def _json(store: Path, *args: str):
    return json.loads(_cli(store, *args, "-f", "json").stdout)


def _hashes(store: Path, *parts: str) -> dict[str, str]:
    return {
        p.relative_to(store).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(store.joinpath(*parts).rglob("*"))
        if p.is_file() and p.parent.name != "refs"  # refs are the one thing rewritten in place
    }


def _record_run(store: Path, run_id: str, producer: dict | None) -> None:
    manager = make_test_session(store.parent, product="p.zarr").control_plane()
    where: dict[str, Any] = {"product": "p.zarr", "run_id": run_id, "output_path": str(store)}
    where |= {"output_format": "zarr", "size": 0}
    manager.record_run_started(**where, meta={"producer": producer} if producer else {})
    manager.record_run_terminal(**where, meta={}, status="complete")
    manager.close()


def _hand_edit(store: Path, relative: str) -> None:
    doc = json.loads((store / relative).read_text())
    doc.get("attributes", doc)["hand_edit"] = 1
    (store / relative).write_text(json.dumps(doc))


@FORMATS
def test_snapshot_diff_names_exactly_the_hand_edited_attribute(tmp_path, fmt):
    store = _store(tmp_path, fmt)
    taken = _json(store, "snapshot", "take")
    assert (taken["consistency"], taken["run_id"]) == ("observation", None)
    assert taken["snapshot_id"] in _cli(store, "snapshot", "list").output
    assert ARRAY_DOC[fmt] in _cli(store, "snapshot", "show", "latest").output
    _hand_edit(store, ARRAY_DOC[fmt])
    known = {s["snapshot_id"] for s in _json(store, "snapshot", "list")}
    printed = _cli(store, "snapshot", "take").output  # text form: it prints the new id
    (after,) = {s["snapshot_id"] for s in _json(store, "snapshot", "list")} - known
    assert after in printed
    nodes = _json(store, "snapshot", "diff", taken["snapshot_id"], after)["nodes"]
    assert {n["path"]: dict(n["attributes_added"]) for n in nodes} == {"temp": {"hand_edit": 1}}
    assert "hand_edit" in _cli(store, "snapshot", "diff", taken["snapshot_id"], after).output
    assert ARRAY_DOC[fmt] in json.dumps(_json(store, "snapshot", "show", after))
    assert "not a snapshot id" in _cli(store, "snapshot", "show", "zz", exit_code=1).output
    _cli(store, "snapshot", "show", "0" * 64, exit_code=1)  # well formed, but none exists


@FORMATS
def test_product_snapshot_diff_returns_a_frozen_diff_naming_the_hand_edited_attribute(
    tmp_path, fmt
):
    store = _store(tmp_path, fmt)
    before = _json(store, "snapshot", "take")["snapshot_id"]
    _hand_edit(store, ARRAY_DOC[fmt])
    after = _json(store, "snapshot", "take")["snapshot_id"]
    with open_product(store.as_uri(), format="zarr") as product:
        same = product.snapshot.diff(before, before)
        diff = product.snapshot.diff(before, after)
    assert (same.added, same.removed, same.changed, same.nodes, same.unparsed) == ((),) * 5
    assert (diff.before, diff.after, diff.changed) == (before, after, (ARRAY_DOC[fmt],))
    assert [(n.path, dict(n.attributes_added)) for n in diff.nodes] == [("temp", {"hand_edit": 1})]
    with pytest.raises(dataclasses.FrozenInstanceError):
        diff.after = before  # pyright: ignore[reportAttributeAccessIssue]
    with pytest.raises(dataclasses.FrozenInstanceError):
        diff.nodes[0].path = "x"  # pyright: ignore[reportAttributeAccessIssue]


@pytest.mark.parametrize(
    "field",
    ["attributes_added", "attributes_removed", "attributes_changed", "physical", "extensions"],
)
def test_product_snapshot_diff_node_mappings_refuse_item_assignment(tmp_path, field):
    store = _store(tmp_path, 3)
    first = _json(store, "snapshot", "take")["snapshot_id"]
    _hand_edit(store, ARRAY_DOC[3])
    doc = json.loads((store / ARRAY_DOC[3]).read_text())
    doc |= {"shape": [9], "ext": {"must_understand": False}}
    (store / ARRAY_DOC[3]).write_text(json.dumps(doc))
    second = _json(store, "snapshot", "take")["snapshot_id"]
    doc = json.loads((store / ARRAY_DOC[3]).read_text())
    doc["attributes"]["units"] = "C"
    (store / ARRAY_DOC[3]).write_text(json.dumps(doc))
    third = _json(store, "snapshot", "take")["snapshot_id"]
    pairs = {
        "attributes_added": (first, second),
        "physical": (first, second),
        "extensions": (first, second),
        "attributes_removed": (second, first),
        "attributes_changed": (second, third),
    }
    with open_product(store.as_uri(), format="zarr") as product:
        (node,) = product.snapshot.diff(*pairs[field]).nodes

    mapping = getattr(node, field)
    assert mapping, "the fixture edit must give this mapping content"
    with pytest.raises(TypeError):
        mapping["added"] = 1


def test_snapshot_take_dry_run_plan_carries_the_label_and_writes_no_snapshot(tmp_path):
    store = _store(tmp_path, 3)
    known = _json(store, "snapshot", "list")
    plan = _json(store, "snapshot", "take", "--dry-run")
    assert plan["dry_run"] is True and plan["label_recorded"] is True
    assert {"parent", "manifest", "documents", "blobs", "manifest_recorded"} <= plan.keys()
    assert _json(store, "snapshot", "list") == known  # no snapshot was written
    assert not (store / ".firecube" / "metadata" / "refs" / "latest.json").exists()


def _release(store: Path, version: str, output: Path, *flags: str) -> dict[str, Any]:
    return _json(store, "release", "create", version, "--output", output.as_uri(), *flags)[
        "release"
    ]


def _inventory(store: Path, release: dict[str, Any]) -> dict[str, str]:
    path = store / _RELEASES / "inventories" / f"{release['inventory']}.json"
    return {o["key"]: o["digest"] for o in json.loads(path.read_text())["objects"]}


def _sha(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _entries(archive: Path) -> dict[str, str]:
    with zipfile.ZipFile(archive) as zf:
        return {n: _sha(zf.read(n)) for n in zf.namelist()}


def _digests(root: Path) -> dict[str, str]:
    return {p.relative_to(root).as_posix(): _sha(p.read_bytes()) for p in _file_list(root)}


def _file_list(root: Path) -> list[Path]:
    return [p for p in sorted(root.rglob("*")) if p.is_file()]


def _files(store: Path) -> dict[str, bytes]:
    return {p.relative_to(store).as_posix(): p.read_bytes() for p in _file_list(store)}


def _rewrite_zip(archive: Path, name: str, data: bytes | None = None) -> None:
    """Replace entry `name` with `data`, or with its own bytes plus one byte; keep the rest."""
    with zipfile.ZipFile(archive) as zf:
        members = [(i, zf.read(i)) for i in zf.infolist()]
    with zipfile.ZipFile(archive, "w") as zf:
        for info, body in members:
            changed = body + b"x" if data is None else data
            zf.writestr(info, changed if info.filename == name else body)


def _overwrite_chunk(store: Path) -> str:
    """Overwrite the one chunk with other bytes of the same size; return its key."""
    docs = {"zarr.json", ".zarray", ".zattrs", ".zgroup"}
    chunk = next(
        p for p in sorted((store / "temp").rglob("*")) if p.is_file() and p.name not in docs
    )
    chunk.write_bytes(bytes(b ^ 1 for b in chunk.read_bytes()))
    return chunk.relative_to(store).as_posix()


def _verify(store: Path, exit_code: int = 0) -> dict[str, Any]:
    return json.loads(_cli(store, "release", "verify", "-f", "json", exit_code=exit_code).stdout)


def _current(store: Path) -> str:
    return _json(store, "release", "list")["current"]


@pytest.mark.parametrize(
    ("fmt", "name"), [(3, "a.zip"), (3, "a"), (2, "a")], ids=["zip-v3", "store-v3", "store-v2"]
)
def test_copied_release_writes_a_full_artifact_equal_to_the_inventory(tmp_path, fmt, name):
    store = _store(tmp_path, fmt)
    artifact = tmp_path / name
    release = _release(store, "1.0", artifact)
    assert (release["kind"], release["artifact"]) == ("copied", artifact.as_uri())
    inventory = _inventory(store, release)
    held = _entries(artifact) if name.endswith(".zip") else _digests(artifact)
    own = {f"{_RELEASES}/1.0.json", f"{_RELEASES}/inventories/{release['inventory']}.json"}
    own |= {f"{_RELEASES}/refs/current.json"}
    if name.endswith(".zip"):
        own |= {"firecube-archive.json"}  # the marker the restore path reads
    assert {k: v for k, v in held.items() if k not in own} == inventory
    assert own <= held.keys()
    assert held[f"{_RELEASES}/1.0.json"] == _sha((store / _RELEASES / "1.0.json").read_bytes())
    if not name.endswith(".zip"):
        with xr.open_zarr(artifact, consolidated=False) as ds:
            np.testing.assert_array_equal(ds["temp"].values, np.arange(12.0).reshape(4, 3))


@pytest.mark.parametrize(
    "flags", [("--output", "{zip}", "--retain-versions"), ()], ids=["both", "neither"]
)
def test_release_create_needs_exactly_one_of_output_and_retain_versions_and_writes_nothing(
    tmp_path, flags
):
    store = _store(tmp_path, 3)
    artifact, before = tmp_path / "a.zip", _files(store)
    args = [f.format(zip=artifact.as_uri()) for f in flags]
    out = _cli(store, "release", "create", "1.0", *args, exit_code=2).output
    assert "exactly one of --output and --retain-versions" in out
    assert _files(store) == before and not artifact.exists()


@FORMATS
def test_release_create_leaves_every_zarr_document_of_the_cube_unchanged(tmp_path, fmt):
    store = _store(tmp_path, fmt)

    def zarr_files() -> dict[str, bytes]:
        return {k: v for k, v in _files(store).items() if not k.startswith(".firecube/")}

    before = zarr_files()
    _release(store, "1.0", tmp_path / "a")
    assert zarr_files() == before
    assert b"firecube_release" not in b"".join(zarr_files().values())  # the root stamp is gone


def test_store_artifact_opened_as_a_product_shows_its_own_release_as_current(tmp_path, subtests):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / "one")
    _release(store, "2.0", tmp_path / "two")
    for artifact, own in ((tmp_path / "one", "1.0"), (tmp_path / "two", "2.0")):
        with subtests.test(msg=artifact.name):
            pointer = json.loads((artifact / _RELEASES / "refs/current.json").read_text())
            assert (pointer["version"], _current(artifact)) == (own, own)


def test_release_checks_the_plugin_version_attribute_and_names_zarr_metadata_apply(tmp_path):
    store = _store(tmp_path, 3)
    _record_run(store, "ingest-1", _VERSIONED)
    artifact, before = tmp_path / "a.zip", _files(store)
    args = ("release", "create", "1.0", "--output", artifact.as_uri())
    missing = _cli(store, *args, exit_code=1).output
    assert "'dataset_version'" in missing and "zarr metadata apply" in missing
    assert _files(store) == before and not artifact.exists()
    _cli(store, "zarr", "metadata", "set", 'dataset_version="0.9"', "--allow", "unknown")
    before = _files(store)
    differs = _cli(store, *args, exit_code=1).output
    assert "'0.9'" in differs and "zarr metadata apply" in differs
    plan = json.loads(_cli(store, *args, "--dry-run", "-f", "json", exit_code=1).stdout)
    assert "zarr metadata apply" in plan["unmet"][0]
    assert plan["version_attribute"] == "dataset_version"
    assert _files(store) == before and not artifact.exists()
    _cli(store, "zarr", "metadata", "set", 'dataset_version="1.0"', "--allow", "unknown")
    passed = _cli(store, *args)
    assert NO_PLUGIN_LINE not in passed.output and artifact.is_file()
    assert _current(store) == "1.0"


@pytest.mark.parametrize(
    ("producer", "printed"),
    [(None, 1), (_PLAIN, 0), ({"plugin": {"name": "not_installed"}}, 1)],
    ids=["adopted-store", "plugin-without-attribute", "plugin-not-installed"],
)
def test_release_prints_the_no_plugin_line_once_and_only_when_no_plugin_resolves(
    tmp_path, subtests, producer, printed
):
    store = _store(tmp_path, 3)
    if producer:
        _record_run(store, "ingest-1", producer)
    args = ("release", "create", "1.0", "--output", (tmp_path / "a.zip").as_uri())
    dry = _json(store, *args, "--dry-run")
    assert dry["version_attribute"] is None
    for mode, flags in (("dry-run", ("--dry-run",)), ("create", ())):
        out = _cli(store, *args, *flags)
        with subtests.test(msg=mode):
            assert out.output.count(NO_PLUGIN_LINE) == printed
    assert _current(store) == "1.0"


@pytest.mark.parametrize(
    ("producer", "expected"),
    [
        (_VERSIONED, VersionAttribute("dataset_version")),
        (_PLAIN, VersionAttribute(None)),
        ({"plugin": {"name": "not_installed"}}, VersionAttribute(None, NO_PLUGIN_RESOLVED)),
        (None, VersionAttribute(None, NO_PLUGIN_RESOLVED)),
    ],
    ids=["plugin-with-attribute", "plugin-without", "plugin-not-installed", "adopted-no-producer"],
)
def test_resolve_version_attribute_follows_the_producer_the_runs_record(
    tmp_path, producer, expected
):
    store = _store(tmp_path, 3)
    if producer:
        _record_run(store, "ingest-1", producer)
    manager = make_test_session(tmp_path, product="p.zarr").control_plane()
    try:
        assert resolve_version_attribute(manager, "p.zarr") == expected
    finally:
        manager.close()


def test_resolve_version_attribute_raises_manifest_error_for_an_unreadable_run(tmp_path):
    store = _store(tmp_path, 3)
    _record_run(store, "ingest-1", _VERSIONED)
    for events in (store / ".firecube/runs/ingest-1").glob("events-*.jsonl"):
        events.write_text("{not json\n")
    manager = make_test_session(tmp_path, product="p.zarr").control_plane()
    try:
        with pytest.raises(ManifestError):
            resolve_version_attribute(manager, "p.zarr")
    finally:
        manager.close()


def test_ingest_and_a_metadata_revision_after_a_release_are_not_drift(tmp_path):
    store = _store(tmp_path, 3)
    artifact = tmp_path / "a.zip"
    _release(store, "1.0", artifact)
    kept = artifact.read_bytes()
    (tmp_path / "empty").mkdir()
    opts = ["--write-mode", "direct", "--input-data", (tmp_path / "empty").as_uri()]
    opts += ["--product-name", "p.zarr"]
    _cli(store, "ingest", "cli_test_plugin", *opts, "--option", "allow_empty_source=true")
    _cli(store, "zarr", "metadata", "apply", "cli-test:retitle")
    _overwrite_chunk(store)
    assert _verify(store)["holds"] is True and _current(store) == "1.0"
    assert artifact.read_bytes() == kept
    _release(store, "1.1", tmp_path / "b.zip")
    assert _verify(store)["holds"] is True
    assert _json(store, "release", "verify", "1.0")["holds"] is True


@pytest.mark.parametrize("name", ["a.zip", "a"], ids=["zip", "store"])
def test_release_dry_run_writes_nothing_and_lists_what_a_run_would_write(tmp_path, name):
    store = _store(tmp_path, 3)
    artifact, before = tmp_path / name, _files(store)
    plan = _json(store, "release", "create", "1.0", "--output", artifact.as_uri(), "--dry-run")
    assert _files(store) == before and not artifact.exists()
    assert (plan["dry_run"], plan["outcome"], plan["kind"], plan["unmet"]) == (
        True,
        "create",
        "copied",
        [],
    )
    assert {artifact.as_uri(), f"{_RELEASES}/1.0.json"} <= set(plan["writes"])
    assert _json(store, "release", "list")["releases"] == []


@FORMATS
@pytest.mark.parametrize("failing", ["create_release", "publish_current_release"])
def test_release_resume_rewrites_nothing(tmp_path, monkeypatch, subtests, fmt, failing):
    store = _store(tmp_path, fmt)
    artifact = tmp_path / ("a.zip" if fmt == 3 else "a")
    args = ("release", "create", "0.1.1", "--output", artifact.as_uri())
    monkeypatch.setattr(ChunkManager, failing, Mock(side_effect=RuntimeError("injected")))
    _cli(store, *args, exit_code=70)  # an injected RuntimeError is unclassified
    monkeypatch.undo()
    kept = {part: _hashes(store, ".firecube", part) for part in ("releases", "metadata")}
    _cli(store, *args)
    assert _json(store, "release", "show")["version"] == "0.1.1"
    _cli(store, "release", "verify")
    for part, files in kept.items():
        now = _hashes(store, ".firecube", part)
        with subtests.test(msg=part):
            assert {p: now[p] for p in files} == files  # nothing already stored is rewritten
            assert failing != "publish_current_release" or set(now) == set(files)  # only the ref


@ARTIFACTS
def test_failure_before_the_record_removes_the_artifact_and_a_rerun_succeeds(
    tmp_path, monkeypatch, name
):
    store, artifact = _store(tmp_path, 3), tmp_path / name
    args = ("release", "create", "1.0", "--output", artifact.as_uri())
    monkeypatch.setattr(ChunkManager, "create_release", Mock(side_effect=RuntimeError("injected")))
    _cli(store, *args, exit_code=70)
    monkeypatch.undo()
    assert not (store / _RELEASES / "1.0.json").exists()
    assert not artifact.is_file() and not _file_list(artifact)  # nothing of it is left to refuse
    release = _json(store, *args)["release"]
    held = _entries(artifact) if name.endswith(".zip") else _digests(artifact)
    assert set(_inventory(store, release)) <= held.keys()
    assert _verify(store)["holds"] is True


@pytest.mark.parametrize(
    ("name", "writer"),
    [("a.zip", "write_zip_artifact"), ("a", "write_store_artifact")],
    ids=["zip", "store"],
)
def test_artifact_write_that_fails_leaves_no_record_and_no_current_ref(
    tmp_path, monkeypatch, name, writer
):
    import firecube.maintenance.archive as archive_engine

    store, artifact = _store(tmp_path, 3), tmp_path / name
    monkeypatch.setattr(archive_engine, writer, Mock(side_effect=OSError("disk full")))
    args = ("release", "create", "1.0", "--output", artifact.as_uri())
    assert "disk full" in _cli(store, *args, exit_code=70).output
    monkeypatch.undo()
    assert not list((store / _RELEASES).glob("*.json"))  # the record is written after the artifact
    assert not (store / _RELEASES / "refs/current.json").exists()
    assert not artifact.is_file() and not _file_list(artifact)
    assert _release(store, "1.0", artifact)["version"] == "1.0"


@pytest.mark.parametrize("variant", ["fails", "commits-then-raises"])
def test_document_write_that_fails_keeps_a_foreign_ref_and_removes_the_copied_payload(
    tmp_path, monkeypatch, variant
):
    import firecube.maintenance.archive.artifact as artifact_module

    store, artifact = _store(tmp_path, 3), tmp_path / "a"
    foreign = artifact / _RELEASES / "refs/current.json"
    real, calls = artifact_module._create_document, []

    def create_document(target: Any, uri: Any, data: bytes) -> None:
        calls.append(uri.path)  # the payload is copied; the first document write is this call
        foreign.parent.mkdir(parents=True, exist_ok=True)
        foreign.write_bytes(b"foreign")  # another writer's ref lands before the first document
        if variant == "commits-then-raises":
            real(target, uri, data)
        raise OSError("injected document failure")

    monkeypatch.setattr(artifact_module, "_create_document", create_document)
    out = _cli(store, "release", "create", "1.0", "--output", artifact.as_uri(), exit_code=1).output
    monkeypatch.undo()
    left = _files(artifact)
    foreign_key = foreign.relative_to(artifact).as_posix()
    assert len(calls) == 1 and left[foreign_key] == b"foreign"
    kept = sorted(set(left) - {foreign_key})  # nothing of the copied payload remains
    if variant == "fails":
        assert kept == [] and "injected document failure" in out
    else:
        assert len(kept) == 1 and f"{kept[0]} at" in out and "is kept" in out
    assert not list((store / _RELEASES).glob("*.json"))
    assert not (store / _RELEASES / "refs/current.json").exists()


@ARTIFACTS
def test_record_write_that_commits_but_raises_keeps_the_artifact_and_a_rerun_resumes(
    tmp_path, monkeypatch, name
):
    store, artifact = _store(tmp_path, 3), tmp_path / name
    args = ("release", "create", "1.0", "--output", artifact.as_uri())
    real = ChunkManager.create_release

    def commit_then_raise(self: ChunkManager, *a: Any, **k: Any) -> Any:
        real(self, *a, **k)  # the create-only record is stored
        raise RuntimeError("injected after the commit")

    monkeypatch.setattr(ChunkManager, "create_release", commit_then_raise)
    failed = _cli(store, *args, exit_code=70).output
    monkeypatch.undo()

    def artifact_state() -> Any:
        return artifact.read_bytes() if artifact.is_file() else _files(artifact)

    kept = artifact_state()
    assert kept and "is kept" in failed
    assert (store / _RELEASES / "1.0.json").is_file()
    assert not (store / _RELEASES / "refs/current.json").exists()
    assert "resumed" in _cli(store, *args).output
    assert artifact_state() == kept  # the artifact the record names was not rewritten
    assert _current(store) == "1.0" and _verify(store)["holds"] is True


def test_artifact_with_a_marker_replaced_by_an_empty_object_fails_verify_and_no_chain_uses_it(
    tmp_path,
):
    store, artifact = _store(tmp_path, 3), tmp_path / "a.zip"
    _release(store, "1.0", artifact)
    _rewrite_zip(artifact, "firecube-archive.json", b"{}")
    out = _cli(store, "release", "verify", exit_code=1).output
    assert "archive: changed" in out and "  changed: firecube-archive.json" in out
    incremental = tmp_path / "inc.zip"
    since = ("archive", "create", "--archive", incremental.as_uri(), "--since", "1.0")
    assert "differs from its inventory" in _cli(store, *since, exit_code=1).output
    assert not incremental.exists()


def test_paused_resume_of_an_older_version_cannot_move_current_back(tmp_path, monkeypatch):
    store = _store(tmp_path, 3)
    older = ("release", "create", "1.0", "--output", (tmp_path / "one").as_uri())
    refuse_ref = Mock(side_effect=RuntimeError("injected"))
    monkeypatch.setattr(ChunkManager, "publish_current_release", refuse_ref)
    _cli(store, *older, exit_code=70)  # the record of 1.0 is stored, its ref is not
    monkeypatch.undo()
    real, paused = ChunkManager.acquire_claim, []

    def acquire(self: ChunkManager, *a: Any, **k: Any) -> Any:
        if not paused:  # a newer release lands while this resume waits for its claim
            paused.append(True)
            _release(store, "2.0", tmp_path / "two")
        return real(self, *a, **k)

    monkeypatch.setattr(ChunkManager, "acquire_claim", acquire)
    _cli(store, *older, exit_code=1)
    monkeypatch.undo()
    pointer = json.loads((store / _RELEASES / "refs/current.json").read_text())
    assert (pointer["version"], _current(store)) == ("2.0", "2.0")


_HARD_EXIT = """
import os, sys
from click.testing import CliRunner
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager

real = getattr(ChunkManager, sys.argv[3])
def die(self, *args, **kwargs):
    if sys.argv[3] == "take_snapshot":
        real(self, *args, **kwargs)
    os._exit(99)
setattr(ChunkManager, sys.argv[3], die)
args = ["release", "create", "1.0", "--output", sys.argv[2], "--target", sys.argv[1]]
CliRunner().invoke(cli, [*args, "--yes-i-really-mean-it"])
"""


def _kill_release_create(store: Path, output: Path, patched: str) -> None:
    """Run `release create 1.0` in a child that dies with exit 99 inside `ChunkManager.<patched>`."""
    argv = [sys.executable, "-c", _HARD_EXIT, store.as_uri(), output.as_uri(), patched]
    child = subprocess.run(argv, capture_output=True, text=True, timeout=120)
    assert child.returncode == 99, child.stderr


def _release_runs(store: Path) -> dict[str, str]:
    """Run id to the status of its last event, for every release run recorded in the store."""
    found = {}
    for run_dir in sorted((store / ".firecube" / "runs").glob("release-*")):
        events = [p.read_text().splitlines() for p in sorted(run_dir.glob("events-*.jsonl"))]
        found[run_dir.name] = json.loads([e for lines in events for e in lines][-1])["record"][
            "status"
        ]
    return found


def _abandon_the_killed_run(store: Path) -> str:
    """Abandon the one release run still `started`; assert it frees the claim. Return its id."""
    claims = store / ".firecube" / "claims"
    assert [p for p in claims.iterdir() if p.name != GUARD_FILE_NAME]  # the dead owner's claim
    started = [r for r, status in _release_runs(store).items() if status == "started"]
    assert len(started) == 1, f"a killed release run is recorded as started: {_release_runs(store)}"
    (run_id,) = started
    abandon = ["chunks", "runs", "abandon", "--target", store.as_uri(), "--run-id", run_id]
    result = CliRunner().invoke(cli, [*abandon, "--reason", "killed", "--yes-i-really-mean-it"])
    assert result.exit_code == 0, result.output
    assert not [p for p in claims.iterdir() if p.name != GUARD_FILE_NAME]
    # The abandon leaves its marker as a tombstone, which refuses every admission until
    # the stale sweep removes it; the marker is aged past its 120 s heartbeat instead of awaited.
    for marker in (store / ".firecube" / "attempts").glob("*.json"):
        marker.write_text(json.dumps({**json.loads(marker.read_text()), "hb": 1.0}))
    sweep = ["chunks", "runs", "abandon", "--target", store.as_uri(), "--all-stale"]
    result = CliRunner().invoke(cli, [*sweep, "--reason", "killed", "--yes-i-really-mean-it"])
    assert result.exit_code == 0, result.output
    return run_id


def test_killed_release_create_is_recovered_by_runs_abandon_and_a_rerun_to_a_new_output(tmp_path):
    store = _store(tmp_path, 3)
    _kill_release_create(store, tmp_path / "one", "take_snapshot")

    killed = _abandon_the_killed_run(store)  # fails when the run was never recorded

    release = _release(store, "1.0", tmp_path / "two")
    (rerun,) = set(_release_runs(store)) - {killed}
    keys = set(_inventory(store, release))
    assert not any(k.startswith(f".firecube/runs/{rerun}/") for k in keys)  # its own records
    assert any(k.startswith(f".firecube/runs/{killed}/") for k in keys)
    assert any(k.startswith(".firecube/runs/adopt-") for k in keys)
    assert _verify(store)["holds"] is True


def test_killed_release_create_resume_is_recovered_by_runs_abandon(tmp_path, monkeypatch):
    store, artifact = _store(tmp_path, 3), tmp_path / "one"
    monkeypatch.setattr(ChunkManager, "publish_current_release", Mock(side_effect=RuntimeError))
    _cli(store, "release", "create", "1.0", "--output", artifact.as_uri(), exit_code=70)
    monkeypatch.undo()  # the record of 1.0 is stored, its ref is not
    assert (store / _RELEASES / "1.0.json").is_file()

    _kill_release_create(store, artifact, "publish_current_release")  # dies inside _existing
    _abandon_the_killed_run(store)  # fails when the resume run was never recorded

    _cli(store, "release", "create", "1.0", "--output", artifact.as_uri())
    assert _current(store) == "1.0" and _verify(store)["holds"] is True


def test_release_create_abandoned_by_another_process_exits_1_and_says_so(tmp_path, monkeypatch):
    store, artifact = _store(tmp_path, 3), tmp_path / "one"
    real = ChunkManager.record_maintenance_completed

    def abandoned_first(self, **kwargs):
        (run_id,) = [r for r, status in _release_runs(store).items() if status == "started"]
        other = ChunkManager(
            binding=make_test_binding(tmp_path, product="p.zarr"), workspace=tmp_path / "w"
        )
        other.abandon_run(product="p.zarr", run_id=run_id, reason="another process")
        other.close()
        return real(self, **kwargs)

    monkeypatch.setattr(ChunkManager, "record_maintenance_completed", abandoned_first)
    out = _cli(store, "release", "create", "1.0", "--output", artifact.as_uri(), exit_code=1)
    assert "abandoned" in out.output and "another process" in out.output
    assert list(_release_runs(store).values()) == ["abandoned"]


@pytest.mark.parametrize(
    ("failure", "code"),
    [(KeyboardInterrupt(), 130), (PermissionError("read denied"), 4)],
    ids=["interrupt", "permission"],
)
def test_release_create_abandoned_then_failing_keeps_the_exit_code_of_the_original_failure(
    tmp_path, monkeypatch, failure, code
):
    store = _store(tmp_path, 3)

    def abandon_then_fail(self, product, *, run_id, **kwargs):
        other = ChunkManager(
            binding=make_test_binding(tmp_path, product="p.zarr"), workspace=tmp_path / "w"
        )
        try:
            other.abandon_run(product=product, run_id=run_id, reason="another process")
        finally:
            other.close()
        raise failure

    monkeypatch.setattr(ChunkManager, "take_snapshot", abandon_then_fail)
    out = _cli(
        store, "release", "create", "1.0", "--output", (tmp_path / "one").as_uri(), exit_code=code
    )
    assert "abandoned" in out.output and "another process" in out.output
    assert list(_release_runs(store).values()) == ["abandoned"]


@pytest.mark.parametrize(
    ("case", "field"),
    [
        ("chunk-edited", "changed_keys"),
        ("document-edited", "changed_keys"),
        ("own-record-edited", "changed_keys"),
        ("chunk-deleted", "lost_keys"),
        ("foreign-object", "added_keys"),
        ("hidden-object", "added_keys"),
    ],
)
def test_verify_reports_every_difference_of_a_store_artifact_by_key_and_exits_1(
    tmp_path, case, field
):
    store, artifact = _store(tmp_path, 3), tmp_path / "a"
    _release(store, "1.0", artifact)
    key = {
        "chunk-edited": "temp/c/0/0",
        "document-edited": "temp/zarr.json",
        "own-record-edited": f"{_RELEASES}/1.0.json",
        "chunk-deleted": "temp/c/0/0",
        "foreign-object": "foreign",
        "hidden-object": _PUBLISH_TMP,
    }[case]
    if field == "added_keys":
        (artifact / key).write_bytes(b"x")
    elif field == "lost_keys":
        (artifact / key).unlink()
    else:
        (artifact / key).write_bytes((artifact / key).read_bytes() + b" ")
    objects = _verify(store, exit_code=1)["objects"]
    assert objects["holds"] is False and objects["inventory"] == "changed"
    assert objects[field] == [key]
    assert {"changed_keys", "added_keys", "lost_keys"} & objects.keys() == {field}
    assert f"  {field.split('_')[0]}: {key}" in _cli(store, "release", "verify", exit_code=1).output


def test_verify_lists_a_store_artifact_reached_through_a_symlink(tmp_path):
    store, artifact = _store(tmp_path, 3), tmp_path / "a"
    _release(store, "1.0", artifact)
    artifact.rename(tmp_path / "real")
    artifact.symlink_to(tmp_path / "real")  # the record names the link
    assert _verify(store)["holds"] is True
    (tmp_path / "real" / "foreign").write_bytes(b"x")
    assert _verify(store, exit_code=1)["objects"]["added_keys"] == ["foreign"]


def test_verify_reports_a_rewritten_zip_artifact_as_changed(tmp_path):
    store, artifact = _store(tmp_path, 3), tmp_path / "a.zip"
    _release(store, "1.0", artifact)
    _rewrite_zip(artifact, "temp/c/0/0")  # marker kept, valid CRC, one entry's bytes differ
    out = _cli(store, "release", "verify", exit_code=1).output
    assert "archive: changed" in out and "  changed: temp/c/0/0" in out


@ARTIFACTS
@pytest.mark.parametrize("damage", ["edited", "emptied"])
def test_verify_never_reads_the_live_cube(tmp_path, name, damage):
    store, artifact = _store(tmp_path, 3), tmp_path / name
    _release(store, "1.0", artifact)
    if damage == "edited":
        _overwrite_chunk(store)
        _hand_edit(store, "temp/zarr.json")
        (store / "zarr.json").write_bytes(b"not json")
    else:
        for path in store.iterdir():
            if path.name != ".firecube":
                shutil.rmtree(path) if path.is_dir() else path.unlink()
    verified = _verify(store)
    assert verified["holds"] is True and verified["objects"]["holds"] is True


@pytest.mark.parametrize("damage", ["artifact-deleted", "live-metadata-edited"])
def test_verify_release_for_product_holds_unless_the_artifact_is_gone(tmp_path, damage):
    store, artifact = _store(tmp_path, 3), tmp_path / "a.zip"
    _release(store, "1.0", artifact)
    with open_core(store.as_uri(), format="zarr") as product:
        clean = verify_release_for_product(product)
        if damage == "artifact-deleted":
            artifact.unlink()
        else:
            _hand_edit(store, "temp/zarr.json")
        result = verify_release_for_product(product)
    assert (clean.objects.holds, clean.holds) == (True, True)
    assert result.objects.version == "1.0"
    assert (result.objects.holds, result.holds) == (damage != "artifact-deleted",) * 2


def test_verify_reports_a_deleted_zip_artifact_as_missing(tmp_path):
    store, artifact = _store(tmp_path, 3), tmp_path / "a.zip"
    _release(store, "1.0", artifact)
    artifact.unlink()
    assert _verify(store, exit_code=1)["objects"]["archive"] == "missing"


def test_verify_of_a_zip_release_has_no_retention_key_and_no_backup_chain_anywhere(tmp_path):
    import firecube

    store, artifact = _store(tmp_path, 3), tmp_path / "a.zip"
    _release(store, "1.0", artifact)
    verified = _verify(store)
    assert "retention" not in verified
    assert not {"backup_chain", "broken_at"} & verified["objects"].keys()
    text = _cli(store, "release", "verify").output
    assert "archive: present" in text
    assert "backup chain" not in text and "broken_at" not in text
    assert not hasattr(firecube, "RetentionVerification")
    assert not hasattr(firecube, "verify_retention")


def test_release_record_of_schema_v1_is_refused_and_not_read(tmp_path):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / "a.zip")
    record = store / _RELEASES / "1.0.json"
    record.write_text(json.dumps({**json.loads(record.read_text()), "schema_version": "v1"}))
    refused = _cli(store, "release", "list", exit_code=1).output
    assert "Unsupported release schema version" in refused


def test_versions_with_slash_percent_and_dot_round_trip_under_escaped_keys(tmp_path, subtests):
    store = _store(tmp_path, 3)
    keys = {"a/b": "a%2Fb", "a%b": "a%25b", ".hidden": "%2Ehidden"}
    for n, (version, key) in enumerate(keys.items()):
        _release(store, version, tmp_path / f"a{n}.zip")
        with subtests.test(msg=version):
            assert (store / _RELEASES / f"{key}.json").is_file()
            assert _json(store, "release", "show", version)["version"] == version
    assert [r["version"] for r in _json(store, "release", "list")["releases"]] == list(keys)


@pytest.mark.parametrize("version", ["a\nb", "x" * 230], ids=["newline", "230-bytes"])
def test_version_the_storage_cannot_hold_is_refused_before_anything_is_written(tmp_path, version):
    store, artifact = _store(tmp_path, 3), tmp_path / "a.zip"
    before = _hashes(store)
    _cli(store, "release", "create", version, "--output", artifact.as_uri(), exit_code=2)
    assert _hashes(store) == before and not artifact.exists()


def test_zip_artifact_of_a_v2_product_is_refused_naming_upgrade_and_writes_nothing(tmp_path):
    store, artifact = _store(tmp_path, 2), tmp_path / "v2.zip"  # a zip holds a v3 store only
    before = _files(store)
    out = _cli(store, "release", "create", "1.0", "--output", artifact.as_uri(), exit_code=1)
    assert "zarr upgrade" in out.output
    assert _files(store) == before and not artifact.exists()
    assert not list((store / _RELEASES).glob("*.json"))


def _record_files(store: Path) -> list[str]:
    return sorted(p.name for p in (store / _RELEASES).rglob("*.json"))


def test_obstore_release_refuses_a_name_its_listing_hides_and_writes_nothing(tmp_path):
    store = _store(tmp_path, 3)
    (store / "payload#12").write_text("hidden from the obstore listing")
    before, artifact = _record_files(store), tmp_path / "one.zip"
    flags = ["--output", artifact.as_uri(), "--storage-driver", "obstore"]
    _cli(store, "release", "create", "1.0", *flags, exit_code=1)
    assert not artifact.exists()
    assert _record_files(store) == before  # no inventory, no release record


def test_release_inventory_lists_no_guard_file_of_a_data_directory(tmp_path):
    store = _store(tmp_path, 3)
    (store / "temp" / ".firecube-claims.lock").write_bytes(b"")

    inventory = _inventory(store, _release(store, "1.0", tmp_path / "one.zip"))

    assert ARRAY_DOC[3] in inventory
    assert [key for key in inventory if key.rsplit("/", 1)[-1] == ".firecube-claims.lock"] == []


@pytest.mark.parametrize("name", ["a#b", "#tag", "x#1y"])
def test_obstore_release_keeps_a_hash_name_its_listing_always_showed(tmp_path, name):
    store = _store(tmp_path, 3)
    (store / name).write_text("listed")
    artifact = tmp_path / "one.zip"
    release = _release(store, "1.0", artifact, "--storage-driver", "obstore")
    assert name in _inventory(store, release) and name in _entries(artifact)


@pytest.mark.parametrize(
    ("first", "rerun"),
    [("a.zip", "b.zip"), ("a.zip", "b"), ("a", "b.zip")],
    ids=["zip-then-other-zip", "zip-then-store", "store-then-zip"],
)
def test_rerun_naming_another_artifact_than_the_record_is_refused_and_writes_nothing(
    tmp_path, first, rerun
):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / first)
    before = _files(store)
    args = ("release", "create", "1.0", "--output", (tmp_path / rerun).as_uri())
    out = _cli(store, *args, exit_code=1).output
    assert f"records {(tmp_path / first).as_uri()}" in out
    assert _files(store) == before and not (tmp_path / rerun).exists()


def test_rerun_of_the_current_release_with_its_own_artifact_changes_nothing(tmp_path):
    store, artifact = _store(tmp_path, 3), tmp_path / "a.zip"
    _release(store, "1.0", artifact)
    before, kept = _files(store), artifact.read_bytes()
    rerun = _cli(store, "release", "create", "1.0", "--output", artifact.as_uri())
    assert "current already" in rerun.output
    assert _files(store) == before and artifact.read_bytes() == kept


def test_restored_archive_names_its_own_release_current(tmp_path):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / "one.zip")
    _release(store, "2.0", tmp_path / "two.zip")
    assert _current(store) == "2.0"
    restored = tmp_path / "restored.zarr"
    restore = ("archive", "restore", "--archive", (tmp_path / "two.zip").as_uri())
    _cli(restored, *restore, "--yes-i-really-mean-it")
    pointer = json.loads((restored / _RELEASES / "refs/current.json").read_text())
    assert pointer["version"] == "2.0"
    assert _current(restored) == "2.0"


def test_verify_older_release_passes_after_a_newer_release(tmp_path):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / "one.zip")
    _release(store, "2.0", tmp_path / "two.zip")
    assert _current(store) == "2.0"
    older = json.loads(_cli(store, "release", "verify", "1.0", "-f", "json", exit_code=0).stdout)
    assert (older["version"], older["holds"]) == ("1.0", True)
    objects = older["objects"]  # the artifact is present, and no key changed, was lost or added
    assert (objects["holds"], objects["archive"]) == (True, "present")
    assert not {"changed_keys", "added_keys", "lost_keys"} & objects.keys()


_DIFF_KEYS = {
    "before",
    "after",
    "metadata",
    "metadata_revisions",
    "extent",
    "objects",
    "objects_not_compared",
}
_NO_METADATA_DIFF = {"added": [], "removed": [], "changed": [], "nodes": [], "unparsed": []}


def _diff(store: Path, *versions: str) -> dict[str, Any]:
    return _json(store, "release", "diff", *versions)


def _state(root: Path) -> dict[str, bytes | None]:
    """Every path below `root`, a directory as None: the whole tree, not only its files."""
    paths = sorted(root.rglob("*"))
    return {p.relative_to(root).as_posix(): p.read_bytes() if p.is_file() else None for p in paths}


def _payload(keys: list[str]) -> list[str]:
    return [k for k in keys if not k.startswith(".firecube/")]


def _move_on(store: Path) -> None:
    """After a release: an ingest, a metadata revision and a hand edit that grows `temp` to 6 rows."""
    (store.parent / "empty").mkdir()
    opts = ["--write-mode", "direct", "--input-data", (store.parent / "empty").as_uri()]
    opts += ["--product-name", "p.zarr", "--option", "allow_empty_source=true"]
    _cli(store, "ingest", "cli_test_plugin", *opts)
    _cli(store, "zarr", "metadata", "apply", "cli-test:retitle")
    doc = store / "temp/zarr.json"
    doc.write_text(json.dumps({**json.loads(doc.read_text()), "shape": [6, 3]}))


def test_release_diff_against_the_live_cube_reports_revisions_and_extent_and_writes_nothing(
    tmp_path,
):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / "a")
    _move_on(store)
    before = _state(store)
    data, table = _diff(store, "1.0"), _cli(store, "release", "diff", "1.0").output
    assert _state(store) == before  # no snapshot, run, claim guard or directory appeared
    assert data.keys() == _DIFF_KEYS and (data["before"], data["after"]) == ("1.0", None)
    revisions = data["metadata_revisions"]
    assert [r["id"] for r in revisions["added"]] == ["cli-test:retitle"]
    assert revisions["removed"] == []
    assert data["extent"] == [{"path": "temp", "before": [4, 3], "after": [6, 3]}]
    assert {n["path"] for n in data["metadata"]["nodes"]} >= {"", "temp"}
    assert (data["objects"], data["objects_not_compared"]) == (
        None,
        "the live cube has no inventory",
    )
    assert "Compared: the live cube" in table and "+ cli-test:retitle" in table
    assert "temp: (4, 3) -> (6, 3)" in table
    assert "not compared: the live cube has no inventory" in table


def test_release_diff_of_two_releases_reports_objects_and_swapped_arguments_reverse_it(tmp_path):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / "one")
    _move_on(store)
    (store / "temp/c/0/0").unlink()
    (store / "temp/c/1").mkdir()
    (store / "temp/c/1/0").write_bytes(b"new chunk")
    _release(store, "2.0", tmp_path / "two")
    before = _state(store)
    forward, backward = _diff(store, "1.0", "2.0"), _diff(store, "2.0", "1.0")
    assert (forward["before"], forward["after"]) == ("1.0", "2.0")
    assert (backward["before"], backward["after"]) == ("2.0", "1.0")
    assert forward["objects_not_compared"] is None and backward["objects_not_compared"] is None
    assert [r["id"] for r in forward["metadata_revisions"]["added"]] == ["cli-test:retitle"]
    assert backward["metadata_revisions"]["added"] == []
    assert [r["id"] for r in backward["metadata_revisions"]["removed"]] == ["cli-test:retitle"]
    assert forward["extent"] == [{"path": "temp", "before": [4, 3], "after": [6, 3]}]
    assert backward["extent"] == [{"path": "temp", "before": [6, 3], "after": [4, 3]}]
    objects = forward["objects"]
    assert _payload(objects["added"]) == ["temp/c/1/0"]
    assert _payload(objects["removed"]) == ["temp/c/0/0"]
    assert {"temp/zarr.json", "zarr.json"} <= set(objects["changed"])
    assert _payload(backward["objects"]["added"]) == ["temp/c/0/0"]
    assert _payload(backward["objects"]["removed"]) == ["temp/c/1/0"]
    assert "Compared: release 2.0" in _cli(store, "release", "diff", "1.0", "2.0").output
    assert _state(store) == before


def test_release_diff_of_the_newest_release_against_an_unchanged_cube_is_empty(tmp_path, subtests):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / "one")
    _release(store, "2.0", tmp_path / "two")
    before = _state(store)
    for versions in (("2.0",), ("2.0", "2.0")):
        data = _diff(store, *versions)
        with subtests.test(msg=" ".join(versions)):
            assert {k: data["metadata"][k] for k in _NO_METADATA_DIFF} == _NO_METADATA_DIFF
            revisions = data["metadata_revisions"]
            assert revisions == {"added": [], "removed": []} and data["extent"] == []
            assert data["objects"] == (
                None if len(versions) == 1 else {"added": [], "removed": [], "changed": []}
            )
    table = _cli(store, "release", "diff", "2.0", "2.0").output
    assert "  none" in table and "  no array changed shape" in table and "no differences" in table
    assert _state(store) == before


@pytest.mark.parametrize(
    "versions",
    [("missing",), ("1.0", "missing"), ("missing", "1.0")],
    ids=["one", "second", "first"],
)
def test_release_diff_of_an_unknown_version_exits_1_and_writes_nothing(tmp_path, versions):
    store = _store(tmp_path, 3)
    _release(store, "1.0", tmp_path / "one")
    before = _state(store)
    out = _cli(store, "release", "diff", *versions, exit_code=1).output
    assert "has no release 'missing'" in out and _state(store) == before


@pytest.mark.parametrize("version", ["1.0", "missing"], ids=["copied", "unknown"])
def test_release_export_refuses_a_copied_release_naming_its_artifact_and_an_unknown_version(
    tmp_path, version
):
    store, artifact, out = _store(tmp_path, 3), tmp_path / "a.zip", tmp_path / "out"
    _release(store, "1.0", artifact)
    before = _state(store)
    refused = _cli(store, "release", "export", version, "--output", out.as_uri(), exit_code=1)
    assert ("has no release 'missing'" if version == "missing" else artifact.as_uri()) in (
        refused.output
    )
    assert _state(store) == before and not out.exists()


@pytest.mark.parametrize("name", ["a.zip", "a"], ids=["zip", "store"])
def test_open_release_store_refuses_a_copied_release_with_its_version_kind_and_artifact(
    tmp_path, name
):
    store, artifact = _store(tmp_path, 3), tmp_path / name
    _release(store, "1.0", artifact)
    with (
        open_product(store.as_uri(), format="zarr") as product,
        pytest.raises(ReleaseNotPinnedError) as refused,
    ):
        product.release.open_store("1.0")
    error = refused.value
    assert (error.version, error.kind, error.artifact) == ("1.0", "copied", artifact.as_uri())


def test_open_release_store_of_an_unknown_version_raises_release_not_found_with_the_version(
    tmp_path,
):
    store = _store(tmp_path, 3)
    with (
        open_product(store.as_uri(), format="zarr") as product,
        pytest.raises(ReleaseNotFoundError) as missing,
    ):
        product.release.open_store("nope")
    assert missing.value.version == "nope"


def test_object_verification_keeps_its_positional_order_before_the_new_key_lists():
    check = ObjectVerification(
        "v", "s3-versions", None, "unchanged", "unchanged", "intact", 0, (), "all", 8
    )
    assert (check.checked, check.checked_count) == ("all", 8)
    assert (check.changed_keys, check.added_keys) == ((), ())


_BUCKET = "retain-bucket"
_ROOT = b'{"zarr_format":3,"node_type":"group","attributes":{}}'
_S3 = pytest.mark.s3


@pytest.fixture(scope="module")
def moto_endpoint() -> Iterator[str]:
    from moto.server import ThreadedMotoServer  # S3 lane only: the default lane needs no moto

    server = ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    try:
        yield f"http://{host}:{port}"
    finally:
        server.stop()


@pytest.fixture
def s3_client(moto_endpoint: str) -> Iterator[Any]:
    """An unversioned bucket; teardown deletes every version and delete marker first."""
    import boto3
    import s3fs

    keys = {"aws_access_key_id": "testing", "aws_secret_access_key": "testing"}
    client = boto3.client("s3", endpoint_url=moto_endpoint, region_name="us-east-1", **keys)
    # An s3fs instance outlives a test with its listing cache, and the bucket is recreated under
    # the same name: a manifest id that is equal in every test would be listed from the last one.
    s3fs.S3FileSystem.clear_instance_cache()
    client.create_bucket(Bucket=_BUCKET)
    try:
        yield client
    finally:  # moto cannot drop a suspended bucket's delete markers, so re-enable versioning
        client.put_bucket_versioning(Bucket=_BUCKET, VersioningConfiguration={"Status": "Enabled"})
        resource: Any = boto3.resource("s3", endpoint_url=moto_endpoint, **keys)
        resource.Bucket(_BUCKET).object_versions.delete()
        client.delete_bucket(Bucket=_BUCKET)
        s3fs.S3FileSystem.clear_instance_cache()


@pytest.fixture
def versioned(s3_client: Any) -> Any:
    s3_client.put_bucket_versioning(Bucket=_BUCKET, VersioningConfiguration={"Status": "Enabled"})
    return s3_client


def _s3_cli(client: Any, *args: str, exit_code: int = 0):
    target = ["--target", f"s3://{_BUCKET}/p.zarr"]
    if args[:1] == ("adopt",):
        target += ["--product-name", "p.zarr"]
    env = s3_env(
        client.meta.endpoint_url, access_key="testing", secret_key="testing", region="us-east-1"
    )
    confirm = ["--yes-i-really-mean-it"] if _needs_confirmation(args) else []
    out = CliRunner().invoke(cli, [*args, *target, *confirm], env=env)
    assert out.exit_code == exit_code, out.output
    return out


def _put(client: Any, key: str, body: bytes = b"x") -> str:
    return client.put_object(Bucket=_BUCKET, Key=f"p.zarr/{key}", Body=body)["VersionId"]


def _adopted(client: Any) -> None:
    client.put_object(Bucket=_BUCKET, Key="p.zarr/zarr.json", Body=_ROOT)
    _s3_cli(client, "adopt")


def _tree(client: Any) -> set[tuple[str, str, bool]]:
    """Every (key, version id, is delete marker) of the bucket, read with boto3."""
    pages = client.get_paginator("list_object_versions").paginate(Bucket=_BUCKET)
    return {
        (e["Key"], e["VersionId"], kind == "DeleteMarkers")
        for page in pages
        for kind in ("Versions", "DeleteMarkers")
        for e in page.get(kind, [])
    }


_TMP = ".firecube-publish-0123456789abcdef.tmp"  # a literal publication-temporary key name


def _latest(client: Any) -> dict[str, tuple[str, bool]]:
    """(version id, is delete marker) of the latest entry of every key under the product."""
    pages = client.get_paginator("list_object_versions").paginate(Bucket=_BUCKET, Prefix="p.zarr/")
    return {
        e["Key"].removeprefix("p.zarr/"): (e["VersionId"], kind == "DeleteMarkers")
        for page in pages
        for kind in ("Versions", "DeleteMarkers")
        for e in page.get(kind, [])
        if e["IsLatest"]
    }


@pytest.fixture
def retained(versioned: Any, monkeypatch) -> tuple[dict[str, tuple[str, bool]], str]:
    """The expected inventory (read with boto3 as `write_inventory` is entered, exclusions written
    out) and a superseded id; listing pages of 4. Two literal publication-temporary keys sit in
    the bucket."""
    monkeypatch.setattr(fsspec_backend, "LIST_VERSIONS_PAGE_SIZE", 4)
    cut: dict[str, tuple[str, bool]] = {}
    real, acquire, runs = (
        ChunkManager.write_inventory,
        ChunkManager.acquire_claim,
        [],
    )

    def spy_acquire(self: ChunkManager, *args: Any, **kwargs: Any) -> Any:
        # the release run whose own records the inventory leaves out
        runs.extend(o for o in [kwargs["owner_id"]] if o.startswith("release-"))
        return acquire(self, *args, **kwargs)

    def spy(self: ChunkManager, product: str, inventory: Any) -> str:
        own = f".firecube/runs/{runs[0]}/"
        marker = f".firecube/attempts/{runs[0]}~"  # its terminal record removes it
        cut.update(
            {
                k: v
                for k, v in _latest(versioned).items()
                if not k.startswith((".firecube/claims/", own, marker)) and not k.endswith(_TMP)
            }
        )
        return real(self, product, inventory)

    monkeypatch.setattr(ChunkManager, "acquire_claim", spy_acquire)
    monkeypatch.setattr(ChunkManager, "write_inventory", spy)
    _adopted(versioned)
    superseded = _put(versioned, "c/0", b"one")
    _put(versioned, "c/0", b"two")
    _put(versioned, "c/1", b"soon gone")
    versioned.delete_object(Bucket=_BUCKET, Key="p.zarr/c/1")
    _put(versioned, "c/2", b"three")
    _put(versioned, _TMP)
    _put(versioned, f"c/{_TMP}")
    _s3_cli(versioned, "release", "create", "1.0", "--retain-versions")
    monkeypatch.setattr(ChunkManager, "write_inventory", real)
    prefix = f".firecube/attempts/{runs[0]}~"
    left = [gone for key, (_, gone) in _latest(versioned).items() if key.startswith(prefix)]
    assert all(left), "the release run left its own marker live"
    return cut, superseded


@pytest.fixture
def head_calls(monkeypatch) -> tuple[list[tuple[str, str]], set[str]]:
    """Every (key, VersionId) HEAD sent by the real aiobotocore client; keys in the set fail as a
    dead socket (EndpointConnectionError). Request it after `retained`: creation HEADs too."""
    from aiobotocore.client import AioBaseClient
    from botocore.exceptions import EndpointConnectionError

    calls: list[tuple[str, str]] = []
    failing: set[str] = set()
    real = AioBaseClient._make_api_call

    async def make_api_call(self: Any, operation: str, params: dict[str, Any]) -> Any:
        if operation == "HeadObject" and "VersionId" in params:
            calls.append((params["Key"], params["VersionId"]))
            if params["Key"] in failing:
                raise EndpointConnectionError(endpoint_url="http://unreachable")
        return await real(self, operation, params)

    monkeypatch.setattr(AioBaseClient, "_make_api_call", make_api_call)
    return calls, failing


@_S3
def test_retain_versions_records_the_latest_version_of_each_key_and_a_deleted_key_as_marker(
    versioned, retained
):
    cut, superseded = retained
    release = json.loads(_s3_cli(versioned, "release", "show", "-f", "json").stdout)
    assert (release["kind"], release["artifact"]) == ("pinned", None)
    key = f"p.zarr/.firecube/releases/inventories/{release['inventory']}.json"
    objects = json.loads(versioned.get_object(Bucket=_BUCKET, Key=key)["Body"].read())["objects"]
    recorded = {o["key"]: (o["version_id"], bool(o.get("delete_marker"))) for o in objects}
    # `cut` is the bucket's latest entry of every key, read with boto3 as the inventory was handed
    # to `write_inventory`, minus claims and publication temporaries. The whole mapping is compared.
    assert recorded == cut
    assert {".firecube/metadata/refs/latest.json", "zarr.json"} <= cut.keys()
    assert any(k.startswith(".firecube/runs/adopt-") for k in cut)
    assert superseded not in {vid for vid, _ in recorded.values()}


@_S3
def test_verify_reports_every_retained_version_intact_and_all_checked(versioned, retained):
    out = _s3_cli(versioned, "release", "verify").output
    assert {"versioning: unchanged", "inventory: intact", "checked: all"} <= set(out.splitlines())


@_S3
def test_verify_reports_a_deleted_retained_version_as_lost_and_exits_1(versioned, retained):
    versioned.delete_object(Bucket=_BUCKET, Key="p.zarr/c/2", VersionId=retained[0]["c/2"][0])
    out = _s3_cli(versioned, "release", "verify", exit_code=1).output
    assert {"inventory: lost 1", "  lost: c/2"} <= set(out.splitlines())


@_S3
def test_verify_reports_a_transport_failure_as_lost_and_still_checks_every_other_version(
    versioned, retained, head_calls
):
    calls, failing = head_calls
    failing.add("p.zarr/c/0")
    out = _s3_cli(versioned, "release", "verify", exit_code=1).output
    assert {"inventory: lost 1", "  lost: c/0"} <= set(out.splitlines())
    listed = {(f"p.zarr/{k}", vid) for k, (vid, marker) in retained[0].items() if not marker}
    assert len(listed) > 3 and listed <= set(calls)


@_S3
def test_verify_reports_suspended_bucket_versioning_as_versioning_changed(versioned, retained):
    versioned.put_bucket_versioning(Bucket=_BUCKET, VersioningConfiguration={"Status": "Suspended"})
    assert "versioning: changed" in _s3_cli(versioned, "release", "verify", exit_code=1).output


def _verify_a_changed_inventory(client: Any, monkeypatch, change: Any) -> str:
    """The output of `release verify` (exit 1) when the release read names an inventory `change` made.

    A verify with no version reads the current release, one with a version reads that record,
    so both reads are patched.
    """
    real_read, real_current = ChunkManager.read_release, ChunkManager.current_release

    def tampered(self: ChunkManager, product: str, release: Any) -> Any:
        inventory = self.read_inventory(product, release.inventory)
        objects = tuple(change(o) for o in inventory.objects)
        stored = self.write_inventory(product, dataclasses.replace(inventory, objects=objects))
        return dataclasses.replace(release, inventory=stored)

    def read_changed(self: ChunkManager, product: str, version: str) -> Any:
        return tampered(self, product, real_read(self, product, version))

    def current_changed(self: ChunkManager, product: str) -> Any:
        release = real_current(self, product)
        return None if release is None else tampered(self, product, release)

    monkeypatch.setattr(ChunkManager, "read_release", read_changed)
    monkeypatch.setattr(ChunkManager, "current_release", current_changed)
    return _s3_cli(client, "release", "verify", exit_code=1).output


@_S3
def test_verify_reports_a_version_whose_stored_size_differs_from_the_inventory_as_lost(
    versioned, retained, monkeypatch
):
    out = _verify_a_changed_inventory(
        versioned,
        monkeypatch,
        lambda o: dataclasses.replace(o, size=o.size + 7) if o.key == "c/0" else o,
    )
    assert {"inventory: lost 1", "  lost: c/0"} <= set(out.splitlines())


@_S3
def test_verify_reports_an_entry_pointing_at_a_delete_marker_version_as_lost(
    versioned, retained, monkeypatch
):
    assert retained[0]["c/1"][1]  # the version the inventory entry names is a delete marker
    out = _verify_a_changed_inventory(
        versioned,
        monkeypatch,
        lambda o: dataclasses.replace(o, delete_marker=False, size=0) if o.key == "c/1" else o,
    )
    assert {"inventory: lost 1", "  lost: c/1"} <= set(out.splitlines())


@_S3
def test_verify_reports_a_lifecycle_rule_that_expires_no_noncurrent_version_as_unchanged(
    versioned, retained
):
    versioned.put_bucket_lifecycle_configuration(
        Bucket=_BUCKET,
        LifecycleConfiguration={
            "Rules": [
                {
                    "ID": "later",
                    "Status": "Enabled",
                    "Filter": {"Prefix": "elsewhere/"},
                    "Expiration": {"Days": 30},
                }
            ]
        },
    )
    out = _s3_cli(versioned, "release", "verify").output
    assert "lifecycle: unchanged" in out.splitlines()


@_S3
def test_verify_reports_a_lifecycle_rule_that_expires_noncurrent_versions_of_the_product_as_changed(
    versioned, retained
):
    rule = {"ID": "late", "Status": "Enabled", "Filter": {"Prefix": "p.zarr/"}, **_EXPIRY}
    versioned.put_bucket_lifecycle_configuration(
        Bucket=_BUCKET, LifecycleConfiguration={"Rules": [rule]}
    )
    out = _s3_cli(versioned, "release", "verify", exit_code=1).output
    assert "lifecycle: changed" in out.splitlines()


@_S3
def test_rerun_of_a_pinned_release_succeeds_after_a_lifecycle_rule_that_expires_nothing(
    versioned, monkeypatch
):
    _adopted(versioned)
    args = ("release", "create", "1.0", "--retain-versions")
    monkeypatch.setattr(ChunkManager, "publish_current_release", Mock(side_effect=RuntimeError))
    _s3_cli(versioned, *args, exit_code=70)
    monkeypatch.undo()  # the record of 1.0 is stored and pins its versions, its ref is not published
    versioned.put_bucket_lifecycle_configuration(
        Bucket=_BUCKET,
        LifecycleConfiguration={
            "Rules": [
                {
                    "ID": "abort-uploads",
                    "Status": "Enabled",
                    "Filter": {"Prefix": "elsewhere/"},
                    "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7},
                }
            ]
        },
    )
    _s3_cli(versioned, *args)
    shown = json.loads(_s3_cli(versioned, "release", "show", "-f", "json").stdout)
    assert shown["version"] == "1.0"


@_S3
@pytest.mark.parametrize("change", ["expiring-rule", "versioning-suspended", "lifecycle-denied"])
def test_pinned_check_that_refuses_under_the_claim_leaves_no_snapshot_and_no_run(
    versioned, monkeypatch, change
):
    _adopted(versioned)
    denied: list[bool] = []
    real_acquire = ChunkManager.acquire_claim
    real_call = FsspecFilesystem._call_s3_api

    def acquire(self: ChunkManager, *a: Any, **k: Any) -> Any:
        if change == "expiring-rule":  # the bucket changes after the pre-claim check passed
            rule = {"ID": "late", "Status": "Enabled", "Filter": {"Prefix": ""}, **_EXPIRY}
            config = {"Rules": [rule]}
            versioned.put_bucket_lifecycle_configuration(
                Bucket=_BUCKET, LifecycleConfiguration=config
            )
        elif change == "versioning-suspended":
            status = {"Status": "Suspended"}
            versioned.put_bucket_versioning(Bucket=_BUCKET, VersioningConfiguration=status)
        else:
            denied.append(True)
        return real_acquire(self, *a, **k)

    def call(self: FsspecFilesystem, method: str, **params: Any) -> dict[str, Any]:
        if denied and method == "get_bucket_lifecycle_configuration":
            raise PermissionError("Access Denied")
        return real_call(self, method, **params)

    monkeypatch.setattr(ChunkManager, "acquire_claim", acquire)
    monkeypatch.setattr(FsspecFilesystem, "_call_s3_api", call)
    before = {key for key, _, _ in _tree(versioned)}
    _s3_cli(versioned, "release", "create", "1.0", "--retain-versions", exit_code=1)
    added = {key for key, _, _ in _tree(versioned)} - before
    leftovers = [k for k in added if not k.startswith("p.zarr/.firecube/claims/")]
    assert not [k for k in leftovers if "/runs/release-" in k or "/metadata/" in k], leftovers


def test_release_whose_completion_record_fails_exits_70_with_a_failed_run_and_a_current_release(
    tmp_path, monkeypatch
):
    store = _store(tmp_path, 3)
    args = ("release", "create", "1.0", "--output", (tmp_path / "a").as_uri())
    with monkeypatch.context() as broken:
        broken.setattr(ChunkManager, "record_maintenance_completed", Mock(side_effect=OSError))
        out = _cli(store, *args, exit_code=70).output  # the release is made current first
    assert "Error: OSError" in out
    assert list(_release_runs(store).values()) == ["failed"]  # the run is not left started
    assert not [p for p in (store / ".firecube" / "claims").iterdir() if p.name != GUARD_FILE_NAME]
    assert _current(store) == "1.0"
    assert "current already" in _cli(store, *args).output  # the rerun finds it done


@_S3
def test_verify_sample_checks_the_number_of_versions_asked_for(versioned, retained, head_calls):
    out = _s3_cli(versioned, "release", "verify", "--sample", "1").output
    assert {"inventory: intact", "checked: sample 1"} <= set(out.splitlines())
    assert len(head_calls[0]) == 1  # one HEAD, not the whole inventory


@_S3
@pytest.mark.parametrize(
    ("case", "text", "exit_code"),
    [
        ("unversioned", "has versioning absent", 1),
        ("suspended", "has versioning suspended", 1),
        ("null-version", "version id", 1),
        ("obstore", "fsspec", 1),
        ("output", "exactly one of --output and --retain-versions", 2),
    ],
)
def test_retain_versions_refusal_leaves_every_version_and_marker_untouched(
    s3_client, tmp_path, case, text, exit_code
):
    on = {"Bucket": _BUCKET, "VersioningConfiguration": {"Status": "Enabled"}}
    if case == "null-version":
        _adopted(s3_client)  # written before versioning is enabled: version id "null"
    if case != "unversioned":
        s3_client.put_bucket_versioning(**on)
    if case != "null-version":
        _adopted(s3_client)
    if case == "suspended":
        s3_client.put_bucket_versioning(
            Bucket=_BUCKET, VersioningConfiguration={"Status": "Suspended"}
        )
    flags = {"obstore": ["--storage-driver", "obstore"], "output": ["--output", "file:///a.zip"]}
    before = _tree(s3_client)
    out = _s3_cli(
        s3_client,
        "release",
        "create",
        "1.0",
        "--retain-versions",
        *flags.get(case, []),
        exit_code=exit_code,
    )
    assert text in out.output
    assert _tree(s3_client) == before


_EXPIRY = {"NoncurrentVersionExpiration": {"NoncurrentDays": 1}}
_TAG = {"Key": "k", "Value": "v"}


@_S3
@pytest.mark.parametrize(
    ("rule", "admitted"),
    [
        ({"Filter": {"Prefix": ""}}, False),
        ({"Filter": {"Prefix": "p.zarr/"}}, False),
        ({"Filter": {"Prefix": "p.zarr/c/"}}, False),
        ({"Filter": {"Tag": _TAG}}, False),
        ({"Filter": {"ObjectSizeGreaterThan": 1}}, False),
        ({"Filter": {"And": {"Prefix": "p.zarr/", "Tags": [_TAG]}}}, False),
        ({"Filter": {"And": {"Prefix": "other/", "Tags": [_TAG]}}}, True),
        ({"Prefix": "p.zarr/"}, False),
        ({"Status": "Disabled", "Filter": {"Prefix": ""}}, True),
        ({"Filter": {"Prefix": "other/"}}, True),
    ],
    ids=[
        "whole-bucket",
        "product-prefix",
        "prefix-inside-product",
        "tag",
        "size",
        "and-prefix",
        "and-disjoint-prefix",
        "legacy-prefix",
        "disabled",
        "disjoint-prefix",
    ],
)
def test_retain_versions_create_refuses_a_lifecycle_expiring_noncurrent_versions_of_the_product(
    versioned, rule, admitted
):
    _adopted(versioned)
    full = {"ID": "expire-noncurrent-rule-7", "Status": "Enabled", **_EXPIRY, **rule}
    versioned.put_bucket_lifecycle_configuration(
        Bucket=_BUCKET, LifecycleConfiguration={"Rules": [full]}
    )
    before = _tree(versioned)
    out = _s3_cli(
        versioned, "release", "create", "1.0", "--retain-versions", exit_code=0 if admitted else 1
    )
    if not admitted:
        assert "expire-noncurrent-rule-7" in out.output  # the rule id, not a generic message
        assert _tree(versioned) == before
        return
    release = json.loads(_s3_cli(versioned, "release", "show", "-f", "json").stdout)
    assert (release["version"], release["kind"]) == ("1.0", "pinned")  # show reads the current ref
    ref = "p.zarr/.firecube/releases/refs/current.json"
    assert versioned.list_objects_v2(Bucket=_BUCKET, Prefix=ref).get("Contents")


@_S3
def test_retain_versions_create_refuses_a_lifecycle_it_cannot_read_naming_the_permission(
    versioned, monkeypatch
):
    _adopted(versioned)
    real = FsspecFilesystem._call_s3_api

    def denied(self: FsspecFilesystem, method: str, **params: Any) -> dict[str, Any]:
        if method == "get_bucket_lifecycle_configuration":
            raise PermissionError("Access Denied")  # what s3fs raises for an AccessDenied reply
        return real(self, method, **params)

    monkeypatch.setattr(FsspecFilesystem, "_call_s3_api", denied)
    before = _tree(versioned)
    out = _s3_cli(versioned, "release", "create", "1.0", "--retain-versions", exit_code=1)
    assert "s3:GetLifecycleConfiguration" in out.output
    assert _tree(versioned) == before


@_S3
def test_verify_of_a_pinned_release_through_obstore_names_no_retain_versions_flag(
    versioned, retained
):
    out = _s3_cli(versioned, "release", "verify", "--storage-driver", "obstore", exit_code=1)
    assert "fsspec" in out.output
    assert "retain-versions" not in out.output.replace("_", "-")


@_S3
def test_rerun_of_a_pinned_release_whose_pinned_version_is_gone_is_refused(versioned, monkeypatch):
    _adopted(versioned)
    _put(versioned, "c/0", b"one")
    lost = _put(versioned, "c/1", b"two")
    args = ("release", "create", "1.0", "--retain-versions")
    monkeypatch.setattr(ChunkManager, "publish_current_release", Mock(side_effect=RuntimeError))
    _s3_cli(versioned, *args, exit_code=70)
    monkeypatch.undo()  # the record of 1.0 is stored and pins c/1, its ref is not published
    ref = "p.zarr/.firecube/releases/refs/current.json"
    versioned.delete_object(Bucket=_BUCKET, Key="p.zarr/c/1", VersionId=lost)

    _s3_cli(versioned, *args, exit_code=1)

    assert "Contents" not in versioned.list_objects_v2(Bucket=_BUCKET, Prefix=ref)  # not current


@pytest.fixture
def s3_cube(s3_client: Any, tmp_path: Path) -> Path:
    """The local cube `_store` writes, uploaded to `p.zarr/` of the bucket and adopted there."""
    store = _upload_cube(s3_client, tmp_path)
    _s3_cli(s3_client, "adopt")
    return store


def _upload_cube(client: Any, base: Path) -> Path:
    """Write the local cube `_store` makes, unadopted, and upload it to `p.zarr/` of the bucket."""
    store = _store(base, 3, adopt=False)
    for path in _file_list(store):
        key = f"p.zarr/{path.relative_to(store).as_posix()}"
        client.put_object(Bucket=_BUCKET, Key=key, Body=path.read_bytes())
    return store


def _s3_objects(client: Any, prefix: str, bucket: str = _BUCKET) -> dict[str, bytes]:
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    keys = [o["Key"] for page in pages for o in page.get("Contents", [])]
    return {
        k.removeprefix(prefix): client.get_object(Bucket=bucket, Key=k)["Body"].read() for k in keys
    }


@_S3
def test_s3_store_artifact_equals_the_inventory_opens_with_xarray_and_reports_a_hidden_object(
    s3_client, s3_cube
):
    out = _s3_cli(s3_client, "release", "create", "1.0", "--output", f"s3://{_BUCKET}/art/")
    assert "created" in out.output
    cube = _s3_objects(s3_client, "p.zarr/")
    (inventory_name,) = [k for k in cube if k.startswith(f"{_RELEASES}/inventories/")]
    objects = json.loads(cube[inventory_name])["objects"]
    held = {k: _sha(v) for k, v in _s3_objects(s3_client, "art/").items()}
    own = {f"{_RELEASES}/1.0.json", inventory_name, f"{_RELEASES}/refs/current.json"}
    expected = {o["key"]: o["digest"] for o in objects}
    assert {k: v for k, v in held.items() if k not in own} == expected
    assert own <= held.keys()
    options = {"endpoint_url": s3_client.meta.endpoint_url, "key": "testing", "secret": "testing"}
    with xr.open_zarr(f"s3://{_BUCKET}/art", consolidated=False, storage_options=options) as ds:
        np.testing.assert_array_equal(ds["temp"].values, np.arange(12.0).reshape(4, 3))
    assert "artifact: intact" in _s3_cli(s3_client, "release", "verify").output
    s3_client.put_object(Bucket=_BUCKET, Key=f"art/{_TMP}", Body=b"x")  # hidden from the listing
    out = _s3_cli(s3_client, "release", "verify", exit_code=1).output
    assert f"  added: {_TMP}" in out


@_S3
def test_s3_document_write_that_fails_keeps_a_foreign_ref_and_removes_the_copied_payload(
    s3_client, s3_cube, monkeypatch
):
    import firecube.maintenance.archive.artifact as artifact_module

    ref = ".firecube/releases/refs/current.json"

    def create_document(target: Any, uri: Any, data: bytes) -> None:
        s3_client.put_object(Bucket=_BUCKET, Key=f"art/{ref}", Body=b"foreign")
        raise OSError("injected document failure")

    monkeypatch.setattr(artifact_module, "_create_document", create_document)
    out = _s3_cli(
        s3_client, "release", "create", "1.0", "--output", f"s3://{_BUCKET}/art/", exit_code=1
    )
    monkeypatch.undo()
    assert "injected document failure" in out.output
    assert _s3_objects(s3_client, "art/") == {ref: b"foreign"}
    cube = _s3_objects(s3_client, "p.zarr/")
    assert f"{_RELEASES}/1.0.json" not in cube and ref not in cube


@pytest.fixture
def versioned_fs(versioned: Any) -> Any:
    """The fsspec filesystem on the versioned bucket and the URI of `p.zarr/c/0`."""
    from firecube.core.config import StorageConfig
    from firecube.core.filesystem import create_filesystem
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.storage.binding import StorageBinding
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.uri import StorageUri

    uri = StorageUri.parse(f"s3://{_BUCKET}/p.zarr/c/0")
    config = StorageConfig(
        storage_type="s3",
        storage_driver="fsspec",
        endpoint_url=versioned.meta.endpoint_url,
        region="us-east-1",
        access_key="testing",
        secret_key="testing",
    )
    identity = ProductIdentity.from_uri(uri, "zarr", product_name="p.zarr")
    driver = StorageDriverConfig.from_storage_config(config)
    return create_filesystem(StorageBinding(identity=identity, driver=driver)), uri


@_S3
def test_read_version_returns_the_bytes_of_the_version_it_is_asked_for(
    versioned, versioned_fs, subtests
):
    fs, uri = versioned_fs
    ids = {body: _put(versioned, "c/0", body) for body in (b"first", b"second")}
    for body, version_id in ids.items():
        with subtests.test(body=body):
            assert fs.read_version(uri, version_id) == body


@_S3
def test_read_version_range_returns_only_the_asked_bytes_of_that_version(
    versioned, versioned_fs, subtests
):
    fs, uri = versioned_fs
    old = _put(versioned, "c/0", b"0123456789")
    _put(versioned, "c/0", b"abcdefghij")
    windows = {"middle": (2, 5, b"234"), "to-end": (7, None, b"789"), "head": (None, 4, b"0123")}
    for name, (start, end, expected) in windows.items():
        with subtests.test(window=name):
            assert fs.read_version(uri, old, start=start, end=end) == expected
    with subtests.test(window="empty"), pytest.raises(ValueError, match="ends after"):
        fs.read_version(uri, old, start=5, end=5)


@_S3
@pytest.mark.parametrize("case", ["unknown-version", "unknown-key", "bucket-only"])
def test_read_version_refuses_what_names_no_stored_version(versioned, versioned_fs, case):
    fs, uri = versioned_fs
    version_id = _put(versioned, "c/0", b"first")
    target, version_id, error = {
        "unknown-version": (uri, "no-such-version", FileNotFoundError),
        "unknown-key": (uri.join("missing"), version_id, FileNotFoundError),
        "bucket-only": (uri.parse(f"s3://{_BUCKET}"), version_id, ValueError),
    }[case]
    with pytest.raises(error):
        fs.read_version(target, version_id)


@_S3
@pytest.mark.parametrize("answered", ["newer-version", "no-version"])
def test_read_version_refuses_a_store_that_answers_for_another_version(
    versioned, versioned_fs, monkeypatch, answered
):
    from aiobotocore.client import AioBaseClient

    fs, uri = versioned_fs
    asked = _put(versioned, "c/0", b"first")
    newer = _put(versioned, "c/0", b"second")
    real = AioBaseClient._make_api_call

    async def misanswer(self: Any, operation: str, params: dict[str, Any]) -> Any:
        if operation != "GetObject":
            return await real(self, operation, params)
        response = await real(self, operation, {**params, "VersionId": newer})
        if answered == "no-version":
            response.pop("VersionId")
        return response

    monkeypatch.setattr(AioBaseClient, "_make_api_call", misanswer)
    with pytest.raises(OSError, match="answered"):
        fs.read_version(uri, asked)


def _small_blocks(monkeypatch, size: int = 64) -> None:
    for module in (fsspec_backend, obstore_backend):
        monkeypatch.setattr(module, "HASH_BLOCK_BYTES", size)


@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_inventory_built_in_blocks_equals_the_sha256_of_every_file_on_disk(
    tmp_path, monkeypatch, driver
):
    _small_blocks(monkeypatch)
    store = _store(tmp_path, 3)
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, driver=driver), workspace=tmp_path / "ws"
    )
    try:
        got = manager.take_digest_inventory("p.zarr")
    finally:
        manager.close()

    expected = {
        path.relative_to(store).as_posix(): (
            path.stat().st_size,
            "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest(),
        )
        for path in sorted(store.rglob("*"))
        if path.is_file()
        and ".firecube/claims/" not in path.as_posix()
        and path.name != GUARD_FILE_NAME  # the driver hides it and the inventory ignores it
        and path != store / ".firecube/schema.json"  # the inventory skips it
    }
    assert {o.key: (o.size, o.digest) for o in got.objects} == expected


def test_inventory_without_control_plane_hashes_no_firecube_key_yet_refuses_a_duplicate_listing(
    tmp_path, monkeypatch
):
    store = _store(tmp_path, 3)
    root = StorageUri.from_local_path(store)
    read: list[str] = []
    real_hash, real_read, real_open, real_find = (
        FsspecFilesystem.hash_object,
        FsspecFilesystem.read_bytes,
        FsspecFilesystem.open,
        FsspecFilesystem.find,
    )

    def spy(real: Any) -> Any:
        def wrapped(self: Any, uri: StorageUri, *args: Any, **kwargs: Any) -> Any:
            read.append(uri.path)
            return real(self, uri, *args, **kwargs)

        return wrapped

    for name, real in (("hash_object", real_hash), ("read_bytes", real_read), ("open", real_open)):
        monkeypatch.setattr(FsspecFilesystem, name, spy(real))
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, driver="fsspec"), workspace=tmp_path / "ws"
    )
    try:
        got = manager.take_digest_inventory("p.zarr", control_plane=False)

        assert read and not [p for p in read if "/.firecube/" in p]
        assert got.objects and not [o.key for o in got.objects if o.key.startswith(".firecube/")]
        twice = root.join(".firecube/product.json")
        monkeypatch.setattr(
            FsspecFilesystem, "find", lambda self, uri: [*real_find(self, uri), twice]
        )
        with pytest.raises(ManifestError, match="twice"):
            manager.take_digest_inventory("p.zarr", control_plane=False)
    finally:
        manager.close()


@_S3
@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_hash_object_on_s3_matches_sha256_at_every_block_boundary_and_refuses_a_missing_key(
    s3_client, monkeypatch, subtests, driver
):
    from firecube.core.config import StorageConfig
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.storage.binding import StorageBinding
    from firecube.core.storage.driver_config import StorageDriverConfig

    _small_blocks(monkeypatch, 1024)
    config = StorageConfig(
        storage_type="s3",
        storage_driver=driver,
        endpoint_url=s3_client.meta.endpoint_url,
        region="us-east-1",
        access_key="testing",
        secret_key="testing",
        path_style=True,
    )
    uri = StorageUri.parse(f"s3://{_BUCKET}/p.zarr")
    identity = ProductIdentity.from_uri(uri, "zarr", product_name="p.zarr")
    driver_config = StorageDriverConfig.from_storage_config(config)
    fs = create_filesystem(StorageBinding(identity=identity, driver=driver_config))
    for size in (0, 1024, 1025):
        data = (bytes(range(256)) * (size // 256 + 1))[:size]
        s3_client.put_object(Bucket=_BUCKET, Key=f"p.zarr/o{size}", Body=data)
        with subtests.test(size=size):
            got = fs.hash_object(uri.join(f"o{size}"))
            assert got == (size, hashlib.sha256(data).hexdigest())
    with pytest.raises(FileNotFoundError):
        fs.hash_object(uri.join("nope"))


_EXPORT_BUCKET = "export-bucket"
_CHUNK, _BIG, _GONE, _NEW_GROUP = "temp/c/0/0", "temp/c/9/9", "temp/c/8/8", "new/zarr.json"
DESTINATIONS = pytest.mark.parametrize("kind", ["store", "zip", "s3"])


@pytest.fixture
def export_bucket(s3_client: Any) -> Iterator[None]:
    """A second, unversioned bucket for export destinations; emptied and dropped after the test."""
    s3_client.create_bucket(Bucket=_EXPORT_BUCKET)
    try:
        yield
    finally:
        for key in _s3_objects(s3_client, "", _EXPORT_BUCKET):
            s3_client.delete_object(Bucket=_EXPORT_BUCKET, Key=key)
        s3_client.delete_bucket(Bucket=_EXPORT_BUCKET)


@pytest.fixture
def pinned_cube(versioned: Any, tmp_path: Path) -> None:
    """The `_store` cube in `p.zarr/` of the versioned bucket, adopted, with release 1.0 pinned.

    Besides the cube it holds a chunk of 2 MiB and 4 bytes (read in three ranged blocks) and a key
    deleted before the release, which the release records as a delete marker."""
    _upload_cube(versioned, tmp_path)
    _put(versioned, _BIG, bytes(range(256)) * 8192 + b"tail")
    _put(versioned, _GONE, b"soon gone")
    versioned.delete_object(Bucket=_BUCKET, Key=f"p.zarr/{_GONE}")
    _s3_cli(versioned, "adopt")
    _s3_cli(versioned, "release", "create", "1.0", "--retain-versions")


def _pinned_bytes(client: Any, version: str = "1.0") -> dict[str, bytes]:
    """The bytes of every object release `version` pins, read by version id with boto3."""

    def body(key: str, **version_id: str) -> bytes:
        return client.get_object(Bucket=_BUCKET, Key=f"p.zarr/{key}", **version_id)["Body"].read()

    record = json.loads(body(f"{_RELEASES}/{version}.json"))
    inventory = json.loads(body(f"{_RELEASES}/inventories/{record['inventory']}.json"))
    return {
        o["key"]: body(o["key"], VersionId=o["version_id"])
        for o in inventory["objects"]
        if not o.get("delete_marker")
    }


def _diverge(client: Any) -> None:
    """Move the live bucket on from release 1.0: a chunk overwritten, an array deleted, a group added."""
    _put(client, _CHUNK, b"live bytes")
    client.delete_object(Bucket=_BUCKET, Key="p.zarr/temp/zarr.json")
    _put(client, _NEW_GROUP, _ROOT)


def _export(client: Any, kind: str, base: Path, *flags: str, exit_code: int = 0):
    where = {
        "store": (base / "out").as_uri(),
        "zip": (base / "out.zip").as_uri(),
        "s3": f"s3://{_EXPORT_BUCKET}/out/",
    }[kind]
    return _s3_cli(
        client, "release", "export", "1.0", "--output", where, *flags, exit_code=exit_code
    )


def _exported(client: Any, kind: str, base: Path) -> dict[str, bytes]:
    """The objects an export wrote, read back without firecube; a zip's marker entry is left out."""
    if kind == "zip":
        with zipfile.ZipFile(base / "out.zip") as zf:
            names = [n for n in zf.namelist() if n != "firecube-archive.json" and n[-1] != "/"]
            return {n: zf.read(n) for n in names}
    if kind == "store":
        return _files(base / "out")
    return _s3_objects(client, "out/", _EXPORT_BUCKET)


def _s3_product(client: Any):
    from firecube.core.config import StorageConfig
    from firecube.core.storage.driver_config import StorageDriverConfig

    config = StorageConfig(
        storage_type="s3",
        storage_driver="fsspec",
        endpoint_url=client.meta.endpoint_url,
        region="us-east-1",
        access_key="testing",
        secret_key="testing",
        path_style=True,
    )
    driver = StorageDriverConfig.from_storage_config(config)
    return open_product(f"s3://{_BUCKET}/p.zarr", format="zarr", driver=driver)


@_S3
def test_release_diff_of_pinned_releases_reports_a_deleted_key_as_removed_and_a_restored_one_as_added(
    versioned, pinned_cube
):
    def release(version: str) -> None:
        _s3_cli(versioned, "release", "create", version, "--retain-versions")

    def objects(first: str, second: str) -> dict[str, list[str]]:
        diff = json.loads(_s3_cli(versioned, "release", "diff", first, second, "-f", "json").stdout)
        assert diff["objects_not_compared"] is None
        return {kind: _payload(keys) for kind, keys in diff["objects"].items()}

    _put(versioned, _CHUNK, b"edited")
    release("2.0")
    versioned.delete_object(Bucket=_BUCKET, Key=f"p.zarr/{_CHUNK}")
    release("3.0")
    _put(versioned, _CHUNK, b"restored")
    release("4.0")
    before = _tree(versioned)
    assert objects("1.0", "2.0") == {"added": [], "removed": [], "changed": [_CHUNK]}
    assert objects("2.0", "3.0") == {"added": [], "removed": [_CHUNK], "changed": []}
    assert objects("3.0", "4.0") == {"added": [_CHUNK], "removed": [], "changed": []}
    assert objects("4.0", "3.0") == {"added": [], "removed": [_CHUNK], "changed": []}
    assert _tree(versioned) == before  # no version and no delete marker was written


@_S3
def test_release_diff_of_a_pinned_and_a_copied_release_does_not_compare_objects(
    versioned, pinned_cube
):
    _s3_cli(versioned, "release", "create", "2.0", "--output", f"s3://{_BUCKET}/art/")
    before = _tree(versioned)
    diff = json.loads(_s3_cli(versioned, "release", "diff", "1.0", "2.0", "-f", "json").stdout)
    assert diff["objects"] is None
    assert diff["objects_not_compared"] == (
        "the two inventories record different kinds of object identity"
    )
    table = _s3_cli(versioned, "release", "diff", "1.0", "2.0").output
    assert "not compared: the two inventories record different kinds of object identity" in table
    assert _tree(versioned) == before  # no version and no delete marker was written


@_S3
@DESTINATIONS
def test_export_of_a_pinned_release_copies_the_pinned_bytes_and_not_the_live_ones(
    versioned, pinned_cube, export_bucket, tmp_path, kind
):
    pinned = _pinned_bytes(versioned)
    _diverge(versioned)
    record = _s3_objects(versioned, f"p.zarr/{_RELEASES}/1.0.json")[""]
    before = (_tree(versioned), record)
    result = json.loads(_export(versioned, kind, tmp_path, "-f", "json").stdout)
    got = _exported(versioned, kind, tmp_path)
    assert got[_CHUNK] == pinned[_CHUNK] != b"live bytes"
    assert {k: got.get(k) for k in pinned} == pinned  # every pinned object, byte for byte
    inventory = json.loads(record)["inventory"]
    own = {f"{_RELEASES}/1.0.json", f"{_RELEASES}/inventories/{inventory}.json"}
    assert set(got) - set(pinned) == own | {f"{_RELEASES}/refs/current.json"}
    assert _GONE not in got and _NEW_GROUP not in got  # no delete marker, no later key
    assert result["version"] == "1.0" and result["objects"] == len(got)
    assert result["bytes_copied"] == sum(len(v) for v in pinned.values())
    assert before == (  # the release record and the bucket's version listing are as they were
        _tree(versioned),
        _s3_objects(versioned, f"p.zarr/{_RELEASES}/1.0.json")[""],
    )


@_S3
def test_exported_store_opens_with_xarray_and_names_the_release_as_current(
    versioned, pinned_cube, export_bucket, tmp_path
):
    _diverge(versioned)  # the live array document is gone: only the pinned one can be read
    _export(versioned, "store", tmp_path)
    artifact = tmp_path / "out"
    assert _current(artifact) == "1.0"
    with xr.open_zarr(artifact, consolidated=False) as ds:
        np.testing.assert_array_equal(ds["temp"].values, np.arange(12.0).reshape(4, 3))


@_S3
def test_exported_zip_validates_and_restores_with_the_release_as_current(
    versioned, pinned_cube, export_bucket, tmp_path
):
    pinned = _pinned_bytes(versioned)
    _diverge(versioned)
    _export(versioned, "zip", tmp_path)
    archive, restored = (tmp_path / "out.zip").as_uri(), tmp_path / "restored.zarr"
    assert CliRunner().invoke(cli, ["archive", "validate", "--archive", archive]).exit_code == 0
    _cli(restored, "archive", "restore", "--archive", archive, "--yes-i-really-mean-it")
    assert _current(restored) == "1.0"
    assert (restored / _CHUNK).read_bytes() == pinned[_CHUNK]


@_S3
@pytest.mark.parametrize(
    "case",
    [
        "store-holding-a-file",
        "zip-file",
        "symlinked-store-root",
        "dangling-zip-symlink",
        "s3-prefix-holding-an-object",
        "s3-prefix-holding-a-hidden-publication-temporary",
    ],
)
def test_export_refuses_an_existing_destination_and_writes_nothing(
    versioned, pinned_cube, export_bucket, tmp_path, monkeypatch, case
):
    opened_for_writing: list[str] = []
    real_open = FsspecFilesystem.open

    def spy(self: FsspecFilesystem, uri: StorageUri, mode: str = "rb") -> Any:
        if "w" in mode:
            opened_for_writing.append(uri.to_str())
        return real_open(self, uri, mode)

    monkeypatch.setattr(FsspecFilesystem, "open", spy)
    out = tmp_path / ("out.zip" if "zip" in case else "out")
    where = out.as_uri()
    if case == "store-holding-a-file":
        out.mkdir()
        (out / "mine").write_bytes(b"mine")
    elif case == "zip-file":
        out.write_bytes(b"mine")
    elif case == "symlinked-store-root":
        (tmp_path / "real").mkdir()
        out.symlink_to(tmp_path / "real")
    elif case == "dangling-zip-symlink":
        out.symlink_to(tmp_path / "nowhere")
    else:
        key = "out/mine" if case == "s3-prefix-holding-an-object" else f"out/{_PUBLISH_TMP}"
        versioned.put_object(Bucket=_EXPORT_BUCKET, Key=key, Body=b"mine")
        where = f"s3://{_EXPORT_BUCKET}/out/"
    local, cube = _state(tmp_path), _tree(versioned)
    remote = _s3_objects(versioned, "", _EXPORT_BUCKET)
    _s3_cli(versioned, "release", "export", "1.0", "--output", where, exit_code=1)
    assert (_state(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)) == (local, remote)
    assert _tree(versioned) == cube
    assert opened_for_writing == []  # refused before a copy wrote and then removed anything
    if "symlink" in case:
        assert out.is_symlink() and not (tmp_path / "nowhere").exists()


@_S3
def test_export_to_a_remote_zip_exits_2_and_writes_nothing(versioned, pinned_cube, export_bucket):
    before = (_tree(versioned), _s3_objects(versioned, "", _EXPORT_BUCKET))
    zip_uri = f"s3://{_EXPORT_BUCKET}/x.zip"
    _s3_cli(versioned, "release", "export", "1.0", "--output", zip_uri, exit_code=2)
    assert (_tree(versioned), _s3_objects(versioned, "", _EXPORT_BUCKET)) == before


@_S3
@DESTINATIONS
def test_export_with_a_lost_version_fails_naming_the_key_and_removes_only_what_it_wrote(
    versioned, pinned_cube, export_bucket, tmp_path, kind
):
    lost = _latest(versioned)[_CHUNK][0]
    versioned.delete_object(Bucket=_BUCKET, Key=f"p.zarr/{_CHUNK}", VersionId=lost)
    (tmp_path / "keep").mkdir()  # an empty sibling directory of the artifact
    (tmp_path / "full").mkdir()
    (tmp_path / "full" / "mine").write_bytes(b"mine")
    if kind == "store":
        (tmp_path / "out").mkdir()  # an empty destination directory is admitted, and stays
    versioned.put_object(Bucket=_EXPORT_BUCKET, Key="out-sibling/mine", Body=b"mine")
    local, remote = _state(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)
    out = _export(versioned, kind, tmp_path, exit_code=1).output
    assert _CHUNK in out
    assert (_state(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)) == (local, remote)


@_S3
@DESTINATIONS
def test_export_of_an_inventory_that_understates_an_object_size_is_refused_before_a_write(
    versioned, pinned_cube, export_bucket, tmp_path, monkeypatch, kind
):
    opened_for_writing: list[str] = []
    real_open = FsspecFilesystem.open

    def spy(self: FsspecFilesystem, uri: StorageUri, mode: str = "rb") -> Any:
        if "w" in mode:
            opened_for_writing.append(uri.to_str())
        return real_open(self, uri, mode)

    monkeypatch.setattr(FsspecFilesystem, "open", spy)
    real = ChunkManager.read_release

    def understated(self: ChunkManager, product: str, version: str) -> Any:
        release = real(self, product, version)  # the release, naming a stored inventory whose
        inventory = self.read_inventory(product, release.inventory)  # one size is 7 bytes short
        shrunk = tuple(
            dataclasses.replace(o, size=o.size - 7) if o.key == _BIG else o
            for o in inventory.objects
        )
        stored = self.write_inventory(product, dataclasses.replace(inventory, objects=shrunk))
        return dataclasses.replace(release, inventory=stored)

    monkeypatch.setattr(ChunkManager, "read_release", understated)
    local, remote = _state(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)
    assert _BIG in _export(versioned, kind, tmp_path, exit_code=1).output
    assert (_state(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)) == (local, remote)
    assert opened_for_writing  # objects before the short one were copied, then removed
    assert not [uri for uri in opened_for_writing if uri.endswith(f"/{_BIG}")]  # the size was
    # refused by the version's HEAD, before its destination was opened, also in ZIP staging


@_S3
@DESTINATIONS
def test_export_of_an_artifact_corrupted_during_construction_is_refused_and_removed(
    versioned, pinned_cube, export_bucket, tmp_path, monkeypatch, kind
):
    import firecube.maintenance.archive.artifact as artifact_module

    name = "check_zip_artifact" if kind == "zip" else "check_store_artifact"
    real = getattr(artifact_module, name)

    def damage_then_check(target: Any, *args: Any, **kwargs: Any) -> Any:
        if kind == "zip":
            _rewrite_zip(Path(target), _CHUNK)  # one entry of the staged zip gains a byte
        elif kind == "store":
            with (tmp_path / "out" / _CHUNK).open("ab") as damaged:
                damaged.write(b"x")
        else:
            held = _s3_objects(versioned, f"out/{_CHUNK}", _EXPORT_BUCKET)[""]
            versioned.put_object(Bucket=_EXPORT_BUCKET, Key=f"out/{_CHUNK}", Body=held + b"x")
        return real(target, *args, **kwargs)

    monkeypatch.setattr(artifact_module, name, damage_then_check)
    local, remote = _files(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)
    assert _CHUNK in _export(versioned, kind, tmp_path, exit_code=1).output
    monkeypatch.undo()
    # no object is left; a failed store export may leave the empty directories it made
    assert (_files(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)) == (local, remote)
    assert not list(tmp_path.glob("out.zip*"))  # no zip, no export-partial or release-partial


@_S3
@pytest.mark.parametrize(
    ("kind", "variant"),
    [("store", "fails"), ("store", "commits-then-raises"), ("s3", "fails")],
)
def test_export_document_write_that_fails_keeps_a_foreign_ref_and_removes_the_copied_payload(
    versioned, pinned_cube, export_bucket, tmp_path, monkeypatch, kind, variant
):
    import firecube.maintenance.archive.artifact as artifact_module

    ref = f"{_RELEASES}/refs/current.json"
    real, calls = artifact_module._create_document, []

    def create_document(target: Any, uri: Any, data: bytes) -> None:
        calls.append(uri.path)  # the payload is copied; the first document write is this call
        if kind == "store":
            (tmp_path / "out" / ref).parent.mkdir(parents=True, exist_ok=True)
            (tmp_path / "out" / ref).write_bytes(b"foreign")
        else:
            versioned.put_object(Bucket=_EXPORT_BUCKET, Key=f"out/{ref}", Body=b"foreign")
        if variant == "commits-then-raises":
            real(target, uri, data)
        raise OSError("injected document failure")

    monkeypatch.setattr(artifact_module, "_create_document", create_document)
    out = _export(versioned, kind, tmp_path, exit_code=1).output
    monkeypatch.undo()
    left = _exported(versioned, kind, tmp_path)
    assert len(calls) == 1 and left[ref] == b"foreign"
    kept = sorted(set(left) - {ref})  # nothing of the copied payload remains
    if variant == "fails":
        assert kept == [] and "injected document failure" in out
    else:
        assert len(kept) == 1 and f"{kept[0]} at" in out and "is kept" in out


@_S3
@DESTINATIONS
def test_export_interrupted_during_the_copy_leaves_no_artifact(
    versioned, pinned_cube, export_bucket, tmp_path, monkeypatch, kind
):
    real, reads = FsspecFilesystem.read_version, []

    def interrupted(self: FsspecFilesystem, *args: Any, **kwargs: Any) -> bytes:
        reads.append(args[0])
        if len(reads) == 3:
            raise KeyboardInterrupt
        return real(self, *args, **kwargs)

    monkeypatch.setattr(FsspecFilesystem, "read_version", interrupted)
    local, remote = _state(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)
    _export(versioned, kind, tmp_path, exit_code=130)  # the CLI's exit status for an interrupt
    monkeypatch.undo()
    assert len(reads) == 3  # the interruption came after two objects were written
    assert (_state(tmp_path), _s3_objects(versioned, "", _EXPORT_BUCKET)) == (local, remote)


@_S3
def test_open_release_store_reads_the_pinned_bytes_and_refuses_a_write(versioned, pinned_cube):
    from zarr.core.buffer import default_buffer_prototype
    from zarr.core.sync import sync

    pinned, proto = _pinned_bytes(versioned), default_buffer_prototype()
    _diverge(versioned)
    cube = _tree(versioned)
    with _s3_product(versioned) as product:
        store = product.release.open_store("1.0")

        async def many() -> dict[str, bytes]:
            requests = [(_CHUNK, proto, None), (_BIG, proto, None), (_NEW_GROUP, proto, None)]
            return {k: v.to_bytes() async for k, v in store._get_many(requests) if v is not None}

        one = sync(store.get(_CHUNK, proto))
        assert one is not None and one.to_bytes() == pinned[_CHUNK] != b"live bytes"
        assert sync(many()) == {_CHUNK: pinned[_CHUNK], _BIG: pinned[_BIG]}  # a later key is absent
        assert sync(store.get(_NEW_GROUP, proto)) is None
        with pytest.raises(PermissionError, match="the pinned source store is read-only"):
            sync(store.set(_CHUNK, proto.buffer.from_bytes(b"x")))
        with pytest.raises(PermissionError, match="the pinned source store is read-only"):
            sync(store.delete(_CHUNK))
    assert _tree(versioned) == cube


@_S3
def test_open_release_store_lists_the_releases_keys_not_the_live_cubes(versioned, pinned_cube):
    import zarr
    from zarr.core.sync import sync

    keys = sorted(k for k in _pinned_bytes(versioned) if not k.startswith(".firecube/"))
    _diverge(versioned)  # the live cube lost `temp/zarr.json` and gained `new/`
    with _s3_product(versioned) as product:
        store = product.release.open_store("1.0")

        async def listed() -> tuple[list[str], list[str], list[str], tuple[bool, bool]]:
            return (
                sorted([k async for k in store.list()]),
                sorted([k async for k in store.list_prefix("temp/")]),
                sorted([k async for k in store.list_dir("")]),
                (await store.is_empty("temp/"), await store.is_empty("new/")),
            )

        every, under_temp, top, (temp_empty, new_empty) = sync(listed())
        group = zarr.open_group(store, mode="r", use_consolidated=False)
        assert list(group.array_keys()) == ["temp"]
    assert every == keys and _NEW_GROUP not in every
    assert under_temp == [k for k in keys if k.startswith("temp/")] and "temp/zarr.json" in keys
    assert top == ["temp", "zarr.json"]
    assert (temp_empty, new_empty) == (False, True)

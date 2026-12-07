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

"""``firecube zarr metadata`` and ``firecube adopt`` on real Zarr v2 and v3 stores written by xarray.

The module of the Zarr metadata revision commands. The revisions come from the
``cli_test_plugin`` fixture module, registered under ``firecube.zarr.metadata.revisions``.
"""

from __future__ import annotations

import dataclasses
import importlib.metadata
import json
import logging
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import cli_test_plugin
import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner
from numcodecs import Blosc, Zstd

import firecube._api.zarr as product_zarr
import firecube.maintenance.zarr.metadata.adopt as adopt_module
import firecube.maintenance.zarr.metadata.run as run_module
from firecube import open_product
from firecube.cli.main import cli
from firecube.core.config import StorageConfig
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane._wal_reader import WalReader
from firecube.core.controlplane.claims import ClaimHandle
from firecube.core.controlplane.types import (
    MAINTENANCE_OP_SCRUB,
    MAINTENANCE_OP_SNAPSHOT_RESTORE,
    exclusive_maintenance_domain,
)
from firecube.core.errors import (
    ConfigurationError,
    ProductLabelConflictError,
    ProductLabelMismatchError,
    ProductLabelMissingError,
)
from firecube.core.filesystem.conditional import GUARD_FILE_NAME
from firecube.core.product.open import open_product as open_core
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.session import StorageSession
from firecube.core.zarr.guard import metadata_authority
from firecube.core.zarr.strict_compare import strict_compare_zarr_stores
from firecube.maintenance.zarr.metadata.revision_history import value_digest
from tests.helpers.cli_hints import run_hint
from tests.helpers.kill import KILLED, run_command
from tests.helpers.maintenance import hold_exclusive_maintenance
from tests.helpers.storage import make_test_binding, make_test_session
from tests.integration._staged_helpers import s3_env

pytestmark = [pytest.mark.integration, pytest.mark.contract]

RETITLE = "cli-test:retitle"
CONFIRM = ["--yes-i-really-mean-it"]
# A store write, as the kill harness names it.
PUBLISH = "firecube.core.zarr.guard.metadata_authority:publish_raw"
SET_ATTR = "cli-test:set-attr"
RETITLE_KEYS = {("", "institution"), ("", "title"), ("temp", "long_name")}  # what RETITLE changes
DOCUMENT_NAMES = {".zarray", ".zattrs", ".zgroup", ".zmetadata", "zarr.json"}
FORMATS = pytest.mark.parametrize("fmt", [2, 3], ids=["v2", "v3"])
BOTH_ALLOWS = ("--allow", "interpretation", "--allow", "unknown")
IMAGE = {2: ".zmetadata", 3: "zarr.json"}  # the root consolidated image, written last
ARRAY_DOC = {2: "temp/.zattrs", 3: "temp/zarr.json"}


def _dataset(applied: bool) -> xr.Dataset:
    attrs = {"units": "K", **({"long_name": "Air temperature"} if applied else {})}
    root = {"source": "orig", "comment": "old"}
    if applied:
        root |= {"title": "Retitled", "institution": "Fixture Institute"}
    return xr.Dataset(
        {"temp": (("time", "x"), np.arange(12.0).reshape(4, 3), attrs)},
        coords={"time": np.arange(4), "x": np.arange(3)},
        attrs=root,
    )


def _store(base: Path, fmt: int, *, applied: bool = False, adopt: bool = True) -> Path:
    store = base / "p.zarr"
    _dataset(applied).to_zarr(store, zarr_format=fmt, consolidated=True)
    if adopt:  # a real run refuses a store with no control plane
        _cli(store, "adopt")
    return store


def _cli(store: Path, *args: str, exit_code: int = 0):
    label = ["--product-name", "p.zarr"] if args[:1] == ("adopt",) else []
    asks = (
        args[:1] == ("adopt",)
        or args[:3] in {("zarr", "metadata", "apply"), ("zarr", "metadata", "set")}
        or args[:2] in {("release", "create"), ("zarr", "upgrade")}
    )
    confirm = ["--yes-i-really-mean-it"] if asks and "--dry-run" not in args else []
    result = CliRunner().invoke(cli, [*args, "--target", store.as_uri(), *label, *confirm])
    assert result.exit_code == exit_code, result.output
    return result


def _apply(store: Path, step: str, *args: str, exit_code: int = 0):
    return _cli(store, "zarr", "metadata", "apply", step, *args, exit_code=exit_code)


def _set(store: Path, *args: str, exit_code: int = 0):
    return _cli(store, "zarr", "metadata", "set", *args, exit_code=exit_code)


def _set_attr(store: Path, *options: str, exit_code: int = 0):
    """Apply the installed `cli-test:set-attr` with `key=value` options (`node`, `key`, `value`)."""
    flags = [arg for option in options for arg in ("--option", option)]
    return _apply(store, SET_ATTR, *flags, exit_code=exit_code)


def _list_rows(store: Path) -> list[dict]:
    return json.loads(_cli(store, "zarr", "metadata", "list", "-f", "json").stdout)


def _tree(store: Path, *, firecube: bool = True) -> dict[str, bytes | None]:
    """Every path under the store (None for a directory), optionally without `.firecube/`."""
    return {
        p.relative_to(store).as_posix(): p.read_bytes() if p.is_file() else None
        for p in sorted(store.rglob("*"))
        if firecube or ".firecube" not in p.relative_to(store).parts
    }


def _chunks(store: Path) -> dict[str, bytes | None]:
    return {
        path: data
        for path, data in _tree(store, firecube=False).items()
        if data is not None and Path(path).name not in DOCUMENT_NAMES
    }


def _claim_files(store: Path) -> list[Path]:
    """The claim records of a store, the permanent guard file left out."""
    claims = store / ".firecube" / "claims"
    return [p for p in claims.iterdir() if p.name != GUARD_FILE_NAME]


def _sweep_tombstones(store: Path) -> None:
    """Run the stale sweep that removes the tombstone an abandon leaves.

    The admission refuses on every attempt marker until then. The sweep needs the marker's
    `hb` stale, 120 s after the dead command's last beat, so the marker is aged here.
    """
    for marker in (store / ".firecube" / "attempts").glob("*.json"):
        marker.write_text(json.dumps({**json.loads(marker.read_text()), "hb": 1.0}))
    _cli(store, "chunks", "runs", "abandon", "--all-stale", "--reason", "swept", CONFIRM[0])


def _runs(store: Path, prefix: str = "zarr-metadata-revision-") -> dict[str, dict]:
    """Run id to the meta of its last event, for the runs whose id starts with `prefix`."""
    found = {}
    for run_dir in sorted((store / ".firecube" / "runs").glob(f"{prefix}*")):
        events = [
            json.loads(line)
            for path in sorted(run_dir.glob("events-*.jsonl"))
            for line in path.read_text().splitlines()
        ]
        found[run_dir.name] = {**events[-1]["meta"], "status": events[-1]["record"]["status"]}
    return found


def _snapshot_ids(store: Path) -> list[str]:
    return [
        s["snapshot_id"] for s in json.loads(_cli(store, "snapshot", "list", "-f", "json").output)
    ]


def _attrs(store: Path, node: str = "") -> dict:
    group = zarr.open_group(store, mode="r", use_consolidated=False)
    return dict(group[node].attrs if node else group.attrs)


def _hand_edit(store: Path, relative: str) -> None:
    path = store / relative
    doc = json.loads(path.read_text())
    doc.get("attributes", doc)["hand_edit"] = 1
    path.write_text(json.dumps(doc))


def _image(store: Path, fmt: int) -> dict:
    doc = json.loads((store / IMAGE[fmt]).read_text())
    return doc if fmt == 2 else doc["consolidated_metadata"]


def _assert_reads_agree(store: Path, fmt: int) -> None:
    """Plain zarr and xarray read the same data and attributes with and without the image."""
    live = zarr.open_group(store, mode="r", use_consolidated=False)
    image = zarr.open_group(store, mode="r", use_consolidated=True)
    assert dict(image.attrs) == dict(live.attrs)
    assert dict(image["temp"].attrs) == dict(live["temp"].attrs)
    opened = [xr.open_zarr(store, consolidated=flag, zarr_format=fmt) for flag in (True, False)]
    xr.testing.assert_identical(*opened)
    np.testing.assert_array_equal(opened[0]["temp"].values, np.arange(12.0).reshape(4, 3))
    assert _image(store, fmt) == _oracle_image(store, fmt)


def _oracle_image(store: Path, fmt: int) -> dict:
    """The image zarr's own consolidation gives a copy of the store without `.firecube/`."""
    oracle = store.parent / "oracle"
    shutil.rmtree(oracle, ignore_errors=True)
    shutil.copytree(store, oracle, ignore=shutil.ignore_patterns(".firecube"))
    zarr.consolidate_metadata(str(oracle))
    return _image(oracle, fmt)


@FORMATS
def test_metadata_apply_applies_the_step_once_over_untouched_chunks(tmp_path, fmt, subtests):
    store = _store(tmp_path, fmt)
    chunks = _chunks(store)
    assert "executed" in _apply(store, RETITLE).output
    with subtests.test("chunk keys are byte-identical"):
        assert _chunks(store) == chunks
    with subtests.test("image is consistent with the live documents"):
        assert _attrs(store)["title"] == "Retitled"
        _assert_reads_agree(store, fmt)
    ids = _snapshot_ids(store)
    ((run_id, meta),) = _runs(store).items()
    with subtests.test("one run records the step, its distribution and its before snapshot"):
        assert (meta["step_id"], meta["distribution"]) == (RETITLE, "firecube-test-plugins")
        assert meta["version"] == importlib.metadata.version("firecube-test-plugins")
        assert ids == [meta["before_snapshot"]]
        status = json.loads(_cli(store, "zarr", "metadata", "list", "-f", "json").output)
        assert [(r["run_id"], r["step_id"], r["outcome"]) for r in status] == [
            (run_id, RETITLE, "executed")
        ]
    with subtests.test("snapshot diff lists exactly the step's attributes and the managed stamp"):
        _cli(store, "snapshot", "take")  # the run took no after snapshot: take one to compare
        diff = json.loads(
            _cli(store, "snapshot", "diff", ids[0], _snapshot_ids(store)[-1], "-f", "json").output
        )
        nodes = {n["path"]: n for n in diff["nodes"]}
        assert set(nodes) == {"", "temp"}
        assert all(
            not n["attributes_changed"] and not n["attributes_removed"] for n in nodes.values()
        )
        root_added = dict(nodes[""]["attributes_added"])
        stamp = root_added.pop("firecube_last_modifier")  # separate from the step's own
        assert (stamp["operation"], stamp["step_id"]) == ("zarr_metadata_revision", RETITLE)
        assert stamp["run_id"] == run_id
        assert root_added == {"title": "Retitled", "institution": "Fixture Institute"}
        assert nodes["temp"]["attributes_added"] == {"long_name": "Air temperature"}
        # On v3 the root diff also lists the consolidated_metadata extension change.
        assert set(nodes[""]["extensions"]) == ({"consolidated_metadata"} if fmt == 3 else set())
    with subtests.test("a second run is already applied and records no run"):
        before = _tree(store)
        assert "already applied" in _apply(store, RETITLE).output
        assert _tree(store) == before
        assert list(_runs(store)) == [run_id]
    with subtests.test("a run after a hand edit of a planned document is refused as a third state"):
        _hand_edit(store, ARRAY_DOC[fmt])
        assert ARRAY_DOC[fmt] in _apply(store, RETITLE, exit_code=1).output
        assert list(_runs(store)) == [run_id]


@FORMATS
def test_metadata_revision_creates_no_release_and_takes_no_after_snapshot(tmp_path, fmt):
    store = _store(tmp_path, fmt)
    result = json.loads(_apply(store, RETITLE, "-f", "json").stdout)
    ((_, meta),) = _runs(store).items()
    snapshots = json.loads(_cli(store, "snapshot", "list", "-f", "json").output)
    assert [(s["trigger"], s["snapshot_id"]) for s in snapshots] == [
        ("zarr-metadata-revision-before", meta["before_snapshot"])
    ]
    assert not {"after_snapshot", "release"} & (meta.keys() | result.keys())
    assert not list((store / ".firecube" / "releases").glob("*.json"))
    assert "firecube_release" not in _attrs(store)
    assert json.loads(_cli(store, "release", "list", "-f", "json").stdout)["releases"] == []
    _assert_reads_agree(store, fmt)


@FORMATS
@pytest.mark.parametrize(
    "checkpoint",
    [
        "journal",
        "one-document",
        "before-image",
        "after-image",
        "hand-edit",
        "claim-swap",
        "claim-gone",
    ],
)
def test_interrupted_migration_resumes_from_its_journal_or_refuses_a_hand_edit(
    tmp_path, monkeypatch, fmt, checkpoint
):
    store = _store(tmp_path, fmt)
    chunks, before = _chunks(store), _tree(store, firecube=False)
    writes = []
    real_publish = metadata_authority.publish_raw

    def publish(authority, target, path, *args, **kwargs):
        # before-image stops at the image write, after-image right after it; the others stop at
        # the second write.
        stops = {"before-image": path == IMAGE[fmt], "after-image": False}
        if stops.get(checkpoint, len(writes) == 1):
            raise KeyboardInterrupt
        writes.append(path)
        written = real_publish(authority, target, path, *args, **kwargs)
        if checkpoint == "after-image" and path == IMAGE[fmt]:
            raise KeyboardInterrupt
        if checkpoint == "claim-swap":  # another owner takes the claim after the first document
            (claim,) = _claim_files(store)
            claim.write_text(json.dumps({**json.loads(claim.read_text()), "owner_id": "other"}))
        if checkpoint == "claim-gone":  # the claim file vanishes after the first document
            (claim,) = _claim_files(store)
            claim.unlink()
        return written

    def no_target(**_kwargs):
        raise KeyboardInterrupt

    with monkeypatch.context() as crash:
        if checkpoint == "journal":
            crash.setattr(run_module, "open_metadata_target", no_target)
        else:
            crash.setattr(metadata_authority, "publish_raw", publish)
        # The injected KeyboardInterrupt ends the run with 130; a lost claim is a refusal, 1.
        lost = checkpoint in {"claim-swap", "claim-gone"}
        _apply(store, RETITLE, exit_code=1 if lost else 130)
    ((run_id, meta),) = _runs(store).items()
    assert meta["status"] == "failed"  # an interrupt records the run failed, like a lost claim
    assert lost or not _claim_files(store)  # and an interrupt frees the claim
    assert _chunks(store) == chunks
    # The documents written so far; the consolidated image is published after the attribute documents.
    attribute_docs = {2: {".zattrs", "temp/.zattrs"}, 3: {"temp/zarr.json"}}[fmt]
    written = {p for p, data in _tree(store, firecube=False).items() if data != before.get(p)}
    if checkpoint == "journal":
        assert not written
    elif checkpoint in {"one-document", "hand-edit", "claim-swap", "claim-gone"}:
        assert len(written) == 1 and written <= attribute_docs
    elif checkpoint == "before-image":
        assert written == attribute_docs  # every attribute document, the image still as it was
    else:
        assert written == attribute_docs | {IMAGE[fmt]}

    if lost:
        return  # the second document was refused, so the first is the only one written
    if checkpoint == "hand-edit":
        planned = {2: "temp/.zattrs", 3: "zarr.json"}[fmt]
        _hand_edit(store, planned)
        edited = _tree(store, firecube=False)
        refusal = _apply(store, RETITLE, exit_code=1).output
        assert planned in refusal and run_id in refusal
        # Abandoning a failed run changes nothing, so the refusal does not offer it; the
        # hard-killed run, which stays started, is covered by the killed hand-edit test below.
        assert "chunks runs abandon" not in refusal
        assert _runs(store)[run_id]["status"] == "failed"
        assert _tree(store, firecube=False) == edited
        return
    journaled = {p: _tree(store, firecube=False)[p] for p in written}
    with monkeypatch.context() as resume:
        resume.setattr(cli_test_plugin, "REPLAN_FORBIDDEN", True)  # at every checkpoint
        _apply(store, RETITLE)
    after = _tree(store, firecube=False)
    assert {p: after[p] for p in written} == journaled  # the rerun replays, never rewrites them
    statuses = {k: v["status"] for k, v in _runs(store).items()}
    assert statuses.pop(run_id) == "failed" and list(statuses.values()) == ["complete"]
    (resumed_id,) = statuses  # the rerun of a failed run records a run of its own
    # The rerun replays the journaled documents, so the stamp keeps naming the interrupted run.
    assert _attrs(store)["firecube_last_modifier"]["run_id"] == run_id != resumed_id
    assert _attrs(store, "temp")["long_name"] == "Air temperature"
    assert len(_snapshot_ids(store)) == 1  # the before snapshot; the resume takes none
    assert _chunks(store) == chunks
    _assert_reads_agree(store, fmt)


@FORMATS
def test_rerun_refuses_a_hand_edit_of_a_document_the_plan_did_not_touch(tmp_path, monkeypatch, fmt):
    store = _store(tmp_path, fmt)
    real_publish, writes = metadata_authority.publish_raw, []

    def publish(authority, target, path, *args, **kwargs):
        if writes:  # crash once the first document is published
            raise KeyboardInterrupt
        writes.append(path)
        return real_publish(authority, target, path, *args, **kwargs)

    with monkeypatch.context() as crash:
        crash.setattr(metadata_authority, "publish_raw", publish)
        _apply(store, RETITLE, exit_code=130)
    unplanned = {2: "x/.zarray", 3: "x/zarr.json"}[fmt]  # the retitle step never touches array x
    _hand_edit(store, unplanned)
    edited = _tree(store, firecube=False)

    refusal = _apply(store, RETITLE, exit_code=1).output

    assert "documents changed since the plan" in refusal
    assert unplanned in refusal
    assert _tree(store, firecube=False) == edited
    assert "hand_edit" in (store / unplanned).read_text()


def test_crash_left_claim_blocks_the_rerun_until_claims_clear(tmp_path, monkeypatch):
    store = _store(tmp_path, 2)
    real_publish, writes = metadata_authority.publish_raw, []

    def publish(authority, target, path, *args, **kwargs):
        if writes:
            raise KeyboardInterrupt
        writes.append(path)
        return real_publish(authority, target, path, *args, **kwargs)

    with monkeypatch.context() as crash:
        crash.setattr(metadata_authority, "publish_raw", publish)
        never_released = lambda self: self._stop.set()  # noqa: E731
        crash.setattr(ClaimHandle, "release", never_released)
        _apply(store, RETITLE, exit_code=130)
    ((run_id, _),) = _runs(store).items()
    assert len(_claim_files(store)) == 1

    _apply(store, RETITLE, exit_code=1)
    assert {k: v["status"] for k, v in _runs(store).items()} == {run_id: "failed"}
    domain = exclusive_maintenance_domain("p.zarr").identifier
    clear = ["chunks", "claims", "clear", "--target", store.as_uri(), "--domain", domain]
    result = CliRunner().invoke(cli, [*clear, "--force", "--yes-i-really-mean-it"])
    assert result.exit_code == 0, result.output
    _apply(store, RETITLE)
    statuses = {k: v["status"] for k, v in _runs(store).items()}
    assert statuses.pop(run_id) == "failed" and list(statuses.values()) == ["complete"]


@FORMATS
@pytest.mark.parametrize(
    ("args", "node", "present", "absent"),
    [
        (["title=T", "summary=S", "--remove", "comment"], "", {"title": "T", "summary": "S", "source": "orig"}, ["comment"]),
        (["--node", "temp", "long_name=Air"], "temp", {"long_name": "Air", "units": "K"}, []),
    ],
    ids=["set-and-remove", "node"],
)  # fmt: skip
def test_metadata_set_changes_one_node_and_a_repeated_call_is_a_new_revision(
    tmp_path, fmt, args, node, present, absent
):
    store = _store(tmp_path, fmt)
    _set(store, *args)
    attrs = _attrs(store, node)
    assert {k: attrs[k] for k in present} == present
    assert not set(absent) & set(attrs)
    _assert_reads_agree(store, fmt)

    # An ad-hoc call has a generated id: the same call again is a new application, never applied.
    again = _set(store, *args)
    assert "already applied" not in again.output and len(_runs(store)) == 2


def test_options_digest_decides_applied_across_a_sequence_of_runs(tmp_path, subtests):
    store = _store(tmp_path, 2)
    sequence = [("A", "executed"), ("B", "executed"), ("A", "executed"), ("A", "already applied")]
    for index, (title, reported) in enumerate(sequence):
        with subtests.test(msg=f"run{index}-title={title}-{reported}"):
            output = _set_attr(store, f"value={title}").output
            assert reported in output
            assert _attrs(store)["title"] == title
    assert len(_runs(store)) == 3  # the fourth run, identical to the third, recorded nothing


@FORMATS
def test_metadata_set_sets_a_string_removes_one_and_refuses_interpretation_without_allow(
    tmp_path, fmt
):
    store, units = _store(tmp_path, fmt), ["--node", "temp"]
    refused = _set(store, *units, "units=C", exit_code=1).output
    assert "--allow interpretation" in refused and _attrs(store, "temp")["units"] == "K"

    _set(store, "title=Daily", "--remove", "comment")
    assert _attrs(store)["title"] == "Daily" and "comment" not in _attrs(store)
    _set(store, *units, "units=C", "--allow", "interpretation")
    assert _attrs(store, "temp")["units"] == "C"
    done = [m for m in _runs(store).values() if m["status"] == "complete"]
    assert [(m["op"], m["ad_hoc"], m["step_id"].startswith("firecube:ad-hoc-")) for m in done] == [
        ("zarr_metadata_revision", True, True)
    ] * 2


@FORMATS
def test_metadata_set_stores_json_values_typed_and_anything_else_as_a_string(
    tmp_path, fmt, subtests
):
    store = _store(tmp_path, fmt)
    cases = {  # key: (the argument value, the value stored)
        "k_int": ("2", 2),
        "k_float": ("2.5", 2.5),
        "k_bool": ("true", True),
        "k_null": ("null", None),
        "k_list": ("[1, 2]", [1, 2]),
        "k_object": ('{"a": "b=c"}', {"a": "b=c"}),
        "k_quoted": ('"7"', "7"),
        "k_word": ("Daily", "Daily"),
        "k_equals": ("a=b", "a=b"),
        "k_nan": ("NaN", "NaN"),  # NaN is not valid JSON: a string, never a float
        "k_infinity": ("Infinity", "Infinity"),
    }
    _set(store, "--allow", "unknown", *(f"{key}={raw}" for key, (raw, _) in cases.items()))
    stored = _attrs(store)
    for key, (_, expected) in cases.items():
        with subtests.test(msg=key):
            assert stored[key] == expected and type(stored[key]) is type(expected)


def test_metadata_set_stores_its_note_in_the_run_record_and_the_list(tmp_path):
    store, note = _store(tmp_path, 3), "fix title per ticket 42"
    _set(store, "title=A", "--note", note)
    _set(store, "title=B")
    assert {m["note"] for m in _runs(store).values()} == {note, None}
    rows = _list_rows(store)
    assert [r["note"] for r in rows if r["note"] is not None] == [note] and len(rows) == 2
    assert note in _cli(store, "zarr", "metadata", "list").output


@FORMATS
def test_two_metadata_set_calls_get_distinct_generated_ids(tmp_path, fmt, subtests):
    store = _store(tmp_path, fmt)
    # The third call repeats the first: an id derived from the content would clash.
    for index, title in enumerate(("A", "B", "A")):
        with subtests.test(msg=f"call{index}-title={title}-is-stored"):
            assert "executed" in _set(store, f"title={title}").output
            assert _attrs(store)["title"] == title
    rows = _list_rows(store)
    assert len({r["step_id"] for r in rows}) == len({r["run_id"] for r in rows}) == 3
    assert all(r["step_id"].startswith("firecube:ad-hoc-") for r in rows)
    assert {(r["distribution"], r["version"], r["outcome"]) for r in rows} == {
        ("firecube", "ad-hoc", "executed")
    }


def test_list_marks_ad_hoc_rows_in_text_and_json_and_leaves_plugin_rows_unmarked(tmp_path):
    store = _store(tmp_path, 3)
    _apply(store, RETITLE)
    _set(store, "comment=new", "--note", "why")
    plugin, ad_hoc = _list_rows(store)
    assert (plugin["step_id"], plugin["ad_hoc"], plugin["note"]) == (RETITLE, False, None)
    assert (ad_hoc["ad_hoc"], ad_hoc["note"]) == (True, "why")
    rows = _cli(store, "zarr", "metadata", "list").output.splitlines()
    (plugin_row,) = [r for r in rows if RETITLE in r]
    (ad_hoc_row,) = [r for r in rows if ad_hoc["step_id"] in r]
    assert "ad-hoc" not in plugin_row.split("  ")  # the marker is its own cell of the row
    assert "ad-hoc" in ad_hoc_row.split("  ") and "why" in ad_hoc_row


def test_run_record_names_the_changed_node_and_key_pairs_set_and_removed(tmp_path):
    store = _store(tmp_path, 3)
    _apply(store, RETITLE)
    _set(store, "summary=S", "--remove", "comment")
    _set(store, "--node", "temp", "long_name=Air")
    expected = [RETITLE_KEYS, {("", "summary"), ("", "comment")}, {("temp", "long_name")}]

    def pairs(changed_keys):
        return sorted((c["node_path"], c["key"]) for c in changed_keys)

    wanted = sorted(sorted(e) for e in expected)
    assert sorted(pairs(m["changed_keys"]) for m in _runs(store).values()) == wanted
    assert sorted(pairs(r["changed_keys"]) for r in _list_rows(store)) == wanted


@pytest.mark.parametrize("produced", [False, True], ids=["adopted-store", "plugin-produced-store"])
def test_set_warns_once_on_stderr_only_when_a_plugin_produced_the_store(
    tmp_path, produced, subtests
):
    store = _store(tmp_path, 3)
    if produced:
        opts = ["--write-mode", "direct", "--input-data", tmp_path.as_uri()]
        opts += ["--option", "allow_empty_source=true", "--product-name", "p.zarr"]
        args = ["ingest", "cli_test_plugin", *opts, "--target", store.as_uri()]
        ingest = CliRunner().invoke(cli, args)
        assert ingest.exit_code == 0, ingest.output
    for output_format in ("table", "json"):
        with subtests.test(msg=f"format={output_format}"):
            result = _set(store, f"title=T-{output_format}", "-f", output_format)
            lines = result.stderr.splitlines()
            warnings = [line for line in lines if line.startswith("Warning:")]
            assert len(warnings) == int(produced)
            assert not produced or "cli_test_plugin" in warnings[0]
            assert "Warning" not in result.stdout  # never in the JSON payload, nor in stdout
            if output_format == "json":
                assert json.loads(result.stdout)["step_id"].startswith("firecube:ad-hoc-")


def _apply_hurt(store: Path, monkeypatch, crash: str, *command: str) -> None:
    """Run `zarr metadata <command>` that dies after its first document: interrupted (130) or failed."""
    real_publish, writes = metadata_authority.publish_raw, []

    def publish(authority, target, path, *args_, **kwargs):
        if crash == "interrupted" and writes:
            raise KeyboardInterrupt
        writes.append(path)
        written = real_publish(authority, target, path, *args_, **kwargs)
        if crash == "failed":  # the claim vanishes after the first document
            (claim,) = _claim_files(store)
            claim.unlink()
        return written

    with monkeypatch.context() as hurt:
        hurt.setattr(metadata_authority, "publish_raw", publish)
        _cli(store, "zarr", "metadata", *command, exit_code=130 if crash == "interrupted" else 1)


@FORMATS
@pytest.mark.parametrize("crash", ["interrupted", "failed"])
def test_unfinished_run_with_other_options_is_not_masked_by_an_earlier_completed_run(
    tmp_path, monkeypatch, fmt, crash
):
    store = _store(tmp_path, fmt)
    title_a = ("--option", "value=A")
    other = ("--option", "node=temp", "--option", "key=long_name", "--option", "value=B")
    _apply(store, SET_ATTR, *title_a)
    _apply_hurt(store, monkeypatch, crash, "apply", SET_ATTR, *other)
    before, runs = _tree(store), _runs(store)
    assert len(runs) == 2

    assert "options" in _apply(store, SET_ATTR, *title_a, exit_code=1).output
    assert _tree(store) == before  # the refusal writes no document, run or claim
    assert _runs(store) == runs

    _apply(store, SET_ATTR, *other)  # the options of the unfinished run resume it
    assert _attrs(store, "temp")["long_name"] == "B"
    assert _attrs(store)["title"] == "A"
    assert "complete" in {m["status"] for m in _runs(store).values()}
    _assert_reads_agree(store, fmt)


@pytest.mark.parametrize("state", ["completed", "interrupted", "failed"])
def test_journal_without_options_digest_still_reads_and_matches_any_options(
    tmp_path, monkeypatch, state, subtests
):
    store = _store(tmp_path, 2)
    title_a = ("--option", "value=A")
    if state == "completed":
        _apply(store, SET_ATTR, *title_a)
    else:
        _apply_hurt(store, monkeypatch, state, "apply", SET_ATTR, *title_a)
    ((run_id, _),) = _runs(store).items()
    journal = store / ".firecube" / "runs" / run_id / "plan.json"
    payload = json.loads(journal.read_bytes())
    del payload["step"]["options_digest"]  # a journal written before the digest existed
    journal.write_text(json.dumps(payload))

    if state == "completed":
        for title in ("A", "B"):
            with subtests.test(msg=f"title={title}-is-already-applied"):
                before = _tree(store)
                assert "already applied" in _set_attr(store, f"value={title}").output
                assert _tree(store) == before
        assert list(_runs(store)) == [run_id]
    else:
        assert "executed" in _apply(store, SET_ATTR, *title_a).output
        assert _attrs(store)["title"] == "A"
        statuses = {k: v["status"] for k, v in _runs(store).items()}
        assert statuses.get(run_id) == "failed"  # an interrupt records failed, as a failure does
        assert len(statuses) == 2
    with subtests.test("an unrelated step still runs"):
        assert "executed" in _apply(store, RETITLE).output
        assert _attrs(store)["institution"] == "Fixture Institute"


@FORMATS
@pytest.mark.parametrize("crash", ["interrupted", "failed"])
@pytest.mark.parametrize("dry", [[], ["--dry-run"]], ids=["run", "dry-run"])
def test_unfinished_run_refuses_other_step_options_and_resumes_with_its_own(
    tmp_path, monkeypatch, fmt, crash, dry
):
    store = _store(tmp_path, fmt)
    own = ("--option", "node=temp", "--option", "key=long_name", "--option", "value=Own")
    _apply_hurt(store, monkeypatch, crash, "apply", SET_ATTR, *own)
    ((run_id, meta),) = _runs(store).items()
    assert meta["status"] == "failed"
    before = _tree(store)

    other = ("--option", "node=temp", "--option", "key=long_name", "--option", "value=Other")
    assert "options" in _apply(store, SET_ATTR, *other, *dry, exit_code=1).output
    assert _tree(store) == before  # the refusal writes nothing, no run and no claim either

    _apply(store, SET_ATTR, *own)
    statuses = {k: v["status"] for k, v in _runs(store).items()}
    assert statuses[run_id] == "failed" and "complete" in statuses.values()
    assert _attrs(store, "temp")["long_name"] == "Own"


@FORMATS
@pytest.mark.parametrize("crash", ["interrupted", "failed"])
def test_resumed_run_records_step_distribution_version_and_changed_keys(
    tmp_path, monkeypatch, fmt, crash
):
    store = _store(tmp_path, fmt)
    _apply_hurt(store, monkeypatch, crash, "apply", RETITLE)
    _apply(store, RETITLE)
    (meta,) = [m for m in _runs(store).values() if m["status"] == "complete"]
    version = importlib.metadata.version("firecube-test-plugins")
    assert (meta["step_id"], meta["distribution"], meta["version"]) == (
        RETITLE,
        "firecube-test-plugins",
        version,
    )
    assert (meta["ad_hoc"], meta["note"]) == (False, None)
    assert {(c["node_path"], c["key"]) for c in meta["changed_keys"]} == RETITLE_KEYS
    listed = {r["run_id"]: r["status"] for r in _list_rows(store)}
    assert listed == {k: v["status"] for k, v in _runs(store).items()}  # the failed run is listed
    (row,) = [r for r in _list_rows(store) if r["status"] == "complete"]
    assert (row["step_id"], row["ad_hoc"], row["version"]) == (RETITLE, False, version)
    assert {(c["node_path"], c["key"]) for c in row["changed_keys"]} == RETITLE_KEYS


@FORMATS
def test_ctrl_c_during_an_ad_hoc_set_fails_the_run_and_the_rerun_completes_as_a_clean_set_does(
    tmp_path, monkeypatch, fmt, subtests
):
    clean = _store(tmp_path / "clean", fmt)
    args = ("--node", "temp", "long_name=Fixed", "--note", "after a crash")
    _set(clean, *args)
    store = _store(tmp_path / "crash", fmt)
    _apply_hurt(store, monkeypatch, "interrupted", "set", *args)  # between two document writes
    ((run_id, meta),) = _runs(store).items()
    assert meta["status"] == "failed" and not _claim_files(store)

    # A failed run is terminal: it blocks nothing, and the unique id resumes nothing.
    _set(store, *args)

    statuses = {k: v["status"] for k, v in _runs(store).items()}
    assert statuses.pop(run_id) == "failed" and list(statuses.values()) == ["complete"]
    # The half-written store ends as a clean set leaves it, nothing applied twice.
    assert _chunks(store) == _chunks(clean)
    no_stamp = {"firecube_last_modifier": None}  # the stamp names the run, which differs
    for node in ("", "temp"):
        with subtests.test(msg=f"attributes of the {node or 'root'} node"):
            assert _attrs(store, node) | no_stamp == _attrs(clean, node) | no_stamp
    _assert_reads_agree(store, fmt)


@FORMATS
def test_hard_killed_ad_hoc_run_is_refused_until_abandoned_then_the_rerun_completes(tmp_path, fmt):
    store = _store(tmp_path, fmt)
    args = ("--node", "temp", "long_name=Fixed", "--note", "after a crash")
    killed = run_command(  # a kill between the first and the second document write
        ["zarr", "metadata", "set", *args, "--target", store.as_uri(), "--yes-i-really-mean-it"],
        window="mid_write", writes=(PUBLISH,), mid_write=2,
    )  # fmt: skip
    assert killed.returncode == KILLED, killed.stderr[-1500:]
    ((run_id, meta),) = _runs(store).items()
    assert meta["status"] == "started"
    before = _tree(store)

    refused = _set(store, *args, exit_code=1).output  # the unique id never resumes the run
    assert run_id in refused
    assert _tree(store) == before  # the refusal writes no document, run or claim

    abandon = ["chunks", "runs", "abandon", "--run-id", run_id, "--reason", "test crash"]
    _cli(store, *abandon, "--yes-i-really-mean-it")
    assert _runs(store)[run_id]["status"] == "abandoned"
    _sweep_tombstones(store)
    _set(store, *args)
    statuses = {k: v["status"] for k, v in _runs(store).items()}
    assert statuses.pop(run_id) == "abandoned" and list(statuses.values()) == ["complete"]
    listed = {r["run_id"]: r["status"] for r in _list_rows(store)}
    assert listed == {k: v["status"] for k, v in _runs(store).items()}  # abandoned run listed
    assert _attrs(store, "temp")["long_name"] == "Fixed"
    _assert_reads_agree(store, fmt)


@FORMATS
def test_rerun_of_a_hard_killed_revision_over_a_hand_edit_refuses_and_offers_the_abandon(
    tmp_path, fmt
):
    store = _store(tmp_path, fmt)
    killed = run_command(  # a kill after the first document, before the second
        ["zarr", "metadata", "apply", RETITLE, "--target", store.as_uri(), "--yes-i-really-mean-it"],
        window="mid_write", writes=(PUBLISH,), mid_write=2,
    )  # fmt: skip
    assert killed.returncode == KILLED, killed.stderr[-1500:]
    ((run_id, meta),) = _runs(store).items()
    assert meta["status"] == "started"
    planned = {2: "temp/.zattrs", 3: "zarr.json"}[fmt]
    _hand_edit(store, planned)
    edited = _tree(store, firecube=False)

    refusal = _apply(store, RETITLE, exit_code=1).output

    assert planned in refusal and run_id in refusal
    run_hint(refusal, "firecube chunks runs abandon", "--dry-run")
    assert _runs(store)[run_id]["status"] == "started"
    assert _tree(store, firecube=False) == edited


@pytest.mark.parametrize(
    "command",
    [("list",), ("apply", RETITLE), ("set", "title=B")],
    ids=["list", "apply", "set"],
)
def test_journal_written_without_ad_hoc_is_refused_naming_the_run(tmp_path, command):
    store = _store(tmp_path, 3)
    _apply(store, RETITLE)
    ((run_id, _),) = _runs(store).items()
    journal = store / ".firecube" / "runs" / run_id / "plan.json"
    payload = json.loads(journal.read_bytes())
    del payload["ad_hoc"]  # a journal written before metadata revisions were marked
    journal.write_text(json.dumps(payload))
    before = _tree(store)

    refused = _cli(store, "zarr", "metadata", *command, exit_code=1).output

    assert run_id in refused and "ad_hoc" in refused
    assert _tree(store) == before  # nothing is written, no run and no claim either


@pytest.mark.parametrize(
    ("key", "allow", "applied"),
    [
        ("title", (), True),
        ("units", (), False),
        ("scale_factor", (), False),
        ("units", ("--allow", "interpretation"), True),
        ("firecube_x", BOTH_ALLOWS, False),
        ("_FillValue", BOTH_ALLOWS, False),
        ("_ARRAY_DIMENSIONS", BOTH_ALLOWS, False),
        ("some_custom_key", (), False),
        ("some_custom_key", ("--allow", "unknown"), True),
    ],
)
def test_attribute_classes_are_refused_unless_their_allow_flag_is_given(
    tmp_path, key, allow, applied
):
    store = _store(tmp_path, 2)
    before = _tree(store, firecube=False)
    result = _set(store, f"{key}=1", *allow, exit_code=0 if applied else 1)
    if not applied:
        assert key in result.output
        assert _tree(store, firecube=False) == before
        assert {m["status"] for m in _runs(store).values()} <= {"failed"}  # recorded, not applied
        return
    assert _attrs(store)[key] == 1
    ((_, meta),) = _runs(store).items()
    assert [o["key"] for o in meta["overrides"]] == ([] if key == "title" else [key])  # recorded


@FORMATS
def test_dry_run_prints_the_plan_and_writes_nothing(tmp_path, fmt):
    store = _store(tmp_path, fmt, adopt=False)
    before = _tree(store)
    result = _apply(store, RETITLE, "--dry-run", exit_code=2)
    assert "records no product label" in result.output and "firecube adopt" in result.output
    assert _tree(store) == before  # no .firecube/ directory is created either
    _cli(store, "adopt")
    before = _tree(store)
    planned = _apply(store, RETITLE, "--dry-run")
    assert planned.output.rstrip().splitlines()[-1].startswith("planned outcome:")
    assert _tree(store) == before  # no claim, no run, no snapshot
    assert _runs(store) == {}


@pytest.mark.parametrize(
    ("args", "adopted"),
    [
        (("snapshot", "take"), True),
        (("adopt",), False),
        (("release", "create", "1.0.0", "--output", "{archive}"), True),
        (("release", "create", "1.0.0", "--output", "{store_artifact}"), True),
    ],
    ids=["snapshot-take", "adopt", "release-zip", "release-store"],
)
def test_maintenance_dry_run_leaves_store_claims_runs_and_archive_untouched(
    tmp_path, args, adopted
):
    store, archive = _store(tmp_path, 3, adopt=adopted), tmp_path / "a.zip"
    store_artifact = tmp_path / "artifact"

    def state():  # byte map with `.firecube/`, then claims and runs listed through ChunkManager
        if not adopted:  # opening a control plane would itself create `.firecube/`
            return _tree(store), []
        manager = make_test_session(tmp_path, product="p.zarr").control_plane()
        try:
            return _tree(store), [
                manager.held_claims(product="p.zarr"),
                manager.list_runs(product="p.zarr"),
            ]
        finally:
            manager.close()

    before = state()
    shown = (
        a.format(archive=archive.as_uri(), store_artifact=store_artifact.as_uri()) for a in args
    )
    _cli(store, *shown, "--dry-run")
    assert state() == before and not archive.exists() and not store_artifact.exists()


def test_metadata_apply_off_a_tty_without_confirmation_exits_2_and_changes_nothing(tmp_path):
    store = _store(tmp_path, 3)
    before = _tree(store)
    result = CliRunner().invoke(
        cli, ["zarr", "metadata", "apply", RETITLE, "--target", store.as_uri()]
    )
    assert result.exit_code == 2 and "--yes-i-really-mean-it" in result.output
    assert _tree(store) == before and _runs(store) == {}


@FORMATS
def test_step_already_applied_by_hand_is_adopted_not_executed(tmp_path, fmt):
    store = _store(tmp_path, fmt, applied=True)
    chunks, attrs = _chunks(store), _attrs(store)
    assert "adopted" in _apply(store, RETITLE).output
    status = json.loads(_cli(store, "zarr", "metadata", "list", "-f", "json").output)
    assert [r["outcome"] for r in status if r["step_id"] == RETITLE] == ["adopted"]
    ((run_id, meta),) = _runs(store).items()
    assert meta["outcome"] == "adopted"
    assert _chunks(store) == chunks
    now = _attrs(store)
    stamp = now.pop("firecube_last_modifier")  # the adopted step is stamped too
    assert (stamp["operation"], stamp["step_id"], stamp["run_id"]) == (
        "zarr_metadata_revision",
        RETITLE,
        run_id,
    )
    assert now == attrs


def _installed(monkeypatch, **changes):
    real = product_zarr.load_zarr_metadata_revisions
    monkeypatch.setattr(
        product_zarr,
        "load_zarr_metadata_revisions",
        lambda: [dataclasses.replace(s, **changes) if s.id == RETITLE else s for s in real()],
    )


def test_step_rerun_at_another_distribution_version_is_refused_naming_both(tmp_path, monkeypatch):
    store = _store(tmp_path, 2)
    _apply(store, RETITLE)
    recorded = importlib.metadata.version("firecube-test-plugins")
    _installed(monkeypatch, version="9.9.9")  # the entry point now reports another version
    refused = _apply(store, RETITLE, exit_code=1).output
    assert recorded in refused and "9.9.9" in refused
    assert len(_runs(store)) == 1

    ((_, revision),) = _runs(store).items()  # a restore that undoes the run keeps the refusal
    _snapshot_restore(store, revision["before_snapshot"])
    assert "title" not in _attrs(store)
    refused = _apply(store, RETITLE, exit_code=1).output
    assert recorded in refused and "9.9.9" in refused
    assert len(_runs(store)) == 1 and "title" not in _attrs(store)


def test_step_without_a_distribution_is_refused_before_anything_is_written(tmp_path, monkeypatch):
    store = _store(tmp_path, 2)
    before = _tree(store)
    _installed(monkeypatch, distribution=None)
    assert "no distribution" in _apply(store, RETITLE, exit_code=1).output
    assert _tree(store) == before


def test_unmet_depends_on_is_refused_naming_the_missing_step(tmp_path):
    store = _store(tmp_path, 2)
    before = _tree(store, firecube=False)
    assert RETITLE in _apply(store, "cli-test:needs-retitle", exit_code=1).output
    assert _tree(store, firecube=False) == before
    assert "complete" not in {m["status"] for m in _runs(store).values()}


def test_depends_on_is_met_once_the_dependency_is_applied(tmp_path):
    store = _store(tmp_path, 2)
    _apply(store, RETITLE)
    _apply(store, "cli-test:needs-retitle")
    assert _attrs(store)["comment"] == "after retitle"


@FORMATS
def test_foreign_store_refuses_a_real_run_until_adopted(tmp_path, fmt):
    store = _store(tmp_path, fmt, adopt=False)
    before = _tree(store)
    refused = _apply(store, RETITLE, exit_code=2).output
    assert "records no product label" in refused and "firecube adopt --target" in refused
    assert _tree(store) == before  # the refusal writes nothing, no .firecube/ either
    result = _cli(store, "adopt")  # stdout: report; stderr: warnings; output: both
    warning = "is Zarr format 2. Firecube cannot append to it"
    assert f"Zarr format {fmt})" in result.stdout and warning not in result.stdout
    assert (warning in result.stderr) == (fmt == 2)
    assert fmt == 3 or result.output.index("adopted the store") < result.output.index(warning)
    ((_, meta),) = _runs(store, "adopt-").items()
    assert (meta["imported"], meta["chunks"], meta["zarr_format"]) == (True, "unverified", fmt)
    assert _tree(store, firecube=False) == before  # no Zarr document or chunk is written
    assert (store / ".firecube" / "schema.json").exists()
    again = _cli(store, "adopt")
    assert "nothing to adopt" in again.output and warning not in again.output
    assert len(_runs(store, "adopt-")) == 1


def test_adopt_stamps_the_label_and_refuses_a_different_one(tmp_path):
    store = _store(tmp_path, 3)  # adopted with --product-name p.zarr
    assert "p.zarr" in (store / ".firecube" / "product.json").read_text()
    _apply(store, RETITLE)  # no --product-name: the recorded label is read
    before = _tree(store)
    other = ["adopt", "--target", store.as_uri(), "--product-name", "other"]
    result = CliRunner().invoke(cli, other)
    assert result.exit_code == 2 and "records the label 'p.zarr'" in result.output
    assert _tree(store) == before  # the refusal writes nothing


def test_adopt_of_an_already_product_store_without_a_stamp_records_the_label(tmp_path):
    store = _store(tmp_path, 3)
    stamp = store / ".firecube" / "product.json"
    stamp.unlink()  # a control plane with no stamp, as a lone schema.json leaves it
    result = _cli(store, "adopt")
    assert "nothing to adopt" in result.output
    assert "p.zarr" in stamp.read_text()
    assert len(_runs(store, "adopt-")) == 1  # the store was not adopted a second time


def _two_label_store(
    base: Path,
    *,
    held: str | None = None,
    status: str = "complete",
    r1_status: str | None = None,
) -> tuple[Path, dict[str, bytes | None]]:
    """A store with no product.json whose two run records name `cube.zarr` and `mtg_fci_l1c`.

    `held` leaves the exclusive maintenance claim of that label behind, as a crashed run does,
    before the records exist: a claim cannot be taken once they disagree. `r1_status` gives
    run r1 its own status, so `held="cube.zarr", r1_status="started"` is a store that
    has both a started run and a held claim, with r2 complete.
    """
    store = _store(base, 3, adopt=False)
    if held:
        binding = make_test_binding(base, product=store.name, label=held)
        manager = StorageSession(binding).control_plane()
        with pytest.MonkeyPatch.context() as crash:
            crash.setattr(ClaimHandle, "release", lambda self: self._stop.set())
            domain = exclusive_maintenance_domain(held)
            manager.repo.acquire_claim(product=held, domain=domain, owner_id="o", upgrade=False)
            manager.close()
        (store / ".firecube" / "product.json").unlink()  # the claim stamped its own label
    for run_id, label in {"r1": "cube.zarr", "r2": "mtg_fci_l1c"}.items():
        run_dir = store / ".firecube" / "runs" / run_id
        run_dir.mkdir(parents=True)
        own = r1_status if run_id == "r1" and r1_status else status
        record = {"product": label, "run_id": run_id, "status": own}  # as 0.1.8 left them
        (run_dir / "run.json").write_text(json.dumps(record))
    return store, _tree(store)


def _adopt_as(store: Path, name: str, *extra: str):
    args = ["adopt", "--target", store.as_uri(), "--product-name", name, *extra]
    return CliRunner().invoke(cli, args)


def test_adopt_dry_run_on_a_two_label_store_shows_both_names_and_writes_nothing(tmp_path):
    store, before = _two_label_store(tmp_path)
    result = _adopt_as(store, "mtg_fci_l1c", "--dry-run")
    assert result.exit_code == 0, result.output
    assert "cube.zarr" in result.output and "mtg_fci_l1c" in result.output
    assert _tree(store) == before


def test_adopt_settles_a_two_label_store_on_a_recorded_name_and_rewrites_no_run(tmp_path):
    store, before = _two_label_store(tmp_path)
    result = _adopt_as(store, "mtg_fci_l1c", *CONFIRM)
    assert result.exit_code == 0, result.output
    stamp = json.loads((store / ".firecube" / "product.json").read_text())
    assert stamp["product"] == "mtg_fci_l1c"
    runs = {p: d for p, d in _tree(store).items() if p.startswith(".firecube/runs/r")}
    assert runs == {p: d for p, d in before.items() if p.startswith(".firecube/runs/r")}
    listed = json.loads(_cli(store, "chunks", "runs", "list", "-f", "json").stdout)
    assert {"r1", "r2"} <= {row["run_id"] for row in listed}


@pytest.mark.parametrize(
    ("name", "extra", "code", "messages"),
    [
        # the conflict stands for a name the records do not carry
        ("other", CONFIRM, 1, ("cube.zarr", "mtg_fci_l1c")),
        ("mtg_fci_l1c", [], 2, ("--yes-i-really-mean-it",)),
    ],
    ids=["name-the-records-do-not-carry", "no-confirmation-off-a-tty"],
)
def test_adopt_on_a_two_label_store_refuses_and_writes_nothing(
    tmp_path, name, extra, code, messages
):
    store, before = _two_label_store(tmp_path)
    result = _adopt_as(store, name, *extra)
    assert result.exit_code == code, result.output
    assert all(message in result.output for message in messages), result.output
    assert _tree(store) == before


def test_adopt_refuses_to_settle_while_a_held_claim_names_the_other_label(tmp_path):
    store, before = _two_label_store(tmp_path, held="cube.zarr")
    result = _adopt_as(store, "mtg_fci_l1c", *CONFIRM)
    assert result.exit_code != 0, result.output
    assert _tree(store) == before and not (store / ".firecube" / "product.json").exists()


@pytest.mark.parametrize("dry", [["--dry-run"], CONFIRM], ids=["dry-run", "real-run"])
@pytest.mark.parametrize(
    "blocker", [{"status": "started"}, {"held": "mtg_fci_l1c"}], ids=["started-run", "held-claim"]
)
def test_settlement_adopt_makes_the_admission_of_a_real_run_also_in_a_dry_run(
    tmp_path, blocker, dry
):
    store, before = _two_label_store(tmp_path, **blocker)
    result = _adopt_as(store, "mtg_fci_l1c", *dry)
    assert result.exit_code == 1, result.output
    assert _tree(store) == before  # no stamp is left behind by the refusal


@pytest.mark.parametrize(
    ("blocker", "name", "claim", "run"),
    [
        ({"held": "cube.zarr", "r1_status": "started"}, "mtg_fci_l1c", True, False),
        ({"held": "cube.zarr", "r1_status": "started"}, "cube.zarr", True, True),
        ({"r1_status": "started"}, "cube.zarr", False, True),
        ({"held": "cube.zarr"}, "cube.zarr", True, False),
    ],
    ids=["both-settlement", "both-admission", "started-admission", "held-admission"],
)
def test_two_label_refusal_names_what_to_remove_by_hand_and_no_command_that_fails(
    tmp_path, blocker, name, claim, run
):
    store, before = _two_label_store(tmp_path, **blocker)
    result = _adopt_as(store, name, *CONFIRM)
    assert result.exit_code == 1, result.output
    assert _tree(store) == before
    (record,) = [*(store / ".firecube" / "claims").glob("*.json")] if claim else [None]
    output, lowered = result.output, result.output.lower()
    assert record is None or f".firecube/claims/{record.name}" in output, output
    run_token = re.compile(r"\.firecube/runs/r1(?![\w.\-])")  # not .firecube/runs/r10
    assert not run or run_token.search(output), output
    assert "remove" in lowered and "do not remove" not in lowered, output
    assert "adopt --product-name" in output and "again" in lowered, output
    assert "do not run" not in lowered, output
    assert "chunks claims clear" not in result.output, result.output
    assert "chunks runs abandon" not in result.output, result.output


def test_two_label_store_adopts_once_the_named_claim_and_run_are_removed_by_hand(tmp_path):
    """Guard (research B, 2.6): the by-hand way out the refusals name works today."""
    store, _ = _two_label_store(tmp_path, held="cube.zarr", r1_status="started")
    (record,) = (store / ".firecube" / "claims").glob("*.json")
    record.unlink()
    shutil.rmtree(store / ".firecube" / "runs" / "r1")
    result = _adopt_as(store, "mtg_fci_l1c", *CONFIRM)
    assert result.exit_code == 0, result.output
    stamp = json.loads((store / ".firecube" / "product.json").read_text())
    assert stamp["product"] == "mtg_fci_l1c"


def test_settled_open_does_not_let_an_archive_write_past_the_label_conflict(tmp_path):
    store, before = _two_label_store(tmp_path)
    archive = tmp_path / "out.zip"
    settled = open_product(
        store.as_uri(), format="zarr", product_name="mtg_fci_l1c", settle_label=True
    )
    with settled as product, pytest.raises(ProductLabelConflictError):
        product.archive.create(archive.as_uri())
    assert not archive.exists() and _tree(store) == before


def _open(store: Path):
    """Open the core handle under the label ``p.zarr``, also when it records none."""
    return open_core(store.as_uri(), format="zarr", product_name="p.zarr", require_label=False)


def test_adopt_product_library_refuses_another_label_on_an_already_product_store(tmp_path):
    store = _store(tmp_path, 3)  # adopted and stamped with p.zarr
    stamp = store / ".firecube" / "product.json"
    with _open(store) as product:
        stamp.write_text(json.dumps({**json.loads(stamp.read_text()), "product": "other"}))
        before = _tree(store)
        with pytest.raises(ProductLabelMismatchError):
            adopt_module.adopt_product(product)
    assert _tree(store) == before  # the refusal writes nothing


def test_adopt_product_library_stamps_the_label_on_an_already_product_store(tmp_path):
    store = _store(tmp_path, 3)
    stamp = store / ".firecube" / "product.json"
    stamp.unlink()  # a control plane with no stamp, as a lone schema.json leaves it
    with _open(store) as product:
        result = adopt_module.adopt_product(product)
    assert result.outcome == "already-product"
    assert stamp.exists()
    assert json.loads(stamp.read_text())["product"] == "p.zarr"


@pytest.mark.parametrize("stamped", [False, True], ids=["unstamped", "stamped"])
def test_adopt_product_library_dry_run_reports_the_label_and_writes_nothing(tmp_path, stamped):
    store = _store(tmp_path, 3)
    if not stamped:
        (store / ".firecube" / "product.json").unlink()
    before = _tree(store)
    with _open(store) as product:
        result = adopt_module.adopt_product(product, dry_run=True)
    assert result.outcome == "already-product"
    assert result.label_recorded is stamped
    assert _tree(store) == before


@FORMATS
@pytest.mark.parametrize("command", ["apply", "set"])
def test_ctrl_c_right_after_the_snapshot_leaves_a_run_the_snapshot_names(
    tmp_path, monkeypatch, fmt, command
):
    store = _store(tmp_path, fmt)
    documents = _tree(store, firecube=False)
    real_take, at_snapshot = ChunkManager.take_snapshot, []

    def interrupted_after(self, *args, **kwargs):
        taken = real_take(self, *args, **kwargs)
        # Read before the interrupt: a kill here runs no handler, so the run must exist already.
        at_snapshot.append((taken.run_id, _runs(store)))
        raise KeyboardInterrupt  # the snapshot is published; the run has done nothing else

    monkeypatch.setattr(ChunkManager, "take_snapshot", interrupted_after)
    words = [RETITLE] if command == "apply" else ["title=T"]
    _cli(store, "zarr", "metadata", command, *words, exit_code=130)
    monkeypatch.undo()

    ((named, existing),) = at_snapshot
    assert named in existing, f"at the snapshot, its run {named} was not recorded: {existing}"

    (snapshot,) = json.loads(_cli(store, "snapshot", "list", "-f", "json").output)
    runs = _runs(store)
    assert snapshot["run_id"] in runs, f"the snapshot names a run that does not exist: {runs}"
    assert runs[snapshot["run_id"]]["status"] in {"started", "failed"}
    assert _tree(store, firecube=False) == documents
    assert not _claim_files(store)


@pytest.mark.parametrize("end", ["failed", "abandoned"])
def test_adopt_after_a_failed_or_abandoned_adopt_run_adopts_the_store(tmp_path, monkeypatch, end):
    store = _store(tmp_path, 3, adopt=False)
    args = ["adopt", "--target", store.as_uri(), "--product-name", "p.zarr", *CONFIRM]
    if end == "failed":
        with monkeypatch.context() as crash:
            crash.setattr(ChunkManager, "record_maintenance_completed", _interrupt)
            CliRunner().invoke(cli, args)
    else:  # a second manager abandons the run after its start record; the adopt then fails
        run_command(
            args, window="after_start", action="abandon", observed=tmp_path / "seen.json",
            control_uri=store.as_uri(), label="p.zarr",
        )  # fmt: skip
    assert [m["status"] for m in _runs(store, "adopt-").values()] == [end]
    _sweep_tombstones(store)

    again = _cli(store, "adopt")

    assert "adopted the store" in again.output, again.output
    assert sorted(m["status"] for m in _runs(store, "adopt-").values()) == sorted([end, "complete"])


def _interrupt(*_args, **_kwargs):
    raise KeyboardInterrupt


def test_metadata_revisions_prints_the_installed_needs_retitle_step(tmp_path):
    result = CliRunner().invoke(cli, ["zarr", "metadata", "revisions", "-f", "json"])
    assert result.exit_code == 0, result.output
    assert "cli-test:needs-retitle" in result.output
    assert "cli-test:retitle" in result.output


def test_ingest_during_a_running_migration_is_refused_and_the_migration_finishes(
    tmp_path, monkeypatch
):
    store = _store(tmp_path, 3)  # a v2 store is refused earlier, at format admission
    chunks = _chunks(store)
    args = ["ingest", "cli_test_plugin", "--storage-type", "local", "--storage-driver", "fsspec"]
    args += ["--write-mode", "direct", "--input-data", tmp_path.as_uri()]
    args += ["--option", "allow_empty_source=true", "--product-name", "p.zarr"]
    ingests, real_publish = [], metadata_authority.publish_raw

    def publish(*args_, **kwargs):  # the migration is paused here, before its first document
        if not ingests:
            ingests.append(CliRunner().invoke(cli, [*args, "--target", store.as_uri()]))
        return real_publish(*args_, **kwargs)

    monkeypatch.setattr(metadata_authority, "publish_raw", publish)
    _apply(store, RETITLE)
    ((run_id, meta),) = _runs(store).items()
    (ingest,) = ingests
    assert ingest.exit_code == 1
    assert run_id in ingest.output  # refused because the migration run is not terminal
    assert meta["status"] == "complete"
    assert _chunks(store) == chunks  # the ingest wrote no payload


# --- zarr upgrade: a v2 store becomes a v3-only store in place ---------------------------

V2_NAMES = {".zarray", ".zattrs", ".zgroup", ".zmetadata"}
ARRAYS = {
    "float32": "float32",
    "int32": "int32",
    "int64": "int64",
    "bool": "bool",
    "be": ">f4",
    "datetime": "datetime64[ns]",
    "timedelta": "timedelta64[ns]",
}
NODES = ["", "grp/"]  # the root group and one nested group, each holding every array of ARRAYS
V3_DOCS = {f"{node}{name}zarr.json" for node in NODES for name in ["", *(f"{a}/" for a in ARRAYS)]}
DRIVERS = pytest.mark.parametrize("driver", ["fsspec", "obstore"])
MOTO_READY_SECONDS = 30.0  # deadline for a moto child process to announce its endpoint


def _v2_matrix(base: Path, *, codec="blosc", consolidated=True, adopt=True, fill=0) -> Path:
    """A v2 store of every dtype in the root and in one group; shape (3, 9) over chunks (2, 3)."""
    compressor = {"blosc": Blosc(cname="lz4", clevel=3), "zstd": Zstd(level=3)}[codec]
    base.mkdir(parents=True, exist_ok=True)
    store = base / "p.zarr"
    root = zarr.open_group(store, mode="w", zarr_format=2, attributes={"title": "m"})
    values = np.arange(27).reshape(3, 9)  # a 2 by 3 chunk grid: its axes differ in length
    for parent in (root, root.create_group("grp", attributes={"k": 1})):
        for name, dtype in ARRAYS.items():
            array = parent.create_array(
                name, shape=(3, 9), chunks=(2, 3), dtype=dtype, compressors=compressor,
                fill_value=fill, attributes={"_ARRAY_DIMENSIONS": ["y", "x"]},
            )  # fmt: skip
            array[...] = values.astype(dtype)
    if consolidated:
        zarr.consolidate_metadata(store)
    if adopt:
        _cli(store, "adopt")
    return store


def _upgrade(store: Path, *args: str, exit_code: int = 0):
    return _cli(store, "zarr", "upgrade", *args, exit_code=exit_code)


def _v2_values(store: Path) -> dict[str, np.ndarray]:
    """Every array of a v2 store, read through zarr 3 as format 2, by path."""
    root = zarr.open_group(store, mode="r", zarr_format=2, use_consolidated=False)
    members = root.members(max_depth=None)
    return {k: np.asarray(a[...]) for k, a in members if isinstance(a, zarr.Array)}


def _documents(store: Path) -> set[str]:
    return {p for p in _tree(store, firecube=False) if Path(p).name in DOCUMENT_NAMES}


def _set_title(store: Path, relative: str, title: str) -> None:
    path = store / relative
    doc = json.loads(path.read_text())
    doc.get("attributes", doc)["title"] = title
    path.write_text(json.dumps(doc))


@DRIVERS
@pytest.mark.parametrize("codec", ["blosc", "zstd"])
@pytest.mark.parametrize("consolidated", [True, False], ids=["consolidated", "unconsolidated"])
def test_upgrade_keeps_every_chunk_and_leaves_a_v3_only_store_xarray_opens(
    tmp_path, driver, codec, consolidated, subtests
):
    store = _v2_matrix(tmp_path, codec=codec, consolidated=consolidated)
    chunks, values = _chunks(store), _v2_values(store)
    created = json.loads(_upgrade(store, "--storage-driver", driver, "-f", "json").stdout)

    with subtests.test("chunk files are byte-identical"):
        assert _chunks(store) == chunks
    with subtests.test("exactly one zarr.json per node remains, no v2 document"):
        assert _documents(store) == V3_DOCS
        assert created["created"][-1] == "zarr.json"  # the root is written last
    with subtests.test("xarray opens every group with the pre-upgrade values"):
        for node in NODES:
            opened = xr.open_zarr(store, group=node.rstrip("/") or None)
            assert set(opened.data_vars) == set(ARRAYS)
            for name in ARRAYS:
                np.testing.assert_array_equal(opened[name].values, values[f"{node}{name}"])
    with subtests.test("the root image is rebuilt exactly when the source had one"):
        image = json.loads((store / "zarr.json").read_text()).get("consolidated_metadata")
        assert (image == _oracle_image(store, 3)) if consolidated else (image is None)


@pytest.mark.parametrize(
    ("fill", "dropped", "refused"),
    [
        (None, None, False),
        (None, "1.2", True),
        (None, "0.1", True),
        (0, "1.2", False),
    ],
    ids=["null-fill-all-stored", "null-fill-last-edge", "null-fill-edge", "set-fill-sparse"],
)
def test_upgrade_needs_every_chunk_only_for_a_null_fill_and_names_the_missing_one(
    tmp_path, fill, dropped, refused
):
    store = _v2_matrix(tmp_path, consolidated=False, adopt=False)
    for zarray in store.rglob("int32/.zarray"):  # a null int fill is what zarr-python 2 writes
        doc = json.loads(zarray.read_text())
        zarray.write_text(json.dumps({**doc, "fill_value": fill}))
    if dropped:
        (store / "grp" / "int32" / dropped).unlink()
    _cli(store, "adopt")
    before, values = _tree(store), _v2_values(store)

    result = _upgrade(store, exit_code=1 if refused else 0)
    if refused:
        assert "grp/int32" in result.output and dropped in result.output
        assert _tree(store) == before  # nothing is written, no .firecube/ run either
        return
    assert _documents(store) == V3_DOCS
    opened = xr.open_zarr(store, group="grp")
    np.testing.assert_array_equal(opened["int32"].values, values["grp/int32"])


GONE = object()  # a key the edit removes
INT64_MIN = -(2**63)


@pytest.mark.parametrize(
    ("document", "change", "named"),
    [
        (".zarray", {"order": "F"}, "order"),
        (".zarray", {"dtype": "<U3"}, "<U3"),
        (".zarray", {"compressor": {"id": "gzip", "level": 1}}, "gzip"),
        (".zarray", {"filters": GONE}, "filters are missing"),
        (".zarray", {"surprise": 1}, "surprise are outside"),
        (".zattrs", [1], "attributes are not a JSON object"),
        (".zarray", {"chunks": [2]}, "equal-length"),
        (".zarray", {"dimension_separator": "_"}, "dimension_separator '_'"),
        (".zarray", {"fill_value": 1.5}, "fill_value 1.5 is not valid"),
        (".zattrs", {"_ARRAY_DIMENSIONS": ["y"]}, '["y"] is not a list of 2 names'),
    ],
    ids=[
        "order-f", "string-dtype", "codec-outside-the-admitted-set", "missing-key",
        "unknown-key", "attributes-not-an-object", "chunks-shorter-than-shape",
        "dimension-separator", "fill-not-an-int64", "dimension-names-of-another-rank",
    ],
)  # fmt: skip
def test_upgrade_refuses_an_array_with_no_v3_form_with_exit_2_and_writes_nothing(
    tmp_path, document, change, named
):
    store = _v2_matrix(tmp_path, consolidated=False, adopt=False)
    path = store / "grp" / "int64" / document
    edited = change if isinstance(change, list) else {**json.loads(path.read_text()), **change}
    if isinstance(edited, dict):
        edited = {k: v for k, v in edited.items() if v is not GONE}
    path.write_text(json.dumps(edited))
    _cli(store, "adopt")
    before = _tree(store)
    refused = _upgrade(store, exit_code=2).output
    assert "grp/int64" in refused and named in refused
    assert _tree(store) == before


@pytest.mark.parametrize(
    ("array", "fill", "units"),
    [
        ("int64", INT64_MIN, "days since 1970-01-01"),
        ("datetime", "NaT", None),
        ("datetime", None, None),
    ],
    ids=["cf-time-int64-keeps-its-nat-fill", "datetime-nat-fill", "datetime-null-fill-is-nat"],
)
def test_upgrade_writes_the_int64_minimum_as_the_fill_of_a_time_nat(tmp_path, array, fill, units):
    store = _v2_matrix(tmp_path, consolidated=False, adopt=False)
    zarray = store / array / ".zarray"
    zarray.write_text(json.dumps({**json.loads(zarray.read_text()), "fill_value": fill}))
    if units:
        (store / array / ".zattrs").write_text(json.dumps({"units": units}))
    _cli(store, "adopt")
    _upgrade(store)
    document = json.loads((store / array / "zarr.json").read_text())
    assert document["fill_value"] == INT64_MIN
    assert document["attributes"] == ({"units": units} if units else {})


def test_upgrade_refuses_an_unlabelled_store_naming_adopt(tmp_path):
    store = _v2_matrix(tmp_path, adopt=False)
    before = _tree(store)
    assert "firecube adopt" in _upgrade(store, exit_code=2).output
    assert _tree(store) == before  # no .firecube/ is created either


def test_upgrade_of_a_v3_store_exits_0_with_nothing_to_do_and_changes_nothing(tmp_path):
    store = _store(tmp_path, 3)
    before = _tree(store)
    assert "nothing to upgrade" in _upgrade(store).output
    assert _tree(store) == before and _runs(store, "upgrade-") == {}


@pytest.mark.parametrize("hold", ["dual-root", "array-local-image"])
def test_upgrade_refuses_a_store_it_did_not_make_dual_or_an_array_image_and_writes_nothing(
    tmp_path, hold
):
    if hold == "dual-root":  # a v3 store that also holds a v2 root group, with no upgrade journal
        store = _store(tmp_path, 3, adopt=False)
        (store / ".zgroup").write_text('{"zarr_format": 2}')
    else:  # the image zarr-python 2 writes beside an array
        store = _v2_matrix(tmp_path, consolidated=False, adopt=False)
        zarray = json.loads((store / "int32" / ".zarray").read_text())
        image = {"zarr_consolidated_format": 1, "metadata": {".zarray": zarray}}
        (store / "int32" / ".zmetadata").write_text(json.dumps(image))
    _cli(store, "adopt")
    before = _tree(store)
    _upgrade(store, exit_code=1)
    assert _tree(store) == before
    assert _runs(store, "upgrade-") == {}


@DRIVERS
def test_upgrade_dry_run_lists_the_plan_and_changes_no_file_of_the_store(tmp_path, driver):
    store = _v2_matrix(tmp_path)
    before = _tree(store)
    planned = json.loads(
        _upgrade(store, "--dry-run", "--storage-driver", driver, "-f", "json").stdout
    )
    assert planned["outcome"] == "dry-run"
    assert set(planned["created"]) == V3_DOCS and planned["created"][-1] == "zarr.json"
    v2_documents = {p for p in before if Path(p).name in V2_NAMES and ".firecube" not in p}
    assert set(planned["deleted"]) == v2_documents
    assert _tree(store) == before


@pytest.mark.parametrize("name", ["write_mode", "execution"])
def test_upgrade_library_call_refuses_a_write_mode_or_execution_params(tmp_path, name):
    # The product's `zarr.upgrade` has no such parameter; the maintenance function still refuses them.
    from firecube.maintenance.zarr.upgrade import upgrade_product

    store = _v2_matrix(tmp_path)
    before = _tree(store)
    given: dict[str, Any] = {name: "direct" if name == "write_mode" else object()}
    with _open(store) as product, pytest.raises(ConfigurationError, match=name):
        upgrade_product(product, **given)
    assert _tree(store) == before


def test_upgrade_library_call_on_an_unlabelled_store_raises_and_writes_nothing(tmp_path):
    store = _v2_matrix(tmp_path, adopt=False)
    before = _tree(store)
    with (
        open_product(
            store.as_uri(), format="zarr", product_name="p.zarr", require_label=False
        ) as product,
        pytest.raises(ProductLabelMissingError, match="records no product label"),
    ):
        product.zarr.upgrade()
    assert _tree(store) == before


@DRIVERS
@pytest.mark.parametrize(
    ("call", "nth", "created", "deleted", "crash"),
    [
        ("publish_raw", 2, 1, 0, KeyboardInterrupt),  # after the first zarr.json
        ("delete_raw", 1, 16, 0, KeyboardInterrupt),  # after the comparison, before the first delete
        ("delete_raw", 4, 16, 3, KeyboardInterrupt),  # after some deletes
        ("publish_raw", 2, 1, 0, PermissionError),  # a failed run over a partial tree
    ],
    ids=["after-first-zarr-json", "after-verify", "after-some-deletes", "failed-after-first-zarr-json"],
)  # fmt: skip
def test_interrupted_upgrade_resumes_to_the_tree_of_a_clean_upgrade(
    tmp_path, monkeypatch, driver, call, nth, created, deleted, crash
):
    clean = _v2_matrix(tmp_path / "clean")
    _upgrade(clean)
    store = _v2_matrix(tmp_path / "crash")
    before, seen, real = _tree(store, firecube=False), [], getattr(metadata_authority, call)

    def die_on_the_nth(*args, **kwargs):
        seen.append(args)
        if len(seen) == nth:
            raise crash("storage refused the write")
        return real(*args, **kwargs)

    with monkeypatch.context() as patched:
        patched.setattr(metadata_authority, call, die_on_the_nth)
        _upgrade(
            store, "--storage-driver", driver, exit_code=130 if crash is KeyboardInterrupt else 4
        )
    ((run_id, meta),) = _runs(store, "upgrade-").items()
    assert meta["status"] == "failed"  # an interrupt records the run failed, as a failure does
    halted = _tree(store, firecube=False)
    assert (len(set(halted) - set(before)), len(set(before) - set(halted))) == (created, deleted)
    assert ".zgroup" in halted  # the root's v2 documents go last

    resumed = json.loads(_upgrade(store, "--storage-driver", driver, "-f", "json").stdout)
    # the journal carried on under a run of its own
    assert resumed["run_id"] != run_id and resumed["resumed_from"] == run_id
    assert _tree(store, firecube=False) == _tree(clean, firecube=False)
    assert _runs(store, "upgrade-")[resumed["run_id"]]["status"] == "complete"


@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_resumed_upgrade_still_compares_before_it_deletes_and_rolls_back_a_stale_image(
    tmp_path, monkeypatch, driver
):
    store = _v2_matrix(tmp_path)
    _set_title(store, ".zattrs", "Edited")  # the .zmetadata image no longer matches its documents
    before, seen, real = _tree(store, firecube=False), [], metadata_authority.publish_raw

    def die_on_the_second(*args, **kwargs):
        seen.append(args)
        if len(seen) == 2:
            raise KeyboardInterrupt
        return real(*args, **kwargs)

    with monkeypatch.context() as patched:
        patched.setattr(metadata_authority, "publish_raw", die_on_the_second)
        _upgrade(store, "--storage-driver", driver, exit_code=130)
    assert len(set(_tree(store, firecube=False)) - set(before)) == 1  # one zarr.json is written

    refused = _upgrade(store, "--storage-driver", driver, exit_code=1).output
    assert "unequal" in refused and ".zmetadata" in refused
    assert _tree(store, firecube=False) == before  # the v3 documents are gone, the v2 root stays
    assert (store / ".zmetadata").exists() and not (store / "zarr.json").exists()
    assert "failed" in {m["status"] for m in _runs(store, "upgrade-").values()}


def test_failed_comparison_removes_the_v3_documents_and_the_next_run_upgrades(tmp_path):
    clean = _v2_matrix(tmp_path / "clean")
    _upgrade(clean)
    store = _v2_matrix(tmp_path / "failed")
    original = (store / ".zattrs").read_bytes()
    _set_title(store, ".zattrs", "Edited")  # the .zmetadata image no longer matches its documents
    before = _tree(store, firecube=False)

    refused = _upgrade(store, exit_code=1).output
    assert "unequal" in refused and ".zmetadata" in refused
    assert _tree(store, firecube=False) == before  # the v3 documents are gone, the v2 stay
    (store / ".zattrs").write_bytes(original)
    _upgrade(store)
    assert _tree(store, firecube=False) == _tree(clean, firecube=False)


def test_metadata_list_and_apply_work_on_a_store_holding_an_upgrade_journal(tmp_path):
    store = _store(tmp_path, 2)
    _upgrade(store)
    assert json.loads(_cli(store, "zarr", "metadata", "list", "-f", "json").output) == []
    assert "executed" in _apply(store, RETITLE).output
    status = json.loads(_cli(store, "zarr", "metadata", "list", "-f", "json").output)
    assert [(r["step_id"], r["outcome"]) for r in status] == [(RETITLE, "executed")]
    assert _attrs(store)["title"] == "Retitled" and list(_runs(store, "upgrade-"))
    _assert_reads_agree(store, 3)


def test_upgrade_run_records_the_zarr_upgrade_op_not_a_metadata_revision(tmp_path):
    store = _store(tmp_path, 2)
    _upgrade(store)
    ((_, meta),) = _runs(store, "upgrade-").items()
    assert (meta["op"], meta["status"]) == ("zarr_upgrade", "complete")
    assert not _runs(store)  # no run carries the zarr-metadata-revision prefix


def test_upgrade_takes_a_before_snapshot_and_no_after_snapshot(tmp_path):
    store = _store(tmp_path, 2)
    payload = json.loads(_upgrade(store, "-f", "json").stdout)
    ((_, meta),) = _runs(store, "upgrade-").items()
    snapshots = json.loads(_cli(store, "snapshot", "list", "-f", "json").output)
    assert [(s["trigger"], s["snapshot_id"]) for s in snapshots] == [
        ("upgrade-before", meta["before_snapshot"])
    ]
    assert payload["before_snapshot"] == meta["before_snapshot"]
    assert "after_snapshot" not in meta and "after_snapshot" not in payload


@pytest.mark.parametrize(
    ("edit", "title", "exit_code", "reported"),
    [
        (None, "A", 0, "already applied"),
        (None, "B", 0, "executed"),
        ("v3-after-the-upgrade", "A", 1, "zarr.json"),
        ("v2-before-the-upgrade", "A", 1, ".zattrs"),
    ],
    ids=["same-options", "other-options", "v3-title-edited-after", "v2-title-edited-before"],
)
def test_step_applied_before_an_upgrade_is_applied_after_it_unless_drifted(
    tmp_path, edit, title, exit_code, reported
):
    store = _store(tmp_path, 2)
    _set_attr(store, "value=A")
    if edit == "v2-before-the-upgrade":
        _set_title(store, ".zattrs", "Edited")
        (store / ".zmetadata").unlink()  # a stale image would refuse the upgrade itself
    _upgrade(store)
    if edit == "v3-after-the-upgrade":
        _set_title(store, "zarr.json", "Edited")
    before = _tree(store)
    again = _set_attr(store, f"value={title}", exit_code=exit_code)
    assert reported in again.output
    if exit_code:
        assert _tree(store) == before  # the refusal writes nothing
    else:
        assert _attrs(store)["title"] == title
        assert (_tree(store) == before) == (reported == "already applied")


def test_ingest_with_a_plain_plugin_into_an_upgraded_cube_succeeds(tmp_path):
    store = _v2_matrix(tmp_path)
    _upgrade(store)
    chunks = _chunks(store)
    args = ["ingest", "cli_test_plugin", "--storage-type", "local", "--storage-driver", "fsspec"]
    args += ["--write-mode", "direct", "--input-data", tmp_path.as_uri()]
    args += ["--option", "allow_empty_source=true", "--product-name", "p.zarr"]
    result = CliRunner().invoke(cli, [*args, "--target", store.as_uri()])
    assert result.exit_code == 0, result.output
    assert {m["status"] for m in _runs(store, "cli_test_plugin-").values()} == {"complete"}
    assert _documents(store) == V3_DOCS and _chunks(store) == chunks


def _stored_length(store: Path) -> int:
    """The time length the root `zarr.json` image records for `default/precipitation`."""
    image = json.loads((store / "zarr.json").read_text())["consolidated_metadata"]
    return image["metadata"]["default/precipitation"]["shape"][0]


def _upgraded_cube_and_append_args(tmp_path: Path) -> tuple[Path, list[str]]:
    """An upgraded v3 cube of three days and the `ingest` arguments that append three more."""
    lat, lon = np.arange(10.0), np.arange(10.0)

    def write_days(directory: Path, days: range) -> None:
        directory.mkdir()
        for day in days:
            values = np.full((1, 10, 10), float(day), dtype="float32")
            xr.Dataset(
                {"precipitation": (("time", "lat", "lon"), values)},
                coords={
                    "time": [np.datetime64(f"2024-01-{day:02d}", "ns")],
                    "lat": lat,
                    "lon": lon,
                },
            ).to_netcdf(directory / f"day{day}.nc", engine="h5netcdf")

    write_days(tmp_path / "first", range(1, 4))
    write_days(tmp_path / "second", range(4, 7))
    store = tmp_path / "p.zarr"
    first = xr.open_mfdataset(sorted((tmp_path / "first").glob("*.nc")), engine="h5netcdf")
    first.load().chunk({"time": 365, "lat": 10, "lon": 10}).to_zarr(
        store, group="default", zarr_format=2, consolidated=True
    )
    _cli(store, "adopt")
    _upgrade(store)
    assert _stored_length(store) == 3  # the upgrade carried the consolidated image over

    args = ["ingest", "precip_daily", "--storage-type", "local", "--storage-driver", "fsspec"]
    args += ["--write-mode", "direct", "--input-data", (tmp_path / "second").as_uri()]
    args += ["--option", "resume_existing=true", "--option", "no_progress=true"]
    args += ["--product-name", "p.zarr", "--target", store.as_uri()]
    return store, args


def test_append_ingest_into_an_upgraded_cube_warns_about_the_stale_consolidated_image(
    tmp_path, caplog
):
    """The grown arrays outlive the consolidated image of the root `zarr.json`; the run must say so."""
    store, args = _upgraded_cube_and_append_args(tmp_path)
    # The setup invocations reconfigure logging and detach caplog's handler from the root logger.
    logging.getLogger().addHandler(caplog.handler)
    caplog.clear()
    with caplog.at_level("WARNING"):
        result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    grown = zarr.open_array(store, path="default/precipitation", mode="r", use_consolidated=False)
    assert grown.shape[0] == 6 and _stored_length(store) == 3  # the image is now stale
    assert "zarr metadata consolidate" in result.output + caplog.text


# --- zarr metadata consolidate: rebuild the consolidated images from the live documents --------

CONSOLIDATE = ("zarr", "metadata", "consolidate")
CONSOLIDATE_RUNS = "zarr-metadata-consolidate-"


def _default_shape(store: Path, array: str, group: str = "") -> tuple[int, ...]:
    """The shape a default `zarr.open_group` read gives `array`, which trusts a consolidated image."""
    member = zarr.open_group(store, path=group, mode="r")[array]
    assert isinstance(member, zarr.Array)
    return member.shape


def test_consolidate_after_an_append_makes_a_default_open_read_the_grown_shape(tmp_path):
    store, append = _upgraded_cube_and_append_args(tmp_path)
    assert CliRunner().invoke(cli, append).exit_code == 0
    # the default open trusts the stale image
    assert _default_shape(store, "default/precipitation") == (3, 10, 10)
    _cli(store, *CONSOLIDATE)
    assert _default_shape(store, "default/precipitation") == (6, 10, 10)


def _stale_store(base: Path, fmt: int) -> Path:
    """An adopted store whose `temp` array grew from 4 to 6 rows under its consolidated image."""
    store = _store(base, fmt)
    zarr.open_array(store, path="temp", mode="r+", zarr_format=2 if fmt == 2 else 3).resize((6, 3))
    assert _default_shape(store, "temp") == (4, 3)
    return store


@FORMATS
def test_consolidate_rebuilds_the_image_records_the_run_and_a_second_run_is_current(tmp_path, fmt):
    store = _stale_store(tmp_path, fmt)
    chunks = _chunks(store)
    _cli(store, *CONSOLIDATE)
    assert _default_shape(store, "temp") == (6, 3)
    assert _image(store, fmt) == _oracle_image(store, fmt) and _chunks(store) == chunks
    ((run_id, meta),) = _runs(store, CONSOLIDATE_RUNS).items()
    assert (meta["op"], meta["status"]) == ("zarr_metadata_consolidate", "complete")

    before = _tree(store)
    assert "current" in _cli(store, *CONSOLIDATE).output
    assert _tree(store) == before and list(_runs(store, CONSOLIDATE_RUNS)) == [run_id]


@FORMATS
def test_consolidate_dry_run_names_the_image_and_writes_nothing(tmp_path, fmt):
    store = _stale_store(tmp_path, fmt)
    before = _tree(store)
    assert f"would write {IMAGE[fmt]}" in _cli(store, *CONSOLIDATE, "--dry-run").output
    assert _tree(store) == before and not _runs(store, CONSOLIDATE_RUNS)


@FORMATS
def test_consolidate_refuses_while_another_maintenance_claim_is_held_and_writes_nothing(
    tmp_path, fmt
):
    store = _stale_store(tmp_path, fmt)
    with _open(store) as product, hold_exclusive_maintenance(product.manager, "p.zarr", "holder"):
        before = _tree(store)
        _cli(store, *CONSOLIDATE, exit_code=1)
        assert _tree(store) == before and not _runs(store, CONSOLIDATE_RUNS)


@FORMATS
def test_consolidate_of_a_store_without_an_image_exits_0_and_writes_nothing(tmp_path, fmt):
    store = tmp_path / "p.zarr"
    _dataset(False).to_zarr(store, zarr_format=fmt, consolidated=False)
    _cli(store, "adopt")
    before = _tree(store)
    assert "no consolidated metadata image" in _cli(store, *CONSOLIDATE).output
    assert _tree(store) == before and not _runs(store, CONSOLIDATE_RUNS)


def test_consolidate_rebuilds_a_nested_group_image_before_the_root_image(tmp_path):
    store = tmp_path / "p.zarr"
    root = zarr.open_group(store, mode="w", zarr_format=3)
    root.create_group("grp").create_array("a", shape=(3,), chunks=(3,), dtype="f8")
    zarr.consolidate_metadata(str(store), path="grp")
    zarr.consolidate_metadata(str(store))
    _cli(store, "adopt")
    zarr.open_array(store, path="grp/a", mode="r+").resize((6,))
    assert _default_shape(store, "a", "grp") == (3,)
    result = _cli(store, *CONSOLIDATE, "-f", "json")
    assert json.loads(result.stdout)["documents"] == ["grp/zarr.json", "zarr.json"]
    assert _default_shape(store, "a", "grp") == (6,)
    assert _default_shape(store, "grp/a") == (6,)


@pytest.mark.parametrize("dry", [[], ["--dry-run"]], ids=["run", "dry-run"])
def test_consolidate_refuses_a_store_holding_both_zarr_formats_and_writes_nothing(tmp_path, dry):
    store = _v2_matrix(tmp_path)
    (store / "zarr.json").write_text(
        json.dumps({"zarr_format": 3, "node_type": "group", "attributes": {}})
    )
    before = _tree(store)
    assert "both Zarr v3 and v2" in _cli(store, *CONSOLIDATE, *dry, exit_code=1).output
    assert _tree(store) == before


def _bucket_files(client, bucket: str) -> dict[str, bytes]:
    """Every object of a bucket under `p.zarr/` except the control plane, by relative key."""
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket)
    keys = [o["Key"] for page in pages for o in page.get("Contents", [])]
    return {
        key.removeprefix("p.zarr/"): client.get_object(Bucket=bucket, Key=key)["Body"].read()
        for key in keys
        if ".firecube" not in key
    }


@pytest.mark.s3
@DRIVERS
def test_upgrade_compares_the_configured_endpoint_when_the_ambient_one_holds_an_empty_bucket(
    tmp_path, monkeypatch, driver
):
    import boto3  # S3 lane only: the default lane needs neither moto nor boto3

    reference = _v2_matrix(tmp_path / "ref")
    _upgrade(reference)
    source = _v2_matrix(tmp_path / "src", adopt=False)
    # Two moto servers in two processes: servers of one process share their backend state.
    serve = (
        "import sys\nfrom moto.server import ThreadedMotoServer\n"
        "server = ThreadedMotoServer(port=0)\nserver.start()\n"
        "print('ENDPOINT http://%s:%s' % server.get_host_and_port(), flush=True)\nsys.stdin.read()\n"
    )
    servers: list[subprocess.Popen[str]] = []
    try:
        announced: list[str] = []
        for _ in range(2):
            server = subprocess.Popen(
                [sys.executable, "-c", serve],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
            )
            servers.append(server)  # registered at once: the finally below reaps it
            lines: list[str] = []
            reader = threading.Thread(
                target=lambda s=server, out=lines: out.extend(
                    line for line in s.stdout or () if line.startswith("ENDPOINT ")
                ),
                daemon=True,
            )
            reader.start()
            deadline = time.monotonic() + MOTO_READY_SECONDS
            while reader.is_alive() and not lines and time.monotonic() < deadline:
                reader.join(timeout=0.05)
            if not lines:
                pytest.fail(
                    f"moto server {len(servers)} announced no endpoint in {MOTO_READY_SECONDS} s"
                )
            announced.append(lines[0])
        configured, ambient = (line.split()[1] for line in announced)
        assert configured != ambient
        bucket, uri = f"binding-{driver}", f"s3://binding-{driver}/p.zarr"
        clients = {
            url: boto3.client(
                "s3", endpoint_url=url, region_name="us-east-1",
                aws_access_key_id="configured", aws_secret_access_key="configured-secret",
            )
            for url in (configured, ambient)
        }  # fmt: skip
        for client in clients.values():
            client.create_bucket(Bucket=bucket)
        for key, data in _tree(source).items():
            if data is not None:
                clients[configured].put_object(Bucket=bucket, Key=f"p.zarr/{key}", Body=data)
        for name, value in {
            "AWS_ENDPOINT_URL": ambient,
            "AWS_ACCESS_KEY_ID": "ambient",
            "AWS_SECRET_ACCESS_KEY": "ambient-secret",
            "AWS_DEFAULT_REGION": "us-east-1",
        }.items():
            monkeypatch.setenv(name, value)  # what a process with another store configured has
        binding = StorageDriverConfig.from_storage_config(
            StorageConfig(
                storage_type="s3",
                storage_driver=driver,
                endpoint_url=configured,
                region="us-east-1",
                access_key="configured",
                secret_key="configured-secret",
                path_style=True,
            )
        )
        with open_core(
            uri, format="zarr", driver=binding, product_name="p.zarr", require_label=False
        ) as product:
            adopt_module.adopt_product(product)
        with open_product(uri, format="zarr", driver=binding) as product:
            assert product.zarr.upgrade().outcome == "upgraded"

        expected = {p: d for p, d in _tree(reference, firecube=False).items() if d is not None}
        assert _bucket_files(clients[configured], bucket) == expected
        assert _bucket_files(clients[ambient], bucket) == {}  # nothing reached the ambient store
        assert not clients[ambient].list_objects_v2(Bucket=bucket).get("Contents")
    finally:
        for server in servers:
            server.kill()
        for server in servers:
            try:
                server.wait(timeout=10)
            finally:
                for pipe in (server.stdin, server.stdout):
                    if pipe is not None:
                        pipe.close()


@pytest.mark.s3
@DRIVERS
def test_upgrade_through_a_configured_s3_endpoint_leaves_the_tree_of_a_local_upgrade(
    tmp_path, driver
):
    import boto3  # S3 lane only: the default lane needs neither moto nor boto3
    from moto.server import ThreadedMotoServer

    reference = _v2_matrix(tmp_path / "ref")
    _upgrade(reference)
    source = _v2_matrix(tmp_path / "src", adopt=False)
    server = ThreadedMotoServer(port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        keys = {"aws_access_key_id": "testing", "aws_secret_access_key": "testing"}
        client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", **keys)
        bucket, uri = (
            f"upgrade-{driver}",
            f"s3://upgrade-{driver}/p.zarr",
        )  # moto state is per process
        client.create_bucket(Bucket=bucket)
        for key, data in _tree(source).items():
            if data is not None:
                client.put_object(Bucket=bucket, Key=f"p.zarr/{key}", Body=data)
        env = s3_env(endpoint, access_key="testing", secret_key="testing", region="us-east-1")
        target = ["--target", uri, "--storage-driver", driver]
        adopt = ["adopt", *target, "--product-name", "p.zarr", "--yes-i-really-mean-it"]
        adopted = CliRunner().invoke(cli, adopt, env=env)
        assert adopted.exit_code == 0, adopted.output
        upgraded = CliRunner().invoke(
            cli, ["zarr", "upgrade", *target, "--yes-i-really-mean-it"], env=env
        )
        assert upgraded.exit_code == 0, upgraded.output

        expected = {p: d for p, d in _tree(reference, firecube=False).items() if d is not None}
        assert _bucket_files(client, bucket) == expected
        config = StorageConfig(
            storage_type="s3", storage_driver=driver, endpoint_url=endpoint, region="us-east-1",
            access_key="testing", secret_key="testing", path_style=True,
        )  # fmt: skip
        report = strict_compare_zarr_stores(
            uri, uri, storage_type="s3", storage_driver=driver, driver=StorageDriverConfig.from_storage_config(config),
            a_format=3, b_format=3,
        )  # fmt: skip
        assert report.equal and len(report.arrays) == 2 * len(ARRAYS)
    finally:
        server.stop()


RESTORE_RUNS = "snapshot-restore-"


def _snapshot_restore(store: Path, snapshot_id: str, *args: str, exit_code: int = 0):
    confirm = [] if "--dry-run" in args else ["--yes-i-really-mean-it"]
    command = ["snapshot", "restore", snapshot_id, "--target", store.as_uri(), *args, *confirm]
    result = CliRunner().invoke(cli, command)
    assert result.exit_code == exit_code, result.output
    return result


def _revised_store(base: Path, fmt: int) -> tuple[Path, str, dict[str, bytes | None]]:
    """An adopted store, retitled by a metadata revision: the store, the id of the revision's
    before snapshot and the tree the store had before the revision (`.firecube/` left out)."""
    store = _store(base, fmt)
    original = _tree(store, firecube=False)
    _apply(store, RETITLE)
    ((_, revision),) = _runs(store).items()
    assert _tree(store, firecube=False) != original
    return store, revision["before_snapshot"], original


@FORMATS
@DRIVERS
def test_restore_of_a_revisions_before_snapshot_brings_back_every_document_and_records_the_run(
    tmp_path, fmt, driver
):
    store, before_id, original = _revised_store(tmp_path, fmt)

    payload = json.loads(
        _snapshot_restore(store, before_id, "--storage-driver", driver, "-f", "json").stdout
    )

    assert _tree(store, firecube=False) == original
    ((run_id, meta),) = _runs(store, RESTORE_RUNS).items()
    assert (payload["outcome"], payload["run_id"], payload["snapshot"]) == (
        "restored",
        run_id,
        before_id,
    )
    assert (meta["op"], meta["status"], meta["snapshot"]) == ("snapshot_restore", "complete", before_id)  # fmt: skip
    assert meta["before_snapshot"] == payload["before_snapshot"]
    snapshots = json.loads(_cli(store, "snapshot", "list", "-f", "json").output)
    assert [(s["trigger"], s["snapshot_id"]) for s in snapshots] == [
        ("zarr-metadata-revision-before", before_id),
        ("snapshot-restore-before", payload["before_snapshot"]),
    ]  # no after snapshot
    assert not _claim_files(store)


UNKNOWN = ("--allow", "unknown")


def _list_row(store: Path, step_id: str) -> dict:
    (row,) = [r for r in _list_rows(store) if r["step_id"] == step_id]
    return row


def _undone_keys(row: dict) -> set[tuple[str, str]]:
    """The rewritten keys of an undone list row: JSON field `rewritten_keys`, as `changed_keys`."""
    assert row.get("state") == "undone", row
    return {(k["node_path"], k["key"]) for k in row["rewritten_keys"]}


def _hand_set_root(store: Path, **attrs: Any) -> None:
    """Set root attributes of a v3 store by hand: a change no revision made."""
    path = store / "zarr.json"
    doc = json.loads(path.read_text())
    doc["attributes"].update(attrs)
    path.write_text(json.dumps(doc))


@FORMATS
def test_revision_undone_by_a_restore_can_be_applied_again(tmp_path, fmt):
    store, before_id, _ = _revised_store(tmp_path, fmt)
    _snapshot_restore(store, before_id)
    assert "title" not in _attrs(store)

    _apply(store, RETITLE)  # the restored store is the planned before state again

    assert _attrs(store)["title"] == "Retitled"
    assert _attrs(store, "temp")["long_name"] == "Air temperature"
    assert [row.get("state") for row in _list_rows(store)] == [None, None]  # the latest write wins
    assert "already applied" in _apply(store, RETITLE).output
    assert len(_runs(store)) == 2


@FORMATS
def test_metadata_list_marks_a_revision_undone_by_a_restore(tmp_path, fmt):
    store, before_id, _ = _revised_store(tmp_path, fmt)
    _snapshot_restore(store, before_id)

    row = _list_row(store, RETITLE)
    text = _cli(store, "zarr", "metadata", "list").output.splitlines()

    assert _undone_keys(row) == RETITLE_KEYS
    (text_row,) = [line for line in text if RETITLE in line]
    assert "undone" in text_row.split("  ")  # the state is its own cell of the row
    assert all(key in text_row for key in ("title", "institution", "long_name"))


def test_ad_hoc_set_does_not_read_the_restore_records(tmp_path):
    store, before_id, _ = _revised_store(tmp_path, 3)
    _snapshot_restore(store, before_id)
    ((run_id, _),) = _runs(store, RESTORE_RUNS).items()
    journal = store / ".firecube" / "runs" / run_id / "plan.json"
    assert journal.is_file(), "a completed restore writes its run journal plan.json"
    document = json.loads(journal.read_text())
    document["rewritten_keys"] = "unreadable"  # valid JSON, but the keys cannot be read
    journal.write_text(json.dumps(document))
    assert "cannot be read" in _apply(store, RETITLE, exit_code=1).output  # the fault is live

    _set(store, "title=Ad hoc")

    assert _attrs(store)["title"] == "Ad hoc"


def test_unreadable_restore_run_is_refused_not_dropped_from_the_undone_state(tmp_path):
    store, before_id, _ = _revised_store(tmp_path, 3)
    _snapshot_restore(store, before_id)
    ((run_id, _),) = _runs(store, RESTORE_RUNS).items()
    run_dir = store / ".firecube" / "runs" / run_id
    assert (run_dir / "plan.json").is_file(), "the restore's journal stays readable"
    for segment in run_dir.glob("*.jsonl"):
        segment.unlink()
    (run_dir / "run.json").write_text("{not json")  # the run record cannot be read

    for command in (("list",), ("apply", RETITLE)):
        result = _cli(store, "zarr", "metadata", *command, exit_code=1)
        assert run_id in result.output and "cannot be read" in result.output


def test_orphaned_revision_run_with_a_journal_is_refused_and_an_unrecorded_one_is_read(
    tmp_path, subtests
):
    store, _, _ = _revised_store(tmp_path, 3)
    ((run_id, _),) = _runs(store).items()
    run_dir = store / ".firecube" / "runs" / run_id
    record = run_dir / "run.json"
    assert list(run_dir.glob("events-*.jsonl")) and (run_dir / "plan.json").is_file()
    for damage in ("unreadable", "missing"):
        if damage == "unreadable":
            record.write_text("{not json")
        else:
            record.unlink()
        held = _tree(store)
        for command in (("list",), ("apply", RETITLE)):
            with subtests.test(damage=damage, command=command[0]):
                result = _cli(store, "zarr", "metadata", *command, exit_code=1)
                assert run_id in result.output and "cannot be read" in result.output
                assert _tree(store) == held
    for segment in run_dir.glob("events-*.jsonl"):
        segment.unlink()  # the start was never recorded: a journal alone, nothing written
    with subtests.test(case="never recorded"):
        assert _list_rows(store) == []  # read without refusal; a run never started is not listed


def test_restore_journal_with_an_absent_or_unsupported_version_is_refused_as_unreadable(
    tmp_path, subtests
):
    store, before_id, _ = _revised_store(tmp_path, 3)
    _snapshot_restore(store, before_id)
    ((run_id, _),) = _runs(store, RESTORE_RUNS).items()
    journal = store / ".firecube" / "runs" / run_id / "plan.json"
    intact = journal.read_text()
    _cli(store, "zarr", "metadata", "list")  # the intact journal is accepted
    assert "schema_version" in json.loads(intact)
    for version in (None, "999"):
        document = json.loads(intact)
        if version is None:
            del document["schema_version"]
        else:
            document["schema_version"] = version
        journal.write_text(json.dumps(document))
        held = _tree(store)
        with subtests.test(version=version):
            result = _cli(store, "zarr", "metadata", "list", exit_code=1)
            assert run_id in result.output and "cannot be read" in result.output
            assert _tree(store) == held
    journal.write_text(intact)


def test_restore_that_writes_the_revisions_value_back_keeps_it_applied(tmp_path):
    store, before_id, _ = _revised_store(tmp_path, 3)
    ids = set(_snapshot_ids(store))
    _cli(store, "snapshot", "take")
    (in_effect,) = set(_snapshot_ids(store)) - ids
    _snapshot_restore(store, before_id)

    _snapshot_restore(store, in_effect)

    row = _list_row(store, RETITLE)
    assert row["status"] == "complete" and row.get("state") != "undone"
    assert "already applied" in _apply(store, RETITLE).output
    assert _attrs(store)["title"] == "Retitled"


@pytest.mark.parametrize("stored", ["old", None], ids=["a-string", "null"])
def test_restore_that_puts_back_a_removed_key_undoes_the_revision(tmp_path, monkeypatch, stored):
    monkeypatch.setattr(  # no installed step removes a key
        cli_test_plugin.SetAttrStep,
        "plan",
        lambda self, view: (cli_test_plugin.AttributePatch("", remove=("comment",)),),
    )
    store = _store(tmp_path, 3)
    _hand_set_root(store, comment=stored)  # a null value is not a removed key
    _apply(store, SET_ATTR)
    ((_, run),) = _runs(store).items()
    assert "comment" not in _attrs(store)

    _snapshot_restore(store, run["before_snapshot"])

    assert _attrs(store)["comment"] == stored
    (row,) = _list_rows(store)
    assert _undone_keys(row) == {("", "comment")}
    _apply(store, SET_ATTR)
    assert "comment" not in _attrs(store)


def test_partial_restore_lists_the_revision_undone_and_a_reapply_succeeds(tmp_path):
    store = _store(tmp_path, 3)
    _apply(store, RETITLE)
    _hand_set_root(store, title="Edited")  # an ad-hoc change of title alone
    ids = set(_snapshot_ids(store))
    _cli(store, "snapshot", "take")
    (taken,) = set(_snapshot_ids(store)) - ids
    _hand_set_root(store, title="Changed")

    _snapshot_restore(store, taken)  # rewrites title only: institution and long_name are as taken

    assert _attrs(store)["title"] == "Edited"
    assert _undone_keys(_list_row(store, RETITLE)) == {("", "title")}
    _apply(store, RETITLE)
    assert _attrs(store)["title"] == "Retitled"


def test_value_digest_treats_nan_as_equal_to_nan_and_unlike_other_values():
    nan = value_digest(float("nan"))
    assert nan == value_digest(float("nan"))
    assert {value_digest(None), value_digest(0), value_digest("nan")}.isdisjoint({nan})


def test_undone_state_compares_canonical_json_values(tmp_path, subtests):
    """A restore decides by the canonical JSON of the value, not by Python equality."""

    def restored_row(name: str, make_revision, written: Any) -> dict:
        """The one list row of a store whose revision wrote `probe`, then a restore wrote `written`."""
        (tmp_path / name).mkdir()
        store = _store(tmp_path / name, 3)
        make_revision(store)
        _hand_set_root(store, probe=written)
        ids = set(_snapshot_ids(store))
        _cli(store, "snapshot", "take")
        (taken,) = set(_snapshot_ids(store)) - ids
        _hand_set_root(store, probe="other")
        _snapshot_restore(store, taken)
        (row,) = _list_rows(store)
        return row

    with subtests.test(msg="true over 1 is undone"):
        row = restored_row("bool", lambda s: _set(s, *UNKNOWN, "probe=1"), True)
        assert _undone_keys(row) == {("", "probe")}

    with subtests.test(msg="an object in another key order stays applied"):
        row = restored_row(
            "order", lambda s: _set(s, *UNKNOWN, 'probe={"a": 1, "b": 2}'), {"b": 2, "a": 1}
        )
        assert row["status"] == "complete" and row.get("state") != "undone"


def test_only_completed_runs_decide_whether_a_restore_undid_a_revision(
    tmp_path, monkeypatch, subtests
):
    with subtests.test(msg="an unfinished restore undoes nothing"):
        (tmp_path / "restore").mkdir()
        store, before_id, _ = _revised_store(tmp_path / "restore", 3)
        child = subprocess.run(  # dies after the restore wrote its journal, before it completed
            [sys.executable, "-c", HARD_EXIT_BEFORE_COMPLETION, store.as_uri(), before_id],
            capture_output=True, text=True, timeout=120,
        )  # fmt: skip
        assert child.returncode == 99, child.stderr
        ((run_id, meta),) = _runs(store, RESTORE_RUNS).items()
        assert meta["status"] == "started"
        assert (store / ".firecube" / "runs" / run_id / "plan.json").is_file()
        assert _list_row(store, RETITLE).get("state") != "undone"

    with subtests.test(msg="an unfinished revision is never marked undone"):
        (tmp_path / "revision").mkdir()
        store = _store(tmp_path / "revision", 3)
        _apply_hurt(store, monkeypatch, "failed", "apply", RETITLE)
        ((_, run),) = _runs(store).items()
        assert run["status"] == "failed"
        _snapshot_restore(store, run["before_snapshot"])
        (row,) = _list_rows(store)
        assert row.get("state") != "undone"


def test_journal_entry_with_a_value_that_is_not_a_string_is_refused_as_unreadable(
    tmp_path, subtests
):
    store, before_id, _ = _revised_store(tmp_path, 3)
    _snapshot_restore(store, before_id)
    ((revision_id, _),) = _runs(store).items()
    ((restore_id, _),) = _runs(store, RESTORE_RUNS).items()
    for run_id, field in [(revision_id, "changed_keys"), (restore_id, "rewritten_keys")]:
        journal = store / ".firecube" / "runs" / run_id / "plan.json"
        intact = journal.read_text()
        document = json.loads(intact)
        document[field][0]["digest"] = 5
        journal.write_text(json.dumps(document))
        with subtests.test(msg=field):
            result = _cli(store, "zarr", "metadata", "list", exit_code=1)
            assert run_id in result.output and "cannot be read" in result.output
        journal.write_text(intact)


@FORMATS
def test_restore_dry_run_names_the_documents_of_the_real_run_and_writes_nothing(tmp_path, fmt):
    store, before_id, _ = _revised_store(tmp_path, fmt)
    tree = _tree(store)

    preview = json.loads(_snapshot_restore(store, before_id, "--dry-run", "-f", "json").stdout)
    table = _snapshot_restore(store, before_id, "--dry-run").output

    assert _tree(store) == tree  # no document, run, snapshot or claim
    real = json.loads(_snapshot_restore(store, before_id, "-f", "json").stdout)
    assert preview["outcome"] == "dry-run" and preview["run_id"] is None
    assert real["documents"] and preview["documents"] == real["documents"]
    assert {p for p in real["documents"] if f"would write {p}" not in table} == set()


@FORMATS
def test_restore_after_an_append_grew_an_array_and_restore_of_latest_exit_1_and_write_nothing(
    tmp_path, fmt, subtests
):
    store = _store(tmp_path, fmt)
    _cli(store, "snapshot", "take")
    (snapshot_id,) = _snapshot_ids(store)
    zarr.open_array(store, path="temp", mode="r+", zarr_format=fmt).resize((6, 3))  # an append
    tree = _tree(store)
    for name, given, args, reason in [
        ("grown-run", snapshot_id, [], "temp: shape changed"),
        ("grown-dry-run", snapshot_id, ["--dry-run"], "temp: shape changed"),
        ("latest", "latest", [], "latest"),
    ]:
        with subtests.test(msg=name):
            refusal = _snapshot_restore(store, given, *args, exit_code=1).output
            assert reason in refusal
            assert _tree(store) == tree


@FORMATS
@DRIVERS
# Exit 70: an OSError that no command classifies is an internal error.
@pytest.mark.parametrize(
    ("failure", "exit_code"),
    [(KeyboardInterrupt, 130), (OSError, 70)],
    ids=["interrupt", "oserror"],
)
def test_interrupted_restore_records_the_run_failed_frees_the_claim_and_a_rerun_converges(
    tmp_path, monkeypatch, fmt, driver, failure, exit_code
):
    store, before_id, original = _revised_store(tmp_path, fmt)
    revised = _tree(store, firecube=False)
    real_publish, published = metadata_authority.publish_raw, []

    def publish(authority, target, path, *args, **kwargs):
        if published:  # the second publication fails
            raise failure("injected")
        published.append(path)
        return real_publish(authority, target, path, *args, **kwargs)

    with monkeypatch.context() as crash:
        crash.setattr(metadata_authority, "publish_raw", publish)
        _snapshot_restore(store, before_id, "--storage-driver", driver, exit_code=exit_code)
    ((run_id, meta),) = _runs(store, RESTORE_RUNS).items()
    assert meta["status"] == "failed" and not _claim_files(store)
    partial = _tree(store, firecube=False)
    assert len(published) == 1  # the first publication went through, the second failed
    assert {p for p in partial if partial[p] != revised[p]} == set(published)

    _snapshot_restore(store, before_id, "--storage-driver", driver)

    assert _tree(store, firecube=False) == original
    statuses = {r: m["status"] for r, m in _runs(store, RESTORE_RUNS).items()}
    assert sorted(statuses.values()) == ["complete", "failed"] and statuses[run_id] == "failed"


HARD_EXIT = """
import os, sys
from firecube import open_product
from firecube.core.controlplane import ChunkManager

real = ChunkManager.take_snapshot
def take_then_die(self, *args, **kwargs):
    real(self, *args, **kwargs)
    os._exit(99)
ChunkManager.take_snapshot = take_then_die
with open_product(sys.argv[1], format="zarr") as product:
    product.snapshot.restore(sys.argv[2])
"""


@FORMATS
def test_killed_restore_is_recovered_by_runs_abandon_and_the_rerun_converges(tmp_path, fmt):
    store, before_id, original = _revised_store(tmp_path, fmt)
    revised = _tree(store, firecube=False)

    child = subprocess.run(
        [sys.executable, "-c", HARD_EXIT, store.as_uri(), before_id],
        capture_output=True, text=True, timeout=120,
    )  # fmt: skip
    assert child.returncode == 99, child.stderr

    ((run_id, meta),) = _runs(store, RESTORE_RUNS).items()
    assert meta["status"] == "started" and len(_claim_files(store)) == 1
    assert _tree(store, firecube=False) == revised  # no document was written
    held = _tree(store)
    _snapshot_restore(store, before_id, exit_code=1)  # the dead owner's claim still holds
    assert _tree(store) == held
    abandon = ["chunks", "runs", "abandon", "--target", store.as_uri(), "--run-id", run_id]
    result = CliRunner().invoke(cli, [*abandon, "--reason", "killed", "--yes-i-really-mean-it"])
    assert result.exit_code == 0, result.output
    assert not _claim_files(store) and _runs(store, RESTORE_RUNS)[run_id]["status"] == "abandoned"
    _sweep_tombstones(store)

    _snapshot_restore(store, before_id)

    assert _tree(store, firecube=False) == original


@FORMATS
def test_restore_of_a_snapshot_from_an_earlier_run_of_the_same_revision_keeps_it_applied(
    tmp_path, fmt
):
    store = _store(tmp_path, fmt)
    _apply(store, RETITLE)
    ids = set(_snapshot_ids(store))
    _cli(store, "snapshot", "take")
    (first_run_state,) = set(_snapshot_ids(store)) - ids
    ((_, revision),) = _runs(store).items()
    _snapshot_restore(store, revision["before_snapshot"])
    _apply(
        store, RETITLE
    )  # a second run of the same revision: only the last-modifier stamp differs

    _snapshot_restore(store, first_run_state)

    rows = [r for r in _list_rows(store) if r["step_id"] == RETITLE]
    assert len(rows) == 2 and all(
        r["status"] == "complete" and r.get("state") != "undone" for r in rows
    )
    # only the last-modifier stamp differs
    assert "already applied" in _apply(store, RETITLE).output


@FORMATS
def test_foreign_edit_of_the_consolidated_image_alone_is_not_taken_for_an_applied_step(
    tmp_path, fmt
):
    store = _store(tmp_path, fmt)
    _apply(store, RETITLE)
    image_path = store / IMAGE[fmt]
    document = json.loads(image_path.read_text())
    entries = (document if fmt == 2 else document["consolidated_metadata"])["metadata"]
    (entries["temp/.zattrs"] if fmt == 2 else entries["temp"]["attributes"])["foreign"] = 1
    image_path.write_text(json.dumps(document))  # the root stamp is as the revision wrote it
    edited = _tree(store)

    refusal = _apply(store, RETITLE, exit_code=1).output

    assert "already applied" not in refusal
    assert _tree(store) == edited


def test_missing_document_a_revision_created_is_not_taken_for_an_applied_step(tmp_path):
    store = _store(tmp_path, 2)
    (store / "x/.zattrs").unlink()  # array x holds no attribute document before the revision
    attribute = ("node=x", "key=long_name", "value=Axis")
    _set_attr(store, *attribute)
    assert (store / "x/.zattrs").is_file()
    (store / "x/.zattrs").unlink()
    gone = _tree(store)

    refusal = _set_attr(store, *attribute, exit_code=1).output

    assert "already applied" not in refusal and "x/.zattrs" in refusal
    assert _tree(store) == gone


HARD_EXIT_BEFORE_COMPLETION = """
import os, sys
from firecube import open_product
from firecube.core.controlplane import ChunkManager

def die(self, *args, **kwargs):
    os._exit(99)
ChunkManager.record_maintenance_completed = die
with open_product(sys.argv[1], format="zarr") as product:
    product.snapshot.restore(sys.argv[2])
"""


@pytest.mark.parametrize("claim", ["held", "gone"])
def test_rerun_of_a_killed_restore_refuses_naming_the_run_and_runs_abandon(tmp_path, claim):
    store, before_id, original = _revised_store(tmp_path, 3)
    child = subprocess.run(
        [sys.executable, "-c", HARD_EXIT_BEFORE_COMPLETION, store.as_uri(), before_id],
        capture_output=True, text=True, timeout=120,
    )  # fmt: skip
    assert child.returncode == 99, child.stderr
    ((run_id, meta),) = _runs(store, RESTORE_RUNS).items()
    assert meta["status"] == "started" and len(_claim_files(store)) == 1
    assert _tree(store, firecube=False) == original  # every document was written
    if claim == "gone":
        _claim_files(store)[0].unlink()  # the run stays unfinished, nothing holds the product
    held = _tree(store)

    # a left run refuses; it never reports that nothing is written
    result = _snapshot_restore(store, before_id, exit_code=1)

    assert run_id in result.output and "chunks runs abandon" in result.output
    assert _tree(store) == held


def test_restore_refuses_a_held_claim_on_a_snapshotted_store_without_a_control_plane(tmp_path):
    store = _store(tmp_path, 3, adopt=False)
    with _open(store) as product:
        snapshot = product.manager.take_snapshot(
            product.label, run_id=None, trigger="manual", consistency="observation"
        )
        with hold_exclusive_maintenance(product.manager, "p.zarr", "holder"):
            held = _tree(store)

            result = _snapshot_restore(store, snapshot.snapshot_id, exit_code=1)

            assert "nothing is written" not in result.output
            assert _tree(store) == held


def _store_with_an_unparseable_restore_run(tmp_path: Path) -> tuple[Path, str]:
    """A store whose completed restore has a run.json that is not JSON and keeps its segments."""
    store, before_id, _ = _revised_store(tmp_path, 3)
    _snapshot_restore(store, before_id)
    ((run_id, _),) = _runs(store, RESTORE_RUNS).items()
    run_dir = store / ".firecube" / "runs" / run_id
    assert list(run_dir.glob("events-*.jsonl")) and (run_dir / "plan.json").is_file()
    (run_dir / "run.json").write_text("{not json")
    return store, run_id


def test_restore_run_with_unparseable_run_json_and_segments_is_refused_naming_the_run(
    tmp_path, subtests
):
    store, run_id = _store_with_an_unparseable_restore_run(tmp_path)

    for command in (("list",), ("apply", RETITLE)):
        with subtests.test(command=command[0]):
            # the unreadable run refuses
            result = _cli(store, "zarr", "metadata", *command, exit_code=1)
            assert run_id in result.output and "cannot be read" in result.output


def test_runs_abandon_by_id_succeeds_for_a_run_with_unparseable_run_json_and_no_segments(tmp_path):
    store, run_id = _store_with_an_unparseable_restore_run(tmp_path)
    for segment in (store / ".firecube" / "runs" / run_id).glob("events-*.jsonl"):
        segment.unlink()  # only run.json is left of the record, and it is not JSON
    abandon = ["chunks", "runs", "abandon", "--target", store.as_uri(), "--run-id", run_id]

    result = CliRunner().invoke(cli, [*abandon, "--reason", "broken", "--yes-i-really-mean-it"])

    assert result.exit_code == 0, result.output
    assert "JSONDecodeError" not in result.output
    listed = json.loads(_cli(store, "chunks", "runs", "list", "-f", "json").stdout)
    assert {r["run_id"]: r["status"] for r in listed}[run_id] == "abandoned"
    _set(store, "title=After")  # the next admission no longer meets the damaged run
    assert _attrs(store)["title"] == "After"


def _fail_run_json_read(monkeypatch, run_id: str) -> None:
    """Make the storage read of one run's `run.json` raise, as a flaky object store does."""
    real = WalReader._read_run_json

    def read(self, uri):
        if run_id in uri.to_str():
            raise OSError("planted storage read failure")
        return real(self, uri)

    monkeypatch.setattr(WalReader, "_read_run_json", read)


def test_list_refuses_a_completed_restore_whose_run_record_the_storage_cannot_read(
    tmp_path, monkeypatch
):
    store, before_id, _ = _revised_store(tmp_path, 3)
    _snapshot_restore(store, before_id)
    ((run_id, _),) = _runs(store, RESTORE_RUNS).items()
    _fail_run_json_read(monkeypatch, run_id)

    result = _cli(store, "zarr", "metadata", "list", exit_code=1)

    assert run_id in result.output


@pytest.mark.parametrize(
    ("run_id", "unreadable"),
    [("snapshot-restore-storage-unreadable", True), ("ingest-unfinished", False)],
    ids=["unreadable-restore-run", "unfinished-run-of-another-command"],
)
def test_snapshot_restore_refuses_an_unfinished_or_unreadable_run_and_writes_nothing(
    tmp_path, monkeypatch, run_id, unreadable
):
    store, before_id, _ = _revised_store(tmp_path, 3)
    op = MAINTENANCE_OP_SNAPSHOT_RESTORE if unreadable else MAINTENANCE_OP_SCRUB
    with _open(store) as product:
        product.manager.record_maintenance_started(
            product=product.label, run_id=run_id, op=op, scope_meta={}
        )
    if unreadable:
        _fail_run_json_read(monkeypatch, run_id)
    held = _tree(store)

    _snapshot_restore(store, before_id, exit_code=1)

    assert _tree(store) == held


@pytest.mark.parametrize(
    "value",
    [np.float32(1.5), np.int64(7), np.array([1, 2, 3])],
    ids=["numpy-scalar-float", "numpy-scalar-int", "numpy-array"],
)
def test_patch_with_a_numpy_value_is_refused_naming_the_key_and_writes_nothing(
    tmp_path, monkeypatch, value
):
    """A plugin patch that holds a value JSON cannot carry is refused at plan time, exit 1.

    No document is written and no journal exists. The coherent snapshot taken before the
    plugin plans is a read-only control-plane record, so it is not asserted either way.
    """
    store = _store(tmp_path, 3)
    monkeypatch.setattr(
        cli_test_plugin.SetAttrStep,
        "plan",
        lambda self, view: (cli_test_plugin.AttributePatch("", set={"probe_numpy": value}),),
    )
    before = _tree(store, firecube=False)
    journals = sorted((store / ".firecube" / "runs").glob("*/plan.json"))

    result = _apply(store, SET_ATTR, *UNKNOWN, exit_code=1)

    assert "probe_numpy" in result.output
    assert _tree(store, firecube=False) == before
    assert sorted((store / ".firecube" / "runs").glob("*/plan.json")) == journals
    assert not _claim_files(store)
    assert "probe_numpy" not in _attrs(store)


@pytest.mark.parametrize(
    "value",
    [float("nan"), float("inf"), np.float64(1.5), np.str_("text")],
    ids=["nan", "infinity", "numpy-float64", "numpy-str"],
)
def test_patch_value_json_cannot_carry_is_refused_at_plan_time(tmp_path, monkeypatch, value):
    """NaN, Infinity and the NumPy subclasses of float and str are refused like any other non-JSON value."""
    store = _store(tmp_path, 3)
    monkeypatch.setattr(
        cli_test_plugin.SetAttrStep,
        "plan",
        lambda self, view: (cli_test_plugin.AttributePatch("", set={"probe_b2": value}),),
    )
    before = _tree(store, firecube=False)
    journals = sorted((store / ".firecube" / "runs").glob("*/plan.json"))

    result = _apply(store, SET_ATTR, *UNKNOWN, exit_code=1)

    assert "probe_b2" in result.output
    assert _tree(store, firecube=False) == before
    assert sorted((store / ".firecube" / "runs").glob("*/plan.json")) == journals
    assert "probe_b2" not in _attrs(store)


@FORMATS
@pytest.mark.parametrize("node", ["root", "array"])
def test_rerun_after_a_reserialised_document_compares_canonical_json_at_every_node(
    tmp_path, fmt, node
):
    """A key-order or whitespace-only rewrite of a document the step changed is not a hand edit.

    Every metadata document is compared as canonical JSON, the root document included.
    The root case passes at the base commit; the array case is what changed.
    """
    store = _store(tmp_path, fmt)
    _apply(store, RETITLE)
    ((run_id, _),) = _runs(store).items()
    path = store / {"root": {2: ".zattrs", 3: "zarr.json"}[fmt], "array": ARRAY_DOC[fmt]}[node]
    document = json.loads(path.read_text())
    path.write_text(json.dumps(document, indent=4, sort_keys=True))  # same JSON, other bytes
    assert path.read_bytes() != json.dumps(document).encode()

    result = _apply(store, RETITLE)

    assert "already applied" in result.output and run_id in result.output
    assert list(_runs(store)) == [run_id]


@FORMATS
def test_rerun_refuses_a_foreign_stamp_on_an_array_document_the_step_changed(tmp_path, fmt):
    """Only the root document's stamp is ignored: the same key on an array is a hand edit."""
    store = _store(tmp_path, fmt)
    _apply(store, RETITLE)
    path = store / ARRAY_DOC[fmt]
    document = json.loads(path.read_text())
    document.get("attributes", document)["firecube_last_modifier"] = {"run_id": "foreign"}
    path.write_text(json.dumps(document))
    edited = _tree(store)

    refusal = _apply(store, RETITLE, exit_code=1).output

    assert "already applied" not in refusal and ARRAY_DOC[fmt] in refusal
    assert _tree(store) == edited


@FORMATS
def test_rerun_is_applied_when_the_root_is_back_to_its_bytes_from_before_an_adopted_step(
    tmp_path, fmt
):
    store = _store(tmp_path, fmt, applied=True)
    path = store / {2: ".zattrs", 3: "zarr.json"}[fmt]
    unstamped = path.read_bytes()
    assert "adopted" in _apply(store, RETITLE).output  # the run changes the root only by its stamp
    path.write_bytes(unstamped)

    assert "already applied" in _apply(store, RETITLE).output


@pytest.mark.s3
@FORMATS
@DRIVERS
def test_restore_on_s3_brings_back_the_bytes_of_a_revision_and_a_dry_run_writes_nothing(
    tmp_path, fmt, driver
):
    import boto3  # S3 lane only: the default lane needs neither moto nor boto3
    from moto.server import ThreadedMotoServer

    source = _store(tmp_path, fmt, adopt=False)
    server = ThreadedMotoServer(port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        keys = {"aws_access_key_id": "testing", "aws_secret_access_key": "testing"}
        client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", **keys)
        bucket, uri = f"restore-{fmt}-{driver}", f"s3://restore-{fmt}-{driver}/p.zarr"
        client.create_bucket(Bucket=bucket)
        for key, data in _tree(source).items():
            if data is not None:
                client.put_object(Bucket=bucket, Key=f"p.zarr/{key}", Body=data)
        env = s3_env(endpoint, access_key="testing", secret_key="testing", region="us-east-1")

        def run(*args: str, confirm: bool = True):
            target = ["--target", uri, "--storage-driver", driver]
            result = CliRunner().invoke(
                cli, [*args, *target, *(["--yes-i-really-mean-it"] if confirm else [])], env=env
            )
            assert result.exit_code == 0, result.output
            return result

        def everything() -> dict[str, bytes]:
            pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket)
            return {
                o["Key"]: client.get_object(Bucket=bucket, Key=o["Key"])["Body"].read()
                for page in pages
                for o in page.get("Contents", [])
            }

        run("adopt", "--product-name", "p.zarr")
        original = _bucket_files(client, bucket)
        run("zarr", "metadata", "set", "title=BAD")
        assert _bucket_files(client, bucket) != original
        listed = json.loads(run("snapshot", "list", "-f", "json", confirm=False).stdout)
        before_id = listed[0]["snapshot_id"]

        held = everything()
        run("snapshot", "restore", before_id, "--dry-run", confirm=False)
        assert everything() == held  # a dry run writes no key of the bucket

        run("snapshot", "restore", before_id)
        assert _bucket_files(client, bucket) == original
        assert any(k.startswith(f"p.zarr/.firecube/runs/{RESTORE_RUNS}") for k in everything())
    finally:
        server.stop()

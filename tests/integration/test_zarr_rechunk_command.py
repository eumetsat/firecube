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

"""``firecube zarr rechunk`` on small pinned cubes. New module: the rechunk moves data and needs
its own fixtures (cubes pinned by an inventoried snapshot or a release, injected crashes and kills,
a moto bucket for versions)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import shutil
import subprocess
import sys
import threading
import weakref
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner
from zarr.codecs import BytesCodec, Crc32cCodec, GzipCodec, ShardingCodec, ZstdCodec
from zarr.core.metadata import ArrayV3Metadata
from zarr.core.metadata.v3 import RegularChunkGridMetadata

import firecube.maintenance.zarr.rechunk.copy as rk_copy
import firecube.maintenance.zarr.rechunk.plan as rk_plan
import firecube.maintenance.zarr.rechunk.publish as rk_publish
from firecube import STORED, ArrayLayout, LayoutProfile, LayoutRule, open_product
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.types import (
    ResolvedIndexRecord,
    compute_resolved_index_identity_hash,
)
from firecube.core.errors import ConfigurationError
from firecube.core.product.open import open_product as open_core
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.crosswalk import check_rows
from firecube.core.zarr.guard import metadata_authority
from firecube.core.zarr.metadata_documents import (
    MetadataDocument,
    MetadataDocumentKind,
    metadata_document_digest,
    parse_node_document,
)
from firecube.core.zarr.strict_compare import strict_compare_zarr_stores
from firecube.maintenance.release import pinned_store
from tests.integration._staged_helpers import s3_env

pytestmark = [pytest.mark.integration, pytest.mark.contract]

BYTES = {"name": "bytes", "configuration": {"endian": "little"}}
KEYS = {"name": "default", "configuration": {"separator": "/"}}
CRASH = "--chunks time=1,lat=3,lon=3 --shards time=4,lat=6,lon=6 --workers 1 --memory-budget 64KiB"
LAYOUTS = {  # flags; then chunks, shards and codecs of `temp` (None: not asserted)
    "rechunk": ("--chunks time=5,lat=4,lon=11 --shards none", (5, 4, 11), None, None),
    "reshard": ("--chunks time=1,lat=3,lon=3 --shards time=4,lat=6,lon=6", (1, 3, 3), (4, 6, 6), None),
    "recompress": ("--shards none --codec zstd:level=3", (2, 3, 3), None, [BYTES, {"name": "zstd", "configuration": {"level": 3}}]),
    "codec-chain": ("--shards none --codec blosc:cname=lz4 --codec crc32c", (2, 3, 3), None, [BYTES, {"name": "blosc", "configuration": {"cname": "lz4"}}, {"name": "crc32c", "configuration": {}}]),
    "two-stage": ("--chunks time=-1,lat=1,lon=1 --shards none --memory-budget 1000", (10, 1, 1), None, None),
}  # fmt: skip


def _values() -> dict[str, np.ndarray]:
    """What a copy loses: a chunk of fill, a chunk of one NaN payload, -0.0, NaT."""
    rng = np.random.default_rng(0)
    temp = rng.standard_normal((10, 13, 11)).astype("f4")
    temp[0:2, 0:3, 0:3] = np.nan
    temp[4:6, 3:6, 3:6] = np.array([0x7FC00001], dtype="u4").view("f4")[0]
    temp[9, 12, 10] = -0.0
    count = np.arange(130, dtype="i4").reshape(10, 13)
    count[8:] = -1
    time = np.arange(10).astype("M8[D]").astype("M8[ns]")
    time[7] = np.datetime64("NaT", "ns")
    return {
        "temp": temp,
        "sub/deep/count": count,
        "sub/mask": rng.random((13, 11)) > 0.5,
        "time": time,
    }


VALUES = _values()
EXPECTED = {path: hashlib.sha256(a.tobytes()).hexdigest() for path, a in VALUES.items()}


def _populate(store: Any, *, sharded: bool, plain: bool = False, **storage: Any) -> None:
    root = zarr.open_group(store, mode="w", zarr_format=3, storage_options=storage or None)
    groups = {"": root, "sub": root.create_group("sub")}
    groups["sub/deep"] = groups["sub"].create_group("deep")
    spec = {  # chunks, fill, dimension names, more options
        "temp": ((2, 3, 3), np.nan, "time lat lon", {"shards": (4, 6, 6)} if sharded else {}),
        "sub/deep/count": ((4, 5), -1, "time lat", {}),
        "sub/mask": ((5, 5), False, "lat lon", {}),
        "time": ((3,), np.datetime64("NaT", "ns"), "time", {}),
    }
    for path, (chunks, fill, dims, more) in spec.items():
        group, _, name = path.rpartition("/")
        groups[group].create_array(
            name, shape=VALUES[path].shape, dtype=VALUES[path].dtype, chunks=chunks, fill_value=fill,
            dimension_names=dims.split(), config={"write_empty_chunks": True},
            compressors=None if plain else "auto", **more,
        )[...] = VALUES[path]  # fmt: skip
    zarr.consolidate_metadata(root.store)


def _cli(line: str, *, driver: str = "fsspec", env: dict | None = None, code: int = 0):
    args = [*line.split(), *(["--storage-driver", driver] if driver else [])]
    out = CliRunner().invoke(cli, args, env=env)
    assert out.exit_code == code, out.output
    return out


def _pin(src: Path | str, driver: str = "fsspec", env: dict | None = None) -> str:
    """Pin a source the way a rechunk reads it: an inventoried snapshot. Returns the snapshot id."""
    taken = _cli(f"snapshot take -t {src if isinstance(src, str) else src.as_uri()} --inventory -f json", driver=driver, env=env)  # fmt: skip
    return json.loads(taken.stdout)["snapshot_id"]


def _build(base: Path, driver: str, sharded: bool, pin: bool = True, plain: bool = False) -> Path:
    """An adopted cube at base/src.zarr, pinned by an inventoried snapshot unless `pin` is False."""
    src = base / "src.zarr"
    _populate(src, sharded=sharded, plain=plain)
    _cli(f"adopt -t {src.as_uri()} --product-name p --yes-i-really-mean-it", driver=driver)
    if pin:
        _pin(src, driver)
    return src


def _rechunk(src: Path, dst: Path, flags: str = "", driver: str = "fsspec", code: int = 0):
    return _cli(
        f"zarr rechunk -t {src.as_uri()} --output {dst.as_uri()} {flags}", driver=driver, code=code
    )


def _tree(store: Path, *, control: bool = False) -> dict[str, bytes]:
    return {
        p.relative_to(store).as_posix(): p.read_bytes()
        for p in sorted(store.rglob("*"))
        if p.is_file() and (control or ".firecube" not in p.relative_to(store).parts)
    }


def _records(dst: Path) -> list[str]:
    return sorted(p.name for p in (dst / ".firecube" / "runs").glob("rechunked-*"))


def _digests(store: Any, **storage: Any) -> dict[str, str]:
    options = storage or None
    arrays = {p: zarr.open_array(store, path=p, mode="r", storage_options=options) for p in VALUES}
    got = {p: np.asarray(a[...]) for p, a in arrays.items()}
    assert {p: a.dtype for p, a in got.items()} == {p: a.dtype for p, a in VALUES.items()}
    return {path: hashlib.sha256(a.tobytes()).hexdigest() for path, a in got.items()}


def _clear_claims(*stores: Path) -> None:
    for store in stores:
        for claim in json.loads(
            _cli(f"chunks claims list -t {store.as_uri()} -f json", driver="").stdout
        ):
            domain = claim.get("domain") or claim["domain_id"]
            clear = f"chunks claims clear -t {store.as_uri()} --force --domain {domain}"
            _cli(f"{clear} --yes-i-really-mean-it", driver="")


def _hook(patch, owner: Any, attr: str, action: Callable[[], Any], when=lambda args, n: True):
    """Run `action` before the selected calls of `owner.attr`; the real call follows."""
    real, calls = getattr(owner, attr), []

    def hooked(*args: Any, **kwargs: Any) -> Any:
        calls.append(args)
        if when(args, len(calls)):
            action()
        return real(*args, **kwargs)

    patch.setattr(owner, attr, hooked)


def _boom() -> None:
    raise RuntimeError("injected")


@pytest.fixture(scope="module")
def cubes(tmp_path_factory):
    made: dict[tuple[str, bool], Path] = {}

    def get(driver: str = "fsspec", sharded: bool = False) -> Path:
        if (driver, sharded) not in made:
            made[driver, sharded] = _build(tmp_path_factory.mktemp(driver), driver, sharded)
        return made[driver, sharded]

    return get


@pytest.fixture(scope="module")
def cube0(cubes) -> Path:
    return cubes()


@pytest.fixture(scope="module")
def clean(tmp_path_factory):
    """The tree of an uninterrupted CRASH copy of a cube."""
    made: dict[tuple[Path, str], dict[str, bytes]] = {}

    def get(src: Path, driver: str = "fsspec", flags: str = CRASH) -> dict[str, bytes]:
        if (src, flags) not in made:
            dst = tmp_path_factory.mktemp("clean") / "t.zarr"
            _rechunk(src, dst, flags, driver)
            made[src, flags] = _tree(dst)
        return made[src, flags]

    return get


@pytest.mark.parametrize(
    ("driver", "sharded"), [("fsspec", 0), ("fsspec", 1), ("obstore", 0), ("obstore", 1)]
)
@pytest.mark.parametrize("layout", LAYOUTS)
def test_rechunk_keeps_every_bit_and_stores_the_requested_layout(
    cubes, tmp_path, driver, sharded, layout, subtests
):
    src, (flags, chunks, shards, codecs) = cubes(driver, bool(sharded)), LAYOUTS[layout]
    source, parent = _tree(src), _tree(src.parent, control=True)
    _rechunk(src, tmp_path / "dry.zarr", f"{flags} --dry-run", driver)
    with subtests.test("dry run writes nothing"):
        assert _tree(src.parent, control=True) == parent and not (tmp_path / "dry.zarr").exists()
    one, four = tmp_path / "w1.zarr", tmp_path / "w4.zarr"
    _rechunk(src, one, f"{flags} --workers 1 -f json", driver)
    _rechunk(src, four, f"{flags} --workers 4", driver)
    with subtests.test("strict compare is equal"):
        kinds = {"storage_type": "local", "storage_driver": driver, "a_format": 3, "b_format": 3}
        assert strict_compare_zarr_stores(src.as_uri(), one.as_uri(), **kinds).equal
    with subtests.test("decoded values hold the generated bits"):
        assert _digests(one) == EXPECTED
    arrays = {path: zarr.open_array(one / path, mode="r") for path in VALUES}
    with subtests.test("stored layout is the requested one"):
        assert (arrays["temp"].chunks, arrays["temp"].shards) == (chunks, shards)
        stored = json.loads((one / "temp" / "zarr.json").read_text())
        assert codecs is None or stored["codecs"] == codecs
        assert stored["chunk_key_encoding"] == KEYS
        assert json.loads((one / ".firecube" / "product.json").read_text())["product"] == "p"
    with subtests.test("workers 1 and 4 write byte-identical trees"):
        assert _tree(one) == _tree(four)
    with subtests.test("a complete target reruns as already-complete and refuses another layout"):
        again = _rechunk(src, one, f"{flags} --workers 1 -f json", driver)
        assert json.loads(again.stdout)["outcome"] == "already-complete"
        before = _tree(one, control=True)
        _rechunk(src, one, "--chunks time=3,lat=3,lon=3 --shards none", driver, code=1)
        assert _tree(one, control=True) == before
    with subtests.test("the source is unchanged and no scratch file is left"):
        assert _tree(src) == source
        assert not [p for p in tmp_path.glob("*.rechunk-scratch/**/*") if p.is_file()]


def test_rechunk_names_the_new_store_output_in_messages_json_and_the_journal_keeps_target(
    cube0, tmp_path
):
    dst = tmp_path / "t.zarr"
    assert "would create the output" in _rechunk(cube0, dst, f"{CRASH} --dry-run").output
    shown = _rechunk(cube0, dst, CRASH).output
    assert "verified: the output equals the source bit for bit on 4 arrays" in shown
    other = tmp_path / "u.zarr"
    payload = json.loads(_rechunk(cube0, other, f"{CRASH} -f json").stdout)
    assert payload["output"] == other.as_uri() and "target" not in payload
    shown_buffers = {b["name"] for a in payload["plan"]["arrays"] for b in a["buffers"]}
    assert "output unit copy" in shown_buffers and not any(
        n.startswith("target") for n in shown_buffers
    )
    (journal,) = (other / ".firecube" / "runs").glob("rechunk-*/plan.json")
    kept = {
        b["name"] for a in json.loads(journal.read_text())["plan"]["arrays"] for b in a["buffers"]
    }
    assert "target unit copy" in kept and not any(n.startswith("output") for n in kept)


def test_rechunk_run_records_the_zarr_rechunk_op_not_a_metadata_revision(cube0, tmp_path):
    dst = tmp_path / "t.zarr"
    _rechunk(cube0, dst, CRASH)
    (run_dir,) = (dst / ".firecube" / "runs").glob("rechunk-*")
    last = [json.loads(ln) for p in sorted(run_dir.glob("events-*.jsonl")) for ln in p.open()][-1]
    assert (last["meta"]["op"], last["record"]["status"]) == ("zarr_rechunk", "complete")
    assert not list((dst / ".firecube" / "runs").glob("zarr-metadata-revision-*"))


RECHUNK_INDEX = "--chunks timestamp=50,x=10,lat=10"


@pytest.fixture(scope="module")
def indexed_rechunk(tmp_path_factory):
    """(source, destination, empty input dir) of a rechunk of a preallocated and ingested cube."""
    base = tmp_path_factory.mktemp("indexed")
    src, data, plugin = base / "src.zarr", base / "in", "direct_zarr_capable_test_plugin"
    data.mkdir()
    common = f"-t {src.as_uri()} --write-mode direct -i {data.as_uri()}"
    _cli(f"zarr preallocate {plugin} {common} --slot-start 0 --slot-end 1000", driver="")
    _cli(f"ingest {plugin} {common} --slot-start 0 --slot-end 100", driver="")
    _pin(src, driver="")
    dst = base / "dst.zarr"
    _rechunk(src, dst, RECHUNK_INDEX, driver="")
    return src, dst, data


def test_rechunk_carries_the_resolved_index_record_to_the_destination(indexed_rechunk):
    src, dst, _data = indexed_rechunk
    current = Path("index") / "current.json"
    src_record = json.loads((src / ".firecube" / current).read_text())
    assert (dst / ".firecube" / current).is_file(), "destination has no index/current.json"
    dst_record = json.loads((dst / ".firecube" / current).read_text())
    root_hash = json.loads((dst / "zarr.json").read_text())["attributes"][
        "firecube_resolved_index_identity_hash"
    ]
    assert dst_record["identity_hash"] == src_record["identity_hash"] == root_hash
    assert dst_record["index"] == src_record["index"]


def test_ingest_into_a_rechunked_destination_does_not_conflict_on_the_index(indexed_rechunk):
    _src, dst, data = indexed_rechunk
    plugin = "direct_zarr_capable_test_plugin"
    line = f"ingest {plugin} -t {dst.as_uri()} --write-mode direct -i {data.as_uri()}"
    out = CliRunner().invoke(cli, f"{line} --slot-start 100 --slot-end 200 --dry-run".split())
    index = re.search(r'"index": \{\s*"status": "(\w+)",\s*"reason": (.*)', out.output)
    assert index, out.output
    assert (out.exit_code, index.group(1), index.group(2)) == (0, "unchanged", "null")


def test_rechunk_of_a_source_without_an_index_record_yields_a_destination_without_one(
    cube0, tmp_path
):
    dst = tmp_path / "t.zarr"
    _rechunk(cube0, dst, CRASH)
    assert not (dst / ".firecube" / "index" / "current.json").exists()
    attributes = json.loads((dst / "zarr.json").read_text()).get("attributes", {})
    assert "firecube_resolved_index_identity_hash" not in attributes


@pytest.mark.parametrize(
    ("zarr_format", "held"),
    [  # a zip holds only v3
        (3, "nothing"), (3, "a plain snapshot"), (3, "a zip release"), (3, "a store release"),
        (2, "nothing"), (2, "a plain snapshot"), (2, "a store release"),
    ],
)  # fmt: skip
def test_source_without_an_inventoried_snapshot_or_a_pinned_release_exits_2_and_names_the_pin(
    v2cube, tmp_path, zarr_format, held
):
    if zarr_format == 3:
        src = _build(tmp_path / "s", "fsspec", False, pin=False)
    else:  # an export holds a completeness record and a snapshot of its own, and pins nothing
        src = shutil.copytree(v2cube()[1], tmp_path / "s.zarr")
    uri = src.as_uri()
    if held == "a plain snapshot":
        _cli(f"snapshot take -t {uri}")
    elif held != "nothing":  # a copied release holds its bytes in the artifact, not in the source
        artifact = tmp_path / ("r.zip" if held == "a zip release" else "r.zarr")
        _cli(f"release create 1.0 -t {uri} --output {artifact.as_uri()} --yes-i-really-mean-it")
    before, dst = _tree(tmp_path, control=True), tmp_path / "t.zarr"
    out = _rechunk(src, dst, "--shards none -f json", code=2)
    assert f"firecube snapshot take --target {uri} --inventory" in " ".join(out.output.split())
    assert not dst.exists() and _tree(tmp_path, control=True) == before


def test_inventoried_snapshot_pins_the_source_and_a_later_plain_snapshot_does_not_unpin_it(
    tmp_path,
):
    src, dst = _build(tmp_path / "s", "fsspec", False, pin=False), tmp_path / "t.zarr"
    pinned = _pin(src)
    _cli(f"snapshot take -t {src.as_uri()}")  # newer than the pin, and without an inventory
    result = json.loads(_rechunk(src, dst, "--shards none -f json").stdout)
    assert (result["guarantee"], result["source_release"]) == ("inventory", "")
    assert result["source_snapshot"] == pinned
    assert _digests(dst) == EXPECTED and _compare(src, dst, 3, 3).equal
    (record,) = (dst / ".firecube" / "runs").glob("rechunked-*/plan.json")
    kept = json.loads(record.read_text())["source"]
    assert (kept["guarantee"], kept["release"], kept["snapshot"]) == ("inventory", "", pinned)


def _edit_attributes(store: Path) -> None:
    document = json.loads((store / "temp/zarr.json").read_text())
    document["attributes"] = {"edited": True}
    (store / "temp/zarr.json").write_text(json.dumps(document))


def _flip_a_chunk_byte(store: Path) -> None:
    chunk = store / "temp/c/0/0/0"
    saved = chunk.read_bytes()
    chunk.write_bytes(saved[:-1] + bytes([saved[-1] ^ 0xFF]))


CHANGES = {  # what moves in a pinned source: the object it names, and the edit
    "metadata edited": ("temp/zarr.json", _edit_attributes),
    "chunk byte flipped": ("temp/c/0/0/0", _flip_a_chunk_byte),
}


@pytest.mark.parametrize("change", CHANGES)
def test_source_changed_after_its_pin_is_refused_with_no_completeness_record(tmp_path, change):
    culprit, edit = CHANGES[change]
    src, dst = _build(tmp_path / "s", "fsspec", False, pin=False, plain=True), tmp_path / "t.zarr"
    pinned = _pin(src)
    edit(src)
    out = _rechunk(src, dst, f"{CRASH} --workers 1", code=1)
    assert culprit in out.output and pinned in out.output and not _records(dst)
    if change == "metadata edited":  # the metadata is compared before the copy starts
        assert not dst.exists()


@pytest.mark.parametrize("change", CHANGES)
def test_resume_refuses_a_source_changed_after_the_journals_pin_even_after_a_new_snapshot(
    tmp_path, monkeypatch, change
):
    culprit, edit = CHANGES[change]
    src, dst = _build(tmp_path / "s", "fsspec", False, pin=False, plain=True), tmp_path / "t.zarr"
    pinned, (owner, attr, when) = _pin(src), PHASES["mid-payload"]
    with monkeypatch.context() as hurt:
        _hook(hurt, owner, attr, _boom, when)
        _rechunk(src, dst, CRASH, code=70)
    edit(src)
    _pin(src)  # records the changed source: it must not replace the pin the journal recorded
    out = _rechunk(src, dst, CRASH, code=1)
    assert culprit in out.output and pinned in out.output and not _records(dst)


@pytest.mark.parametrize("state", ["stopped after the array documents", "complete"])
def test_rerun_after_a_newer_snapshot_of_unchanged_bytes_keeps_the_pin_the_journal_recorded(
    clean, tmp_path, monkeypatch, state
):
    src, dst = _build(tmp_path / "s", "fsspec", False, pin=False), tmp_path / "t.zarr"
    first, (owner, attr, when) = _pin(src), PHASES["after-array-documents"]
    if state == "complete":
        _rechunk(src, dst, CRASH)
    else:
        with monkeypatch.context() as hurt:
            _hook(hurt, owner, attr, _boom, when)
            _rechunk(src, dst, CRASH, code=70)
    assert _pin(src) != first  # the same bytes, a newer pin
    before = _tree(dst, control=True)
    again = json.loads(_rechunk(src, dst, f"{CRASH} -f json").stdout)
    assert again["outcome"] == ("already-complete" if state == "complete" else "rechunked")
    assert (again["source_snapshot"], again["source_release"]) == (first, "")
    (record,) = (dst / ".firecube" / "runs").glob("rechunked-*/plan.json")
    assert json.loads(record.read_text())["source"]["snapshot"] == first
    assert _tree(dst) == clean(src)
    assert state != "complete" or _tree(dst, control=True) == before


def test_resume_refuses_a_journal_that_recorded_a_copied_release_as_its_pin(tmp_path, monkeypatch):
    src, dst = _build(tmp_path / "s", "fsspec", False, pin=False), tmp_path / "t.zarr"
    _pin(src)
    owner, attr, when = PHASES["mid-payload"]
    with monkeypatch.context() as hurt:
        _hook(hurt, owner, attr, _boom, when)
        _rechunk(src, dst, CRASH, code=70)
    artifact = (tmp_path / "r.zip").as_uri()
    made = _cli(f"release create 1.0 -t {src.as_uri()} --output {artifact} --yes-i-really-mean-it -f json")  # fmt: skip
    release = json.loads(made.stdout)["release"]
    (journal,) = (dst / ".firecube" / "runs").glob("rechunk-*/plan.json")
    document = json.loads(journal.read_text())  # the shape an older run wrote: the copied release
    pin = {"release": "1.0", "snapshot": release["snapshot"], "inventory": release["inventory"]}
    journal.write_text(json.dumps({**document, "source": {**document["source"], **pin}}))
    stopped = _tree(dst, control=True)
    out = _rechunk(src, dst, CRASH, code=1)
    assert "not this source, pin and layout" in " ".join(out.output.split())
    assert _tree(dst, control=True) == stopped and not _records(dst)


@pytest.mark.parametrize("edit", ["none", "before its upgrade", "after its upgrade"])
def test_upgraded_export_is_a_source_unless_it_was_edited_and_then_refused_as_completeness(
    v2cube, tmp_path, edit
):
    store, out = shutil.copytree(v2cube()[1], tmp_path / "e.zarr"), tmp_path / "t.zarr"
    if edit == "before its upgrade":
        (store / "temp/.zattrs").write_text(json.dumps({"edited": True}))
        zarr.consolidate_metadata(store)  # the edit then agrees with the consolidated image
    _cli(f"zarr upgrade -t {store.as_uri()} --yes-i-really-mean-it", driver="")
    if edit == "after its upgrade":
        _edit_attributes(store)
    _pin(store)
    result = _rechunk(store, out, "--shards none -f json", code=0 if edit == "none" else 1)
    if edit == "none":
        assert json.loads(result.stdout)["guarantee"] == "inventory"
        assert _hex(out) == HEX and _compare(store, out, 3, 3).equal
    else:
        assert "completeness" in result.output and not out.exists()


def test_same_size_source_overwrite_mid_copy_fails_the_inventory_check(tmp_path, monkeypatch):
    src = _build(tmp_path / "s", "fsspec", False, plain=True)  # a flipped byte decodes
    chunk = next(p for p in sorted((src / "temp" / "c").rglob("*")) if p.is_file())
    saved = chunk.read_bytes()
    flip = lambda: chunk.write_bytes(saved[:-1] + bytes([saved[-1] ^ 0xFF]))  # noqa: E731
    _hook(monkeypatch, rk_copy._Writer, "write", flip, lambda args, n: n == 2)
    out = _rechunk(src, tmp_path / "t.zarr", CRASH, code=1)
    assert "temp/c" in out.output and not _records(tmp_path / "t.zarr")


CRASH_V2 = (
    "--chunks time=1,lat=3,lon=3 --shards none --workers 1 --memory-budget 64KiB --zarr-format 2"
)
PHASES = {
    "mid-payload": (rk_copy._Writer, "write", lambda args, n: n == 5),
    "after-array-documents": (
        metadata_authority, "publish_raw",
        lambda args, n: args[2].endswith(".zgroup") or json.loads(args[3]).get("node_type") == "group",
    ),
    "after-group-and-root-documents": (rk_publish, "_verify", lambda args, n: True),
    "after-completeness-record": (ChunkManager, "record_maintenance_completed", lambda args, n: True),
}  # fmt: skip


@pytest.mark.parametrize("zarr_format", [3, 2])
@pytest.mark.parametrize("phase", PHASES)
def test_run_stopped_at_each_phase_resumes_to_the_clean_tree(
    cube0, clean, tmp_path, monkeypatch, phase, zarr_format, subtests
):
    dst, (owner, attr, when) = tmp_path / "t.zarr", PHASES[phase]
    flags = CRASH if zarr_format == 3 else CRASH_V2
    with monkeypatch.context() as hurt:
        _hook(hurt, owner, attr, _boom, when)
        _rechunk(cube0, dst, flags, code=70)
    assert (len(_records(dst)) == 1) == (phase == "after-completeness-record")
    (stopped,) = [p.name for p in (dst / ".firecube" / "runs").glob("rechunk-*")]
    resumed = json.loads(_rechunk(cube0, dst, f"{flags} -f json").stdout)
    with subtests.test("the tree is the clean run's and holds one completeness record"):
        assert _tree(dst) == clean(cube0, "fsspec", flags) and len(_records(dst)) == 1
        (record,) = (dst / ".firecube" / "runs").glob("rechunked-*/plan.json")
        assert json.loads(record.read_text()).get("zarr_format", 3) == zarr_format
        assert (dst / "zarr.json").exists() == (zarr_format == 3)
    with subtests.test("the failed run resumes under a new id"):
        assert resumed["resumed_from"] == stopped != resumed["run_id"]


_KILL = {  # a write dies after half a chunk: os._exit inside the driver's own write
    "fsspec": """
import contextlib, itertools, os, zarr.storage._local as local
real, count = local._atomic_write, itertools.count()
@contextlib.contextmanager
def dying(path, mode, exclusive=False):
    with real(path, mode, exclusive=exclusive) as f:
        if "/c/" in str(path) and next(count) == 2:
            f.write(b"half")
            f.flush()
            os._exit(19)
        yield f
local._atomic_write = dying
""",
    "obstore": """
import os, obstore
real = obstore.put_async
async def put_async(store, key, payload, **kwargs):
    async def half():
        yield b"half"
        os._exit(19)
    return await real(store, key, half() if "/c/" in str(key) else payload, **kwargs)
obstore.put_async = put_async
""",
}
_RUN = "\nimport sys\nfrom click.testing import CliRunner\nfrom firecube.cli.main import cli\nCliRunner().invoke(cli, sys.argv[1:])\n"


@pytest.mark.parametrize(
    ("killed", "resumed", "leftover"),
    [("fsspec", "fsspec", ".partial"), ("obstore", "obstore", "#"), ("obstore", "fsspec", "#")],
    ids=["fsspec", "obstore", "obstore-resumed-by-fsspec"],
)
def test_hard_killed_copy_resumes_to_a_tree_without_partial_or_staged_files(
    cubes, clean, tmp_path, killed, resumed, leftover
):
    src, dst = cubes(killed), tmp_path / "t.zarr"
    line = (
        f"zarr rechunk -t {src.as_uri()} --output {dst.as_uri()} {CRASH} --storage-driver {killed}"
    )
    child = [sys.executable, "-c", _KILL[killed] + _RUN, *line.split()]
    assert subprocess.run(child, capture_output=True, text=True, timeout=240).returncode == 19
    assert any(leftover in p.name for p in dst.rglob("*"))
    _rechunk(src, dst, CRASH, resumed, code=1)  # both claims are still held
    _clear_claims(src, dst)
    _rechunk(src, dst, CRASH, resumed)
    assert not any(leftover in p.name for p in dst.rglob("*"))
    assert _tree(dst) == clean(src, killed) and len(_records(dst)) == 1


@pytest.mark.parametrize("store", ["source", "target"])
def test_losing_either_claim_stops_the_writer_before_any_document(
    cube0, tmp_path, monkeypatch, store
):
    dst = tmp_path / "t.zarr"
    claims = (cube0 if store == "source" else dst) / ".firecube" / "claims"
    lose = lambda: [c.unlink() for c in claims.rglob("*.json")]  # noqa: E731
    _hook(monkeypatch, rk_copy._Writer, "write", lose, lambda args, n: n == 3)
    _rechunk(cube0, dst, CRASH, code=1)
    assert not (dst / "zarr.json").exists() and not _records(dst)


@pytest.mark.parametrize(
    "change", ["--chunks time=2,lat=3,lon=3", "--workers 2", "--memory-budget 128KiB"]
)
def test_resume_with_another_layout_workers_or_budget_refuses(
    cube0, clean, tmp_path, monkeypatch, change
):
    dst = tmp_path / "t.zarr"
    _hook(monkeypatch, rk_copy._Writer, "write", _boom, lambda args, n: n == 3)
    _rechunk(cube0, dst, CRASH, code=70)
    monkeypatch.undo()
    stopped = _tree(dst, control=True).keys()
    _rechunk(cube0, dst, f"{CRASH} {change}", code=1)
    assert _tree(dst, control=True).keys() == stopped
    _rechunk(cube0, dst, CRASH)
    assert _tree(dst) == clean(cube0)


def test_resume_refuses_a_journal_scratch_edited_into_another_product(cube0, tmp_path, monkeypatch):
    dst = tmp_path / "t.zarr"
    outer = _build(tmp_path / "outer", "fsspec", False, pin=False)
    _hook(monkeypatch, rk_copy._Writer, "write", _boom, lambda args, n: n == 3)
    _rechunk(cube0, dst, CRASH, code=70)
    monkeypatch.undo()
    (journal,) = (dst / ".firecube" / "runs").glob("rechunk-*/plan.json")
    journal.write_text(json.dumps({**json.loads(journal.read_text()), "scratch": (outer / "stash").as_uri()}))  # fmt: skip
    stopped, outer_before = _tree(dst, control=True), _tree(outer, control=True)
    out = _rechunk(cube0, dst, CRASH, code=2)
    assert "scratch" in out.output and "stash" in out.output
    assert _tree(dst, control=True) == stopped and _tree(outer, control=True) == outer_before
    assert not (outer / "stash").exists()


def _annotate(doc: dict) -> None:
    doc.setdefault("attributes", {})["tamper"] = 1


CORRUPTIONS = {
    "array": ("temp/zarr.json", _annotate),
    "group": ("sub/zarr.json", _annotate),
    "root": ("zarr.json", _annotate),
    "consolidated-image": (
        "zarr.json", lambda d: d["consolidated_metadata"]["metadata"]["temp"]["attributes"].update(units="C")
    ),
}  # fmt: skip


@pytest.mark.parametrize("document", CORRUPTIONS)
def test_corrupted_document_leaves_no_completeness_record(cube0, tmp_path, monkeypatch, document):
    dst, (relative, edit) = tmp_path / "t.zarr", CORRUPTIONS[document]

    def corrupt() -> None:
        doc = json.loads((dst / relative).read_text())
        edit(doc)
        (dst / relative).write_text(json.dumps(doc))

    _hook(monkeypatch, rk_publish, "_verify", corrupt)
    _rechunk(cube0, dst, CRASH, code=1)
    assert not _records(dst)


def test_off_plan_target_document_is_refused_without_a_completeness_record(
    cube0, tmp_path, monkeypatch
):
    real = rk_plan._target_array_document

    def level_nine(*args: Any) -> dict[str, Any]:
        document = real(*args)
        for codec in document["codecs"]:
            if codec["name"] == "zstd":
                codec["configuration"]["level"] = 9
        return document

    monkeypatch.setattr(rk_plan, "_target_array_document", level_nine)
    dst = tmp_path / "t.zarr"
    _rechunk(cube0, dst, "--shards none --codec zstd:level=3 --workers 1", code=1)
    assert not _records(dst)


TAMPERS = {  # each completeness field, replaced by a value the run never wrote
    "schema_version": 0, "kind": "other", "record_id": "rechunked-x", "run_id": "rechunk-x",
    "layout_digest": "sha256:0", "source": {}, "after_snapshot": "invalid", "documents": {},
}  # fmt: skip


def test_target_without_a_matching_completeness_record_is_refused_as_a_source(
    cube0, tmp_path, monkeypatch, subtests
):
    unfinished, done = tmp_path / "unfinished.zarr", tmp_path / "done.zarr"
    flags = "--chunks time=2,lat=13,lon=11 --shards none"
    with monkeypatch.context() as hurt:
        _hook(hurt, rk_publish, "_verify", _boom)
        _rechunk(cube0, unfinished, CRASH, code=70)
    _rechunk(cube0, done, CRASH)
    _pin(done)
    _rechunk(done, tmp_path / "ok.zarr", flags)  # admitted before any damage
    (record,) = (done / ".firecube" / "runs").glob("rechunked-*/plan.json")
    document = done / "temp" / "zarr.json"
    saved = {path: path.read_bytes() for path in (record, document)}
    edited = json.dumps({**json.loads(saved[document]), "attributes": {"edited": True}})
    damage = {"unfinished target": (unfinished, lambda: None)}
    damage["edited document"] = (done, lambda: document.write_text(edited))
    for field, value in TAMPERS.items():
        tampered = json.dumps({**json.loads(saved[record]), field: value})
        damage[f"tampered {field}"] = (done, lambda tampered=tampered: record.write_text(tampered))
    for name, (source, harm) in damage.items():
        with subtests.test(name):
            harm()
            try:
                assert "completeness" in _rechunk(source, tmp_path / "x.zarr", flags, code=1).output
            finally:
                for path, data in saved.items():
                    path.write_bytes(data)


REFUSED = ["-t {src} -i {src} --output {dst}", "-t stac://h/api/collections/c --output {dst}", "-t {src} --output {src}/inner.zarr"]  # fmt: skip


@pytest.mark.parametrize("line", REFUSED)
def test_unsupported_invocation_exits_2_and_writes_nothing(cube0, tmp_path, line):
    dst, before = tmp_path / "t.zarr", _tree(cube0, control=True).keys()
    _cli("zarr rechunk " + line.format(src=cube0.as_uri(), dst=dst.as_uri()), code=2)
    assert not dst.exists() and _tree(cube0, control=True).keys() == before


def test_rechunk_refuses_a_target_inside_another_product(cube0: Path, tmp_path: Path) -> None:
    outer = _build(tmp_path / "outer", "fsspec", False, pin=False)
    nested, before = outer / "nested.zarr", _tree(outer, control=True)
    refusal = " ".join(_rechunk(cube0, nested, code=2).output.split())
    assert f"The output {nested.as_uri()} lies inside the product" in refusal
    assert not nested.exists() and _tree(outer, control=True) == before


def test_rechunk_refuses_a_target_reached_through_a_symlink_alias(tmp_path: Path) -> None:
    src = _build(tmp_path / "s", "fsspec", False)
    alias, before = tmp_path / "alias", _tree(src, control=True)
    alias.symlink_to(src, target_is_directory=True)
    refusal = " ".join(_rechunk(src, alias / "inner.zarr", code=2).output.split())
    assert "lies inside the source" in refusal and "The output" in refusal
    assert _tree(src, control=True) == before


def _rechunk_with_scratch(src: Path, dst: Path, scratch: Path) -> None:
    """The library call, which alone takes a scratch location: keep every array's layout."""
    profile = LayoutProfile("p", (LayoutRule(ArrayLayout(STORED), array="*"),))
    with (
        open_product(src.as_uri(), format="zarr") as product,
        pytest.raises(ConfigurationError) as raised,
    ):
        product.zarr.rechunk(
            target=dst.as_uri(),
            profile=profile,
            memory_budget=1 << 20,
            scratch=scratch.as_uri(),
        )
    # The refusal names the scratch location, not another part of the plan.
    assert "scratch" in str(raised.value) and scratch.name in str(raised.value)


def test_rechunk_refuses_a_scratch_inside_another_product(cube0: Path, tmp_path: Path) -> None:
    outer = _build(tmp_path / "outer", "fsspec", False, pin=False)
    before, source_before = _tree(outer, control=True), _tree(cube0, control=True)
    _rechunk_with_scratch(cube0, tmp_path / "t.zarr", outer / "stash")
    assert not (outer / "stash").exists() and _tree(outer, control=True) == before
    assert not (tmp_path / "t.zarr").exists() and _tree(cube0, control=True) == source_before


def test_rechunk_refuses_a_scratch_reached_through_a_symlink_alias(tmp_path: Path) -> None:
    src = _build(tmp_path / "s", "fsspec", False)
    alias, before = tmp_path / "alias", _tree(src, control=True)
    alias.symlink_to(src, target_is_directory=True)
    _rechunk_with_scratch(src, tmp_path / "t.zarr", alias / "stash")
    assert not (tmp_path / "t.zarr").exists() and _tree(src, control=True) == before


@pytest.mark.parametrize("name", ["write_mode", "execution", "scratch"])
def test_library_call_refuses_write_mode_execution_and_scratch_in_target(cube0, tmp_path, name):
    # The product's `zarr.rechunk` has no write_mode or execution parameter; the maintenance
    # function still refuses them.
    from firecube.maintenance.zarr.rechunk import rechunk_product

    dst = tmp_path / "t.zarr"
    refused = {
        name: {"write_mode": "direct", "execution": object(), "scratch": f"{dst.as_uri()}/s"}[name]
    }
    profile = LayoutProfile("p", (LayoutRule(ArrayLayout(STORED), array="*"),))
    with open_core(cube0.as_uri(), format="zarr") as product, pytest.raises(ConfigurationError):
        rechunk_product(
            product, target=dst.as_uri(), profile=profile, memory_budget=1 << 20, **refused
        )
    assert not dst.exists()


def test_memory_budget_help_and_dry_run_state_a_plan_figure_not_a_ceiling(cube0, tmp_path):
    text = " ".join(CliRunner().invoke(cli, ["zarr", "rechunk", "--help"]).output.split())
    assert "A plan figure, not a memory ceiling" in text
    assert "plan figure" in _rechunk(cube0, tmp_path / "t.zarr", "--dry-run").output


def _trailing_codec_cube(base: Path, outer: tuple[Any, ...] = (Crc32cCodec(),)) -> Path:
    """A pinned cube whose array is sharded (shard 4x4, inner chunk 2x2) with `outer` after the shards."""
    src = base / "src.zarr"
    root = zarr.open_group(src, mode="w", zarr_format=3)
    root.create_array(
        "v", shape=(8, 8), dtype="f4", chunks=(4, 4), dimension_names=["y", "x"],
        serializer=ShardingCodec(chunk_shape=(2, 2)), compressors=list(outer),
    )[...] = np.arange(64, dtype="f4").reshape(8, 8)  # fmt: skip
    _cli(f"adopt -t {src.as_uri()} --product-name p --yes-i-really-mean-it")
    _pin(src)
    return src


def _v3_meta(store: Path) -> ArrayV3Metadata:
    meta = zarr.open_array(store / "v", mode="r").metadata
    assert isinstance(meta, ArrayV3Metadata)
    return meta


def _inner_and_shard(store: Path) -> tuple[tuple[int, ...], tuple[int, ...]]:
    """Inner chunk and shard shape of `v`; zarr reports `.shards` only for a chain without outer codecs."""
    meta = _v3_meta(store)
    sharding, grid = meta.codecs[0], meta.chunk_grid
    assert isinstance(sharding, ShardingCodec) and isinstance(grid, RegularChunkGridMetadata)
    return tuple(sharding.chunk_shape), tuple(grid.chunk_shape)


def test_rechunk_without_layout_flags_keeps_trailing_codec_source_sharded(tmp_path):
    src, dst = _trailing_codec_cube(tmp_path), tmp_path / "t.zarr"
    _rechunk(src, dst, "--workers 1")
    assert _inner_and_shard(dst) == ((2, 2), (4, 4))
    assert _v3_meta(src).codecs[-1] == Crc32cCodec()
    assert (
        _v3_meta(dst).codecs == _v3_meta(src).codecs
    )  # codec objects: names, configurations, order


def test_rechunk_changing_only_the_inner_chunk_keeps_the_trailing_codec(tmp_path):
    src, dst = _trailing_codec_cube(tmp_path), tmp_path / "t.zarr"
    _rechunk(src, dst, "--chunks y=2,x=4 --workers 1")
    assert _inner_and_shard(dst) == ((2, 4), (4, 4))
    chain, source_chain = _v3_meta(dst), _v3_meta(src)
    assert chain.codecs[1:] == source_chain.codecs[1:] == (Crc32cCodec(),)  # the trailing crc32c
    shards, source_shards = chain.codecs[0], source_chain.codecs[0]
    assert isinstance(shards, ShardingCodec) and isinstance(source_shards, ShardingCodec)
    assert shards.codecs == source_shards.codecs  # the inner chain is kept


def test_rechunk_recodec_reads_the_inner_chunk_of_a_source_with_a_trailing_codec(tmp_path):
    src, dst = _trailing_codec_cube(tmp_path), tmp_path / "t.zarr"
    _rechunk(src, dst, "--codec zstd:level=3 --workers 1")
    assert _inner_and_shard(dst) == ((2, 2), (4, 4))
    # Decision of the B1 repair, which the maintainer may reverse: --codec replaces the whole chain.
    chain = _v3_meta(dst).codecs
    assert len(chain) == 1 and isinstance(chain[0], ShardingCodec)
    assert chain[0].codecs == (BytesCodec(endian="little"), ZstdCodec(level=3))
    assert np.array_equal(zarr.open_array(dst / "v")[...], np.arange(64).reshape(8, 8))


@pytest.mark.parametrize("flags", ["--shards none", "--zarr-format 2 --shards none"])
def test_rechunk_refuses_unsharding_a_source_with_a_trailing_codec_and_writes_nothing(
    tmp_path, flags
):
    src, dst = _trailing_codec_cube(tmp_path), tmp_path / "t.zarr"
    before = _tree(src, control=True)
    text = " ".join(_rechunk(src, dst, f"{flags} --workers 1", code=2).output.split())
    assert not dst.exists() and _tree(src, control=True) == before
    assert "Array 'v'" in text and "crc32c" in text and "sharding_indexed" in text


def test_rechunk_unsharding_with_a_declared_crc32c_keeps_the_checksum_and_the_data(tmp_path):
    src, dst = _trailing_codec_cube(tmp_path), tmp_path / "t.zarr"
    _rechunk(src, dst, "--shards none --codec crc32c --workers 1")
    assert _v3_meta(dst).codecs == (BytesCodec(endian="little"), Crc32cCodec())
    assert np.array_equal(zarr.open_array(dst / "v")[...], zarr.open_array(src / "v")[...])


def test_rechunk_refuses_a_gzip_after_sharding_and_names_the_admitted_codecs(tmp_path):
    src, dst = _trailing_codec_cube(tmp_path, (GzipCodec(),)), tmp_path / "t.zarr"
    before = _tree(src, control=True)
    text = " ".join(_rechunk(src, dst, "--workers 1", code=2).output.split())
    assert not dst.exists() and _tree(src, control=True) == before
    assert "gzip" in text and "outside zstd, blosc and crc32c" in text


@pytest.mark.parametrize(
    "outer", [(ZstdCodec(level=3),), (Crc32cCodec(), Crc32cCodec())], ids=["zstd", "two-crc32c"]
)
def test_rechunk_keeps_an_outer_zstd_and_a_repeated_outer_crc32c(tmp_path, outer):
    src, dst = _trailing_codec_cube(tmp_path, outer), tmp_path / "t.zarr"
    _rechunk(src, dst, "--workers 1")
    assert _v3_meta(src).codecs[1:] == outer
    assert _v3_meta(dst).codecs == _v3_meta(src).codecs
    assert np.array_equal(zarr.open_array(dst / "v")[...], np.arange(64).reshape(8, 8))


V2 = "--zarr-format 2 --shards none"
NAT = int(np.iinfo("i8").min)
_COUNT = np.full((6, 8), 7, "i4")
_COUNT[:2, :4] = np.arange(8).reshape(2, 4)
_TIME = np.array([1, 2, NAT, NAT, 5, 6], "i8")
INTS = {  # array: values, dims, fill, chunks, attributes; chunks of the fill are not stored in the source
    "count": (_COUNT, ("y", "x"), 7, (2, 4), {}),
    "small": (np.array([1, 2, -1, -1, -1, -1], "i2"), ("y",), -1, (2,), {}),
    "flag": (np.array([3, 4, 0, 0, 0, 0], "u1"), ("y",), 0, (2,), {}),
    "tid": (_TIME, ("y",), NAT, (2,), {"units": "seconds since 2000-01-01"}),
    "raw64": (_TIME, ("y",), NAT, (2,), {"units": "seconds"}),
    "temp": (np.array([1, np.nan, np.nan, np.nan, 5, 6], "f4"), ("y",), np.nan, (2,), {}),
}  # fmt: skip
HEX = {name: spec[0].tobytes().hex() for name, spec in INTS.items()}
ELIDED = {"count": ("<i4", 7, ["0.1", "1.0", "1.1", "2.0", "2.1"]), "small": ("<i2", -1, ["1", "2"]), "raw64": ("<i8", NAT, ["1"]), "flag": ("|u1", 0, ["1", "2"])}  # fmt: skip
FILL_ROWS = {  # the fill row each array crosses by
    "count": "v3_to_v2.fill_value_integer_null", "small": "v3_to_v2.fill_value_integer_null",
    "raw64": "v3_to_v2.fill_value_integer_null", "flag": "v3_to_v2.fill_value_integer_null", "tid": "v3_to_v2.fill_value_time_nat",
    "temp": "v3_to_v2.fill_value",
}  # fmt: skip


@pytest.fixture(scope="module")
def v2cube(tmp_path_factory):
    """(pinned v3 source of INTS, its v2 export) per driver; all-fill chunks are not stored in the source."""
    made: dict[str, tuple[Path, Path]] = {}

    def get(driver: str = "fsspec") -> tuple[Path, Path]:
        if driver not in made:
            base = tmp_path_factory.mktemp(f"v2{driver}")
            src, dst = base / "src.zarr", base / "dst.zarr"
            root = zarr.open_group(src, mode="w", zarr_format=3)
            for name, (values, dims, fill, chunks, attrs) in INTS.items():
                root.create_array(
                    name, shape=values.shape, dtype=values.dtype, chunks=chunks, fill_value=fill,
                    dimension_names=dims, attributes=attrs, compressors=None,
                )[...] = values  # fmt: skip
            zarr.consolidate_metadata(root.store)
            _cli(f"adopt -t {src.as_uri()} --product-name p --yes-i-really-mean-it", driver=driver)  # fmt: skip
            _pin(src, driver)
            _rechunk(src, dst, V2, driver)
            made[driver] = (src, dst)
        return made[driver]

    return get


def _node(store: Path, path: str):
    """The parsed document of the array at `path` of a v3 or v2 store."""

    def read(name: str, kind: MetadataDocumentKind) -> MetadataDocument:
        raw = (store / path / name).read_bytes()
        if name == "zarr.json":  # a v3 source crosses with the v2 key encoding its export has
            keys = {"name": "v2", "configuration": {"separator": "."}}
            raw = json.dumps({**json.loads(raw), "chunk_key_encoding": keys}).encode()
        return MetadataDocument(f"{path}/{name}", kind, raw, metadata_document_digest(raw))

    if (store / path / "zarr.json").exists():
        return parse_node_document(read("zarr.json", MetadataDocumentKind.V3_ARRAY))
    attrs = read(".zattrs", MetadataDocumentKind.V2_ATTRS)
    return parse_node_document(read(".zarray", MetadataDocumentKind.V2_ARRAY), attrs=attrs)


def _compare(a: Path, b: Path, a_format: int, b_format: int, driver: str = "fsspec"):
    kinds: dict[str, Any] = {"storage_type": "local", "storage_driver": driver}
    return strict_compare_zarr_stores(
        a.as_uri(), b.as_uri(), **kinds, a_format=a_format, b_format=b_format
    )


def _hex(store: Path) -> dict[str, str]:
    arrays = {name: zarr.open_array(store, path=name, mode="r") for name in INTS}
    return {name: np.asarray(array[...]).tobytes().hex() for name, array in arrays.items()}


@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_v2_export_holds_v2_documents_only_and_the_r_b_fills_with_every_integer_chunk(
    v2cube, driver, subtests
):
    src, dst = v2cube(driver)
    tree = _tree(dst)
    with subtests.test("no zarr.json, v2 documents and v2 chunk keys"):
        assert not [p for p in tree if p.endswith("zarr.json")]
        assert {".zgroup", ".zattrs", ".zmetadata", "count/.zarray", "count/0.0", "small/0"} <= tree.keys()  # fmt: skip
        assert not [p for p in tree if "/c/" in p]
    with subtests.test("source-first compare is equal and the reverse is not"):
        assert _compare(src, dst, 3, 2, driver).equal
        assert not _compare(dst, src, 2, 3, driver).equal
    with subtests.test("each fill crosses by exactly its R-b row"):
        for name, row in FILL_ROWS.items():
            with subtests.test(msg=name):
                checks = check_rows(_node(src, name), _node(dst, name)).checks
                assert {(c.row, c.holds) for c in checks if c.field == ".zarray:fill_value"} == {(row, True)}  # fmt: skip
    with subtests.test("only time-valued int64 keeps its NaT fill"):
        fills = {n: json.loads((dst / n / ".zarray").read_text())["fill_value"] for n in INTS}
        assert fills == {
            "count": None,
            "small": None,
            "flag": None,
            "raw64": None,
            "tid": NAT,
            "temp": "NaN",
        }
    with subtests.test("source-elided integer chunks are stored as the source fill value"):
        for name, (dtype, fill, keys) in ELIDED.items():
            for key in keys:
                with subtests.test(msg=f"{name}/{key}"):
                    chunk = np.frombuffer((dst / name / key).read_bytes(), dtype)
                    assert chunk.size and (chunk == fill).all()
        assert "tid/1" not in tree  # a NaT fill is kept, so its all-fill chunk may stay absent
    with subtests.test("decoded values hold the source bits"):
        assert _hex(dst) == HEX
    with subtests.test("xarray decodes integer arrays as integers with equal values"):
        ds = xr.open_zarr(dst, zarr_format=2, consolidated=True, decode_times=False)
        for name in ("count", "small", "raw64"):
            with subtests.test(msg=name):
                assert ds[name].dtype == INTS[name][0].dtype and (ds[name].values == INTS[name][0]).all()  # fmt: skip
    with subtests.test("one completeness record marks the v2 export"):
        (record,) = (dst / ".firecube" / "runs").glob("rechunked-*/plan.json")
        assert json.loads(record.read_text())["zarr_format"] == 2


_ZARR2_READ = """
import json, sys, zarr
group = zarr.open_group(sys.argv[1], mode="r")
print(json.dumps({n: group[n][:].tobytes().hex() for n in sys.argv[2:]}))
"""


def test_v2_export_reads_in_zarr_python_2(v2cube):
    _, dst = v2cube()
    uv = ["uv", "run", "--no-project", "--with", "zarr<3", "--with", "numcodecs", "--with", "crc32c", "python"]  # fmt: skip
    done = subprocess.run([*uv, "-c", _ZARR2_READ, str(dst), *INTS], capture_output=True, text=True, timeout=300)  # fmt: skip
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout) == HEX


@pytest.mark.parametrize(
    ("driver", "sharded", "layout"),
    [("fsspec", 1, "rechunk"), ("fsspec", 0, "two-stage"), ("obstore", 1, "two-stage")],
)
def test_v2_export_of_a_cube_keeps_every_bit_by_each_copy_strategy(
    cubes, tmp_path, driver, sharded, layout, subtests
):
    src, dst = cubes(driver, bool(sharded)), tmp_path / "t.zarr"
    _rechunk(src, dst, f"{LAYOUTS[layout][0]} --zarr-format 2", driver)
    with subtests.test("no zarr.json and a strict compare from the source"):
        assert not [p for p in _tree(dst) if p.endswith("zarr.json")]
        assert _compare(src, dst, 3, 2, driver).equal
    with subtests.test("decoded values hold the generated bits"):
        assert _digests(dst) == EXPECTED
    with subtests.test("every chunk of the integer array is stored"):
        count = zarr.open_array(dst / "sub/deep/count", mode="r")
        assert count.nchunks_initialized == count.nchunks


V2_REFUSED = {  # source options, a JSON patch of its fill, rechunk flags, text of the refusal
    "sharded layout": ({}, None, "--chunks x=2 --shards x=4", "sharded"),
    "zstd without a level": ({}, None, "--shards none --codec zstd", "not a valid zstd"),
    "big-endian bytes": ({"serializer": BytesCodec(endian="big")}, None, "--shards none", "big-endian"),
    "gzip": ({"compressors": GzipCodec()}, None, "--shards none", "gzip"),
    "hex fill": ({}, "0x3f800000", "--shards none", "hex-encoded"),
    "NaN payload fill": ({}, "0x7fc00001", "--shards none", "hex NaN"),
}  # fmt: skip


@pytest.mark.parametrize("case", V2_REFUSED)
def test_v2_export_refuses_what_a_v2_reader_would_misread_before_creating_a_target(tmp_path, case):
    options, fill, flags, text = V2_REFUSED[case]
    src, dst = tmp_path / "src.zarr", tmp_path / "t.zarr"
    root = zarr.open_group(src, mode="w", zarr_format=3)
    root.create_array(
        "a", shape=(4,), chunks=(2,), dtype="f4", dimension_names=["x"], **options
    )[...] = np.arange(4, dtype="f4")  # fmt: skip
    if fill is not None:
        document = json.loads((src / "a/zarr.json").read_text())
        (src / "a/zarr.json").write_text(json.dumps({**document, "fill_value": fill}))
    _cli(f"adopt -t {src.as_uri()} --product-name p --yes-i-really-mean-it")
    _pin(src)
    before = _tree(src, control=True)
    out = _rechunk(src, dst, f"{flags} --zarr-format 2", code=2)
    assert text in " ".join(out.output.split()) and not dst.exists()
    assert _tree(src, control=True) == before


def _string_cube(tmp_path: Path, values: dict[str, np.ndarray]) -> Path:
    """An adopted, pinned cube at tmp_path/src.zarr holding one (row, col) array per entry."""
    src = tmp_path / "src.zarr"
    root = zarr.open_group(src, mode="w", zarr_format=3)
    for path, data in values.items():
        root.create_array(
            path, shape=data.shape, dtype=data.dtype, chunks=(2, 3), fill_value=data.dtype.type(),
            dimension_names=["row", "col"], config={"write_empty_chunks": False},
        )[...] = data  # fmt: skip
    zarr.consolidate_metadata(root.store)
    _cli(f"adopt -t {src.as_uri()} --product-name p --yes-i-really-mean-it")
    _pin(src)
    return src


def test_rechunk_keeps_fixed_width_strings_byte_for_byte(tmp_path, subtests):
    """Both fixed-width string types survive a rechunk, an all-fill chunk and an empty string included."""
    row = ["ab", "", "cdef", "x", "", "yz"]
    values = {
        "names": np.array([["", ""] * 3] * 4 + [row] * 2, dtype="<U6"),
        "blobs": np.array([[b"", b"q"] * 3] * 4 + [[s.encode() for s in row]] * 2, dtype="|S6"),
    }
    src = _string_cube(tmp_path, values)
    dst = tmp_path / "dst.zarr"
    _rechunk(src, dst, "--chunks row=3,col=2 --shards none --codec zstd:level=3")
    for path, data in values.items():
        with subtests.test(path):
            stored = zarr.open_array(dst / path, mode="r")
            assert stored.chunks == (3, 2)
            assert stored.dtype == data.dtype
            assert np.asarray(stored[...]).tobytes() == data.tobytes()


def test_rechunk_with_one_chunks_map_carries_a_scalar_grid_mapping(tmp_path):
    """A --chunks map and a --shards map leave a 0-d grid mapping unsized, with its value and attributes."""
    counts = np.arange(24, dtype="f4").reshape(4, 6)
    channel = np.arange(6, dtype="i4")
    attrs = {"grid_mapping_name": "geostationary", "semi_major_axis": 6378137.0}
    src = tmp_path / "src.zarr"
    root = zarr.open_group(src, mode="w", zarr_format=3)
    root.create_array(
        "counts", shape=(4, 6), dtype="f4", chunks=(1, 3), fill_value=0.0,
        dimension_names=["time", "channel"],
    )[...] = counts  # fmt: skip
    root.create_array(
        "channel", shape=(6,), dtype="i4", chunks=(6,), fill_value=0, dimension_names=["channel"]
    )[...] = channel  # fmt: skip
    root.create_array("spatial_ref", shape=(), dtype="i4", fill_value=0, attributes=attrs)[...] = 7
    zarr.consolidate_metadata(root.store)
    _cli(f"adopt -t {src.as_uri()} --product-name p --yes-i-really-mean-it")
    _pin(src)

    dst = tmp_path / "dst.zarr"
    _rechunk(src, dst, "--chunks time=2,channel=3 --shards time=4,channel=6")

    kinds = {"storage_type": "local", "storage_driver": "fsspec", "a_format": 3, "b_format": 3}
    assert strict_compare_zarr_stores(src.as_uri(), dst.as_uri(), **kinds).equal
    stored = zarr.open_array(dst / "counts", mode="r")
    assert (stored.chunks, stored.shards) == ((2, 3), (4, 6))
    scalar = zarr.open_array(dst / "spatial_ref", mode="r")
    assert (scalar.shape, scalar.shards, int(np.asarray(scalar[()]))) == ((), None, 7)
    assert dict(scalar.attrs) == attrs


def test_rechunk_of_a_cube_with_a_scalar_fixed_width_string_exits_0(tmp_path):
    """A 0-d |S6 array holding a value shorter than its width rechunks and verifies."""
    src = tmp_path / "src.zarr"
    root = zarr.open_group(src, mode="w", zarr_format=3)
    root.create_array("x", shape=(4,), dtype="f4", chunks=(2,), dimension_names=["x"])[...] = 1
    root.create_array("label", shape=(), dtype="|S6", fill_value=b"")[...] = np.array(b"ab")
    zarr.consolidate_metadata(root.store)
    _cli(f"adopt -t {src.as_uri()} --product-name p --yes-i-really-mean-it")
    _pin(src)

    dst = tmp_path / "dst.zarr"
    _rechunk(src, dst, "--chunks x=4")

    label = zarr.open_array(dst / "label", mode="r")
    assert (label.dtype.str, label[()]) == ("|S6", b"ab")
    assert len(list((dst / ".firecube" / "runs").glob("rechunked-*/plan.json"))) == 1


def test_v2_export_of_a_string_array_names_its_zarr_type(tmp_path):
    """A v2 export of a string array is refused with the zarr data type name, not a numpy width name."""
    src = _string_cube(tmp_path, {"names": np.full((6, 6), "ab", dtype="<U6")})
    out = _rechunk(src, tmp_path / "dst.zarr", "--shards none --zarr-format 2", code=2)
    text = " ".join(out.output.split())
    assert "fixed_length_utf32" in text
    assert not re.search(r"\bstr\d+", text)


def test_integer_chunk_the_writer_drops_fails_the_export_and_leaves_no_record(
    v2cube, tmp_path, monkeypatch
):
    src, _ = v2cube()
    real, seen = rk_copy._Writer.write, []

    def drop_the_second(self: Any, region: Any, data: Any) -> None:
        seen.append(region)
        if len(seen) != 2:
            real(self, region, data)

    monkeypatch.setattr(rk_copy._Writer, "write", drop_the_second)
    dst = tmp_path / "t.zarr"
    out = " ".join(_rechunk(src, dst, f"{V2} --workers 1", code=1).output.split())
    assert "absent under a null v2" in out and "count" in out and not _records(dst)


def test_v2_export_is_a_source_again_until_its_completeness_loses_the_v2_mark(
    v2cube, tmp_path, subtests
):
    src, _ = v2cube()
    export = tmp_path / "e.zarr"
    _rechunk(src, export, V2)
    _pin(export)
    with subtests.test("into v3, and into v2 again"):
        _rechunk(export, tmp_path / "v3.zarr", "--shards none")
        _rechunk(export, tmp_path / "v2.zarr", V2)
        assert _hex(tmp_path / "v3.zarr") == _hex(tmp_path / "v2.zarr") == HEX
        assert _compare(export, tmp_path / "v3.zarr", 2, 3).equal
        assert json.loads((tmp_path / "v2.zarr/count/.zarray").read_text())["fill_value"] is None
    (record,) = (export / ".firecube" / "runs").glob("rechunked-*/plan.json")
    saved = record.read_bytes()
    content = json.loads(saved)
    for name, edit in {"removed": None, "3": 3, "text 2": "2", "null": None, "false": False}.items():  # fmt: skip
        with subtests.test(f"zarr_format {name} is refused"):
            altered = {k: v for k, v in content.items() if k != "zarr_format"}
            record.write_text(json.dumps(altered if name == "removed" else {**altered, "zarr_format": edit}))  # fmt: skip
            try:
                assert "completeness" in _rechunk(export, tmp_path / f"{name}.zarr", V2, code=1).output  # fmt: skip
            finally:
                record.write_bytes(saved)


WRITERS = {  # the five data writers, ingest also as a dry run
    "ingest": "ingest cli_test_plugin --write-mode direct --product-name p --option allow_empty_source=true --input-data {data}",
    "ingest --dry-run": "ingest cli_test_plugin --write-mode direct --product-name p --option allow_empty_source=true --input-data {data} --dry-run",
    "zarr preallocate": "zarr preallocate direct_zarr_capable_test_plugin --write-mode direct --product-name p",
    "zarr slots": "zarr slots direct_zarr_capable_test_plugin --write-mode direct --product-name p",
    "zarr multires": "zarr multires --resolutions 2",
    "zarr consolidate-time-coord": "zarr consolidate-time-coord",
}  # fmt: skip


def _stores(src: Path, export: Path, kind: str, into: Path, release: Path | None = None) -> Path:
    """A copy of the v3 source or the v2 export at `into`, made dual or given a v2-only child group.

    With `release`, release 1.0 is created into that directory before the copy is made mixed.
    """
    shutil.copytree(export if kind == "export" else src, into)
    if release is not None:
        _cli(f"release create 1.0 -t {into.as_uri()} --output {release.as_uri()} --yes-i-really-mean-it", driver="")  # fmt: skip
    where = {"dual": into / ".zgroup", "nested v2 child": into / "legacy" / ".zgroup"}.get(kind)
    if where:
        where.parent.mkdir(exist_ok=True)
        where.write_text('{"zarr_format": 2}')
    return into


def _fingerprint(root: Path) -> dict[str, Any]:
    return {p.relative_to(root).as_posix(): p.is_file() and hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(root.rglob("*"))}  # fmt: skip


@pytest.mark.parametrize("kind", ["export", "dual", "nested v2 child"])
@pytest.mark.parametrize("writer", WRITERS)
def test_data_writer_refuses_a_v2_or_mixed_store_before_it_writes_anything(
    v2cube, tmp_path, writer, kind
):
    src, export = v2cube()
    store = _stores(src, export, kind, tmp_path / "s.zarr")
    before = _fingerprint(tmp_path)  # the store, and any claim, run or workspace beside it
    line = WRITERS[writer].format(data=tmp_path.as_uri()) + f" -t {store.as_uri()}"
    out = _cli(line, driver="", code=2)
    assert "firecube zarr upgrade" in " ".join(out.output.split())
    assert _fingerprint(tmp_path) == before


@pytest.mark.parametrize("state", ["fresh path", "empty directory"])
@pytest.mark.parametrize("writer", ["ingest --dry-run", "zarr preallocate"])
def test_data_writer_admits_a_fresh_path_and_an_empty_directory(tmp_path, writer, state):
    store = tmp_path / "s.zarr"
    if state == "empty directory":
        store.mkdir()
    _cli(WRITERS[writer].format(data=tmp_path.as_uri()) + f" -t {store.as_uri()}", driver="")
    if writer == "ingest --dry-run":  # the preview writes nothing: no store, or an empty directory
        assert not store.exists() or not any(store.iterdir())
        return
    shapes = {n: zarr.open_array(store, path=f"data/{n}", mode="r").shape for n in ("data", "lat")}
    assert shapes == {"data": (1000, 10), "lat": (10,)}
    (run,) = (store / ".firecube" / "runs").glob("preallocate:*")
    assert json.loads((run / "run.json").read_text())["status"] == "complete"


def test_adopt_release_and_snapshot_still_work_on_a_v2_export(v2cube, tmp_path):
    store = tmp_path / "s.zarr"
    shutil.copytree(v2cube()[1], store, ignore=shutil.ignore_patterns(".firecube"))
    uri = store.as_uri()
    _cli(f"adopt -t {uri} --product-name p --yes-i-really-mean-it", driver="")
    _cli(f"release create 1.0 -t {uri} --output {(tmp_path / 'r.zarr').as_uri()} --yes-i-really-mean-it", driver="")  # fmt: skip
    listed = lambda: {s["snapshot_id"] for s in json.loads(_cli(f"snapshot list -t {uri} -f json", driver="").stdout)}  # noqa: E731  # fmt: skip
    before = listed()
    _cli(f"snapshot take -t {uri}", driver="")
    (new,) = listed() - before
    shown = json.loads(_cli(f"snapshot show {new} -t {uri} -f json", driver="").stdout)
    digests = {d["path"]: d["digest"] for d in shown["documents"]}
    names = {".zarray", ".zgroup", ".zattrs", ".zmetadata"}
    files = [p for p in store.rglob("*") if p.name in names]  # the snapshot skips schema.json
    expected = {
        p.relative_to(store).as_posix(): "sha256:" + hashlib.sha256(p.read_bytes()).hexdigest()
        for p in files
    }
    assert shown["consistency"] == "observation" and "count/.zarray" in digests
    assert digests == expected
    assert json.loads(_cli(f"release show -t {uri} -f json", driver="").stdout)["version"] == "1.0"
    assert not [p for p in _tree(store) if p.endswith("zarr.json")] and (store / ".zgroup").exists()


@pytest.mark.parametrize("record", ["new version", "existing release", "current ref removed"])
@pytest.mark.parametrize("kind", ["dual", "nested v2 child"])
def test_release_create_refuses_a_mixed_store_new_or_recorded_and_leaves_it_unchanged(
    v2cube, tmp_path, kind, record
):
    src, export = v2cube()
    store = _stores(src, export, kind, tmp_path / "s.zarr", release=tmp_path / "first.zarr")
    if record == "current ref removed":
        (store / ".firecube/releases/refs/current.json").unlink()
    before = _fingerprint(tmp_path)
    version = "2.0" if record == "new version" else "1.0"
    # A rerun of the recorded release names its recorded artifact; only a new version names a new one.
    artifact = (tmp_path / ("again.zarr" if record == "new version" else "first.zarr")).as_uri()
    line = (
        f"release create {version} -t {store.as_uri()} --output {artifact} --yes-i-really-mean-it"
    )
    out = _cli(line, driver="", code=1)
    # A new version is refused by the format check; a recorded one, whose snapshot the mixed store no longer matches, by the match check.
    refusal = "zarr upgrade" if record == "new version" else "metadata no longer matches it at"
    assert refusal in " ".join(out.output.split()) and _fingerprint(tmp_path) == before


def _hours_cube(base: Path, cadences: dict[str, int]) -> Path:
    src = base / "src.zarr"
    root = zarr.open_group(src, mode="w", zarr_format=3)
    for name, cadence in cadences.items():
        group = root.require_group(name) if name else root
        times = np.datetime64("2024-01-01T00:00:00") + np.arange(8) * np.timedelta64(cadence, "s")
        group.create_array(
            "time", shape=(8,), chunks=(1,), dtype="M8[s]", dimension_names=["time"]
        )[...] = times
        group.create_array(
            "v", shape=(8, 3), chunks=(1, 3), dtype="f4", dimension_names=["time", "x"]
        )
    _cli(f"adopt -t {src.as_uri()} --product-name p --yes-i-really-mean-it")
    params = {"epoch": "2024-01-01T00:00:00Z", "mode": "exact"}
    groups = {
        n: {"kind": "regular_time", "size": 8, "params": {**params, "cadence_s": c}}
        for n, c in cadences.items()
    }
    index = {"schema_version": "v1", "name": "n", "groups": groups}
    record = ResolvedIndexRecord(
        schema_version="v1", recorded_at="2024-01-01T00:00:00Z", recorded_by_run_id="probe",
        identity_hash=compute_resolved_index_identity_hash(index, None), index=index,
    )  # fmt: skip
    with open_core(src.as_uri(), format="zarr") as product:
        product.manager.ensure_resolved_index(product=product.label, record=record)
    _pin(src)
    return src


def test_hours_chunks_resolve_on_a_described_time_axis_and_conflicting_cadences_refuse(tmp_path):
    flags = "--chunks time=2h,x=3 --shards none"
    _rechunk(_hours_cube(tmp_path / "one", {"": 3600}), tmp_path / "o.zarr", flags)
    assert zarr.open_array(tmp_path / "o.zarr" / "v", mode="r").chunks == (2, 3)
    two = _hours_cube(tmp_path / "two", {"a": 3600, "b": 1800})
    out = _rechunk(two, tmp_path / "t.zarr", f"{flags} --dry-run", code=2)
    assert "3600 s" in out.output and "1800 s" in out.output


def test_band_copy_holds_one_band_at_a_time():
    live, seen = [], []

    class Source:
        def __getitem__(self, selection: tuple[slice, ...]) -> np.ndarray:
            band = np.zeros([s.stop - s.start for s in selection], "u1")
            live.append((weakref.ref(band), band.nbytes))
            seen.append([size for ref, size in live if ref() is not None])
            return band

    guard: Any = SimpleNamespace(check=lambda: None, stop=threading.Event())
    sink: Any = SimpleNamespace(write=lambda region, data: None)
    rk_copy._copy_bands(guard, Source(), sink, (154, 154), (77, 77), (11, 11), 1)
    assert seen == [[5929]] * 4  # each band is read after the previous one is gone


def test_pinned_ranged_reads_fetch_only_the_requested_bytes():
    from zarr.abc.store import RangeByteRequest
    from zarr.core.buffer import default_buffer_prototype
    from zarr.storage import MemoryStore

    body, fetched = bytes(range(250)) + bytes(26), []

    def read_version(uri: Any, version: str, start: int = 0, end: int | None = None) -> bytes:
        fetched.append(body[start:end])
        return fetched[-1]

    fs: Any = SimpleNamespace(read_version=read_version)
    root = StorageUri.parse("file:///pinned")
    store = pinned_store(MemoryStore(), fs, root, {"k": ("v1", len(body))})
    ranges = [(0, 3), (3, 7), (7, 10)]
    got = [
        asyncio.run(store.get("k", default_buffer_prototype(), RangeByteRequest(a, b)))
        for a, b in ranges
    ]
    assert [g.to_bytes() for g in got] == [body[a:b] for a, b in ranges]
    assert sum(map(len, fetched)) == 10


@pytest.fixture(scope="module")
def bucket():
    """A versioned moto bucket: the boto client, the CLI environment, the fsspec options, the server."""
    import boto3
    from moto.server import ThreadedMotoServer  # S3 lane only: the default lane needs no moto

    server = ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    client = boto3.client(
        "s3", endpoint_url=endpoint, region_name="us-east-1",
        aws_access_key_id="testing", aws_secret_access_key="testing",
    )  # fmt: skip
    client.create_bucket(Bucket="rechunk")
    client.put_bucket_versioning(Bucket="rechunk", VersioningConfiguration={"Status": "Enabled"})
    env = s3_env(endpoint, access_key="testing", secret_key="testing", region="us-east-1")
    try:
        yield client, env, {"endpoint_url": endpoint, "key": "testing", "secret": "testing"}, server
    finally:
        server.stop()


def _s3_cube(bucket, name: str, *pins: str) -> str:
    """An uncompressed cube in the bucket, adopted, then pinned in order: `--inventory` is an
    inventoried snapshot, `--retain-versions` a pinned release (named 1.0, 2.0 by position)."""
    uri = f"s3://rechunk/{name}"
    _populate(uri, sharded=False, plain=True, **bucket[2])
    _cli(f"adopt -t {uri} --product-name p --yes-i-really-mean-it", env=bucket[1])
    for number, pin in enumerate(pins, 1):
        if pin == "--inventory":
            _pin(uri, env=bucket[1])
        else:
            _cli(f"release create {number}.0 -t {uri} {pin} --yes-i-really-mean-it", env=bucket[1])
    return uri


@pytest.mark.s3
@pytest.mark.parametrize(
    ("driver", "retention", "code"),
    [("fsspec", "--retain-versions", 0), ("fsspec", "--inventory", 0), ("obstore", "--inventory", 0), ("obstore", "--retain-versions", 1)],
)  # fmt: skip
def test_s3_rechunk_copies_bit_exact_or_refuses_versions_on_a_driver_that_cannot_read_them(
    bucket, driver, retention, code
):
    name = f"{driver}{retention}"
    source = _s3_cube(bucket, name, retention)
    line = f"zarr rechunk -t {source} --output s3://rechunk/{name}-out --shards none"
    out = _cli(line, driver=driver, env=bucket[1], code=code)
    assert (
        _digests(f"s3://rechunk/{name}-out", **bucket[2]) == EXPECTED
        if code == 0
        else "by version" in out.output
    )


@pytest.mark.s3
def test_s3_rechunk_refuses_a_target_prefix_inside_another_product(bucket) -> None:
    client, env, _, _ = bucket
    src, outer = (
        _s3_cube(bucket, "src-in", "--inventory"),
        _s3_cube(bucket, "outer-in", "--inventory"),
    )

    def etags() -> dict[str, str]:
        pages = client.get_paginator("list_objects_v2").paginate(
            Bucket="rechunk", Prefix="outer-in/"
        )
        return {o["Key"]: o["ETag"] for page in pages for o in page.get("Contents", [])}

    before = etags()
    _cli(f"zarr rechunk -t {src} --output {outer}/nested --shards none", env=env, code=2)
    assert etags() == before
    assert not [k for k in before if k.startswith("outer-in/nested/")]


@pytest.mark.s3
@pytest.mark.parametrize(
    ("driver", "code"), [("fsspec", 4), pytest.param("obstore", 4, id="obstore-4")]
)
def test_s3_rechunk_refuses_when_the_enclosing_product_label_read_is_denied(
    bucket, driver, code
) -> None:
    client, env, _, server = bucket
    src = _s3_cube(bucket, f"src-denied-{driver}", "--inventory")
    outer = _s3_cube(bucket, f"outer-denied-{driver}", "--inventory")
    label = f"/rechunk/outer-denied-{driver}/.firecube/product.json"
    requests: list[tuple[str, str]] = []
    wsgi = server._server.app  # a 403 for HEAD and GET of the outer label; every request is logged

    def denying(environ: Any, start_response: Any) -> Any:
        method, path = environ["REQUEST_METHOD"], environ["PATH_INFO"]
        requests.append((method, path))
        if path == label and method in {"HEAD", "GET"}:
            start_response("403 Forbidden", [("Content-Length", "0")])
            return [b""]
        return wsgi(environ, start_response)

    def etags() -> dict[str, str]:
        pages = client.get_paginator("list_objects_v2").paginate(
            Bucket="rechunk", Prefix=f"outer-denied-{driver}/"
        )
        return {o["Key"]: o["ETag"] for page in pages for o in page.get("Contents", [])}

    before = etags()
    server._server.app = denying
    try:
        _cli(
            f"zarr rechunk -t {src} --output {outer}/nested --shards none",
            driver=driver,
            env=env,
            code=code,
        )
    finally:
        server._server.app = wsgi
    assert [r for r in requests if r[1] == label and r[0] in {"HEAD", "GET"}]
    assert [r for r in requests if r[0] in {"PUT", "POST", "PATCH", "DELETE"}] == []
    assert etags() == before


@pytest.mark.s3
def test_version_guarantee_keeps_a_same_size_overwrite_out_of_the_copy(bucket, monkeypatch):
    client, env, options, _ = bucket
    uri, key = _s3_cube(bucket, "ow", "--retain-versions"), "ow/temp/c/0/0/0"
    body = client.get_object(Bucket="rechunk", Key=key)["Body"].read()

    def overwrite() -> None:
        client.put_object(Bucket="rechunk", Key=key, Body=bytes([body[0] ^ 0xFF]) + body[1:])

    _hook(monkeypatch, rk_copy._Writer, "write", overwrite, lambda args, n: n == 1)
    flags = "--chunks time=2,lat=3,lon=11 --shards none --workers 1"
    _cli(f"zarr rechunk -t {uri} --output s3://rechunk/ow-out {flags}", env=env, code=1)
    runs = client.list_objects_v2(Bucket="rechunk", Prefix="ow-out/.firecube/runs/rechunked-")
    assert runs["KeyCount"] == 0
    assert _digests("s3://rechunk/ow-out", **options) == EXPECTED


@pytest.mark.s3
@pytest.mark.parametrize("newer", ["snapshot", "release"])
def test_s3_rechunk_is_pinned_by_the_newer_of_an_inventoried_snapshot_and_a_pinned_release(
    bucket, newer
):
    _, env, options, _ = bucket
    uri = _s3_cube(bucket, f"newest-{newer}")
    release = f"release create 1.0 -t {uri} --retain-versions --yes-i-really-mean-it"
    if newer == "snapshot":
        _cli(release, env=env)
        snapshot = _pin(uri, env=env)
    else:
        _pin(uri, env=env)
        _cli(release, env=env)
        snapshot = json.loads(_cli(f"release show -t {uri} -f json", env=env).stdout)["snapshot"]
    out = f"s3://rechunk/newest-{newer}-out"
    got = json.loads(_cli(f"zarr rechunk -t {uri} --output {out} --shards none -f json", env=env).stdout)  # fmt: skip
    expected = ("inventory", "") if newer == "snapshot" else ("versions", "1.0")
    assert (got["guarantee"], got["source_release"], got["source_snapshot"]) == (
        *expected,
        snapshot,
    )
    assert _digests(out, **options) == EXPECTED


@pytest.mark.s3
def test_s3_rechunk_refuses_a_pinned_release_whose_snapshot_record_is_missing(bucket):
    client, env, _, _ = bucket
    # A newer inventoried snapshot is at hand: the refusal must not fall back to it.
    uri = _s3_cube(bucket, "no-record", "--retain-versions", "--inventory")
    snapshot = json.loads(_cli(f"release show 1.0 -t {uri} -f json", env=env).stdout)["snapshot"]
    client.delete_object(Bucket="rechunk", Key=f"no-record/.firecube/metadata/records/{snapshot}.json")  # fmt: skip
    out = _cli(f"zarr rechunk -t {uri} --output s3://rechunk/no-record-out --shards none", env=env, code=1)  # fmt: skip
    assert snapshot in out.output
    assert client.list_objects_v2(Bucket="rechunk", Prefix="no-record-out/")["KeyCount"] == 0


def _python_rechunk(src: Path, dst: Path, layout: ArrayLayout) -> None:
    """The library call with one layout for every array."""
    profile = LayoutProfile("p", (LayoutRule(layout, array="*"),))
    with open_product(src.as_uri(), format="zarr") as product:
        product.zarr.rechunk(target=dst.as_uri(), profile=profile, memory_budget=1 << 20)


def test_python_rechunk_with_chunks_only_keeps_the_stored_shards(cubes, tmp_path):
    out = tmp_path / "t.zarr"
    _python_rechunk(cubes("fsspec", True), out, ArrayLayout(chunks={"time": 1, "lat": 3, "lon": 3}))
    temp = zarr.open_array(out / "temp", mode="r")
    assert (temp.chunks, temp.shards) == ((1, 3, 3), (4, 6, 6))


def test_python_rechunk_with_shards_none_unshards(cubes, tmp_path):
    out = tmp_path / "t.zarr"
    layout = ArrayLayout(chunks={"time": 1, "lat": 3, "lon": 3}, shards=None)
    _python_rechunk(cubes("fsspec", True), out, layout)
    temp = zarr.open_array(out / "temp", mode="r")
    assert (temp.chunks, temp.shards) == ((1, 3, 3), None)

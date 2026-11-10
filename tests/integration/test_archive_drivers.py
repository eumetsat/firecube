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

import hashlib
import re
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import boto3
import numpy as np
import pytest
import xarray as xr

from firecube.core.archive.store import copy_store
from firecube.core.archive.store import write as store_write
from firecube.core.archive.tensogram.converter import zarr_to_tgm
from firecube.core.archive.tensogram.restore import tgm_to_zarr
from firecube.core.config import StorageConfig
from firecube.core.controlplane.types import Inventory, InventoryObject
from firecube.core.errors import ManifestError
from firecube.core.filesystem.fsspec_backend import FsspecFilesystem
from firecube.core.filesystem.obstore_backend import ObstoreFilesystem
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.session import StorageSession
from firecube.core.storage.uri import StorageUri
from firecube.core.uris import local_path_from_target
from tests.helpers.storage import make_test_session


def _make_session(target: str, storage_driver: Literal["fsspec", "obstore"]) -> StorageSession:
    uri = StorageUri.parse(target) if "://" in target else StorageUri.from_local_path(target)
    parent_path = local_path_from_target(uri.parent().to_str())
    return make_test_session(
        parent_path, product=uri.path.rsplit("/", 1)[-1], driver=storage_driver
    )


@pytest.mark.integration
@pytest.mark.parametrize("storage_driver", ["fsspec", "obstore"])
def test_archive_create_restore_round_trip_uses_storage_session(
    tmp_path,
    storage_driver: Literal["fsspec", "obstore"],
) -> None:
    source = tmp_path / f"source-{storage_driver}.zarr"
    archive = tmp_path / f"archive-{storage_driver}.tgm"
    restored = tmp_path / f"restored-{storage_driver}.zarr"

    original = xr.Dataset(
        {
            "FWI": (
                ("timestamp", "lat", "lon"),
                np.arange(24, dtype="float32").reshape(2, 3, 4),
            ),
            "DSR": (
                ("timestamp", "lat", "lon"),
                np.linspace(0.0, 1.0, 24, dtype="float32").reshape(2, 3, 4),
            ),
        },
        coords={
            "timestamp": np.array([0, 1], dtype="int64"),
            "lat": np.array([10.0, 20.0, 30.0], dtype="float32"),
            "lon": np.array([1.0, 2.0, 3.0, 4.0], dtype="float32"),
        },
        attrs={"title": "archive driver round-trip"},
    )
    original.to_zarr(source, group="F024")

    create_session = _make_session(str(source), storage_driver)
    restore_session = _make_session(str(restored), storage_driver)

    create_result = zarr_to_tgm(
        str(source),
        str(archive),
        group="F024",
        session=create_session,
    )
    assert create_result["groups"] == ["F024"]

    restore_result = tgm_to_zarr(
        str(archive),
        str(restored),
        session=restore_session,
    )
    assert restore_result["groups"] == ["F024"]

    restored_ds = restore_session.zarr.open_dataset(
        StorageUri.from_local_path(restored), group="F024"
    )
    try:
        assert set(restored_ds.data_vars) == {"FWI", "DSR"}
        np.testing.assert_array_equal(restored_ds["FWI"].values, original["FWI"].values)
        np.testing.assert_array_equal(restored_ds["DSR"].values, original["DSR"].values)
        np.testing.assert_array_equal(restored_ds["timestamp"].values, original["timestamp"].values)
        np.testing.assert_array_equal(restored_ds["latitude"].values, original["lat"].values)
        np.testing.assert_array_equal(restored_ds["longitude"].values, original["lon"].values)
    finally:
        restored_ds.close()


# The verbatim store container: copy_store over local and moto S3 stores, on both drivers.
# Inventories are built by hand from the bytes, so no expectation comes from the copy code.

_FILES = {
    "zarr.json": b'{"zarr_format":3,"node_type":"group"}',
    "a/c/0": bytes(range(256)) * 5,
    "g/zarr.json": b'{"zarr_format":3,"node_type":"group","attributes":{"k":1}}',
    "g/x/zarr.json": b'{"zarr_format":3,"node_type":"array"}',
    "g/x/c/0": b"\x01" * 700,
    "g/x/c/1": b"\x02" * 700,
    "zz/c/0": b"tail",
}
_FAIL = "zz/c/0"  # the last data key: every other data object is written before it
_HIDDEN = ["x/.firecube-publish-0123456789abcdef.tmp", ".firecube-claims.lock"]
_DRIVERS = pytest.mark.parametrize("driver", ["fsspec", "obstore"])
_S3 = pytest.mark.s3
_DESTINATION = pytest.mark.parametrize("dst_kind", ["local", pytest.param("s3", marks=_S3)])
_DIRECTIONS = pytest.mark.parametrize(
    ("src_kind", "dst_kind"),
    [
        ("local", "local"),
        pytest.param("local", "s3", marks=_S3),
        pytest.param("s3", "local", marks=_S3),
    ],
)
_DRIVER_CLASS = {"fsspec": FsspecFilesystem, "obstore": ObstoreFilesystem}


@dataclass
class _Store:
    """A product root on local disk or in a moto bucket, with its session."""

    session: StorageSession
    local: Path | None = None
    client: Any = None

    @property
    def uri(self) -> StorageUri:
        return self.session.product.product_uri

    def put(self, key: str, data: bytes) -> None:
        if self.local is not None:
            (self.local / key).parent.mkdir(parents=True, exist_ok=True)
            (self.local / key).write_bytes(data)
        else:
            self.client.put_object(
                Bucket=self.uri.authority, Key=self.uri.join(key).path[1:], Body=data
            )

    def tree(self) -> dict[str, bytes]:
        if self.local is not None:
            if not self.local.is_dir():
                return {}
            return {
                p.relative_to(self.local).as_posix(): p.read_bytes()
                for p in sorted(self.local.rglob("*"))
                if p.is_file()
            }
        prefix = self.uri.path[1:] + "/"
        pages = self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.uri.authority, Prefix=prefix
        )
        keys = [o["Key"] for page in pages for o in page.get("Contents", [])]
        return {
            k.removeprefix(prefix): self.client.get_object(Bucket=self.uri.authority, Key=k)[
                "Body"
            ].read()
            for k in keys
        }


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
def make_store(tmp_path: Path, request: pytest.FixtureRequest) -> Callable[..., _Store]:
    """Build a product store of `kind` ("local" or "s3"), seeded with `files`."""
    built = 0

    def make(kind: str, driver: str, files: dict[str, bytes] | None = None) -> _Store:
        nonlocal built
        built += 1
        name = f"p{built}.zarr"
        if kind == "local":
            store = _Store(make_test_session(tmp_path, product=name, driver=driver))  # type: ignore[arg-type]
            store.local = Path(store.uri.path)
        else:
            endpoint = request.getfixturevalue("moto_endpoint")
            client = boto3.client(
                "s3",
                endpoint_url=endpoint,
                region_name="us-east-1",
                aws_access_key_id="testing",
                aws_secret_access_key="testing",
            )
            bucket = f"b{uuid.uuid4().hex[:12]}"
            client.create_bucket(Bucket=bucket)
            config = StorageConfig(
                storage_type="s3",
                storage_driver=driver,  # type: ignore[arg-type]
                endpoint_url=endpoint,
                region="us-east-1",
                access_key="testing",
                secret_key="testing",
            )
            uri = StorageUri(protocol="s3", authority=bucket, path=f"/{name}")
            binding = StorageBinding(
                identity=ProductIdentity.from_uri(uri, "zarr", product_name=name),
                driver=StorageDriverConfig.from_storage_config(config),
            )
            store = _Store(StorageSession(binding), client=client)
        for key, data in (files or {}).items():
            store.put(key, data)
        return store

    return make


def _inventory(files: dict[str, bytes]) -> Inventory:
    return Inventory(
        kind="digest",
        objects=tuple(
            InventoryObject(
                key=key, size=len(data), digest="sha256:" + hashlib.sha256(data).hexdigest()
            )
            for key, data in sorted(files.items())
        ),
    )


def _patch_open(monkeypatch: pytest.MonkeyPatch, driver: str, wrapper: Callable[..., Any]) -> None:
    cls = _DRIVER_CLASS[driver]
    real = cls.open
    monkeypatch.setattr(cls, "open", lambda self, uri, mode="rb": wrapper(real, self, uri, mode))


def _source_fails(
    monkeypatch: pytest.MonkeyPatch, driver: str, src: _Store, error: BaseException, first=None
) -> None:
    """Opening `_FAIL` at `src` for reading runs `first`, then raises `error`."""

    def wrapper(real: Callable[..., Any], fs: Any, uri: StorageUri, mode: str) -> Any:
        if mode == "rb" and uri == src.uri.join(_FAIL):
            if first:
                first()
            raise error
        return real(fs, uri, mode)

    _patch_open(monkeypatch, driver, wrapper)


def _before_check(monkeypatch: pytest.MonkeyPatch, action: Callable[[], None]) -> None:
    """Run `action` after the copy wrote every object and before the container checks it."""
    real = store_write.check_store

    def check(session: StorageSession, inventory: Inventory) -> Any:
        action()
        return real(session, inventory)

    monkeypatch.setattr(store_write, "check_store", check)


def _delete_fails(monkeypatch: pytest.MonkeyPatch, dst: _Store, key: str) -> None:
    real = StorageSession.delete_literal

    def delete(self: StorageSession, uri: StorageUri) -> None:
        if uri == dst.uri.join(key):
            raise OSError("delete denied")
        real(self, uri)

    monkeypatch.setattr(StorageSession, "delete_literal", delete)


@pytest.mark.integration
@_DRIVERS
@_DIRECTIONS
def test_copy_store_writes_every_inventory_object_with_equal_bytes(
    make_store, src_kind, dst_kind, driver
):
    src = make_store(src_kind, driver, {**_FILES, **dict.fromkeys(_HIDDEN, b"x")})
    dst = make_store(dst_kind, driver)

    result = copy_store(src.session, dst.session, _inventory(_FILES))

    assert dst.tree() == _FILES  # the claim guard and the temporary in the source are not copied
    assert (result.objects_copied, result.bytes_copied) == (
        len(_FILES),
        sum(map(len, _FILES.values())),
    )


@pytest.mark.integration
@_DRIVERS
@_DIRECTIONS
def test_copy_store_keeps_hash_and_question_mark_key_names_byte_equal(
    make_store, src_kind, dst_kind, driver
):
    files = {"zarr.json": b"{}", "d/a#tag": b"hash", "d/b?tag": b"question", "d/c%20d": b"pct"}
    src = make_store(src_kind, driver, files)
    dst = make_store(dst_kind, driver)

    copy_store(src.session, dst.session, _inventory(files))

    assert dst.tree() == files


@pytest.mark.integration
@_DRIVERS
@_DESTINATION
def test_copy_store_refuses_a_destination_object_changed_after_the_copy_and_removes_the_copy(
    make_store, monkeypatch, driver, dst_kind
):
    src = make_store("local", driver, _FILES)
    dst = make_store(dst_kind, driver)
    changed = b"\x09" * len(_FILES["g/x/c/0"])
    _before_check(monkeypatch, lambda: dst.put("g/x/c/0", changed))

    with pytest.raises(ManifestError, match="g/x/c/0"):
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert dst.tree() == {}
    assert src.tree() == _FILES


@pytest.mark.integration
@_DRIVERS
@pytest.mark.parametrize(
    ("dst_kind", "seed"),
    [("local", "file"), ("local", "object"), pytest.param("s3", "object", marks=_S3)],
)
def test_copy_store_refuses_a_non_empty_destination_and_writes_nothing(
    make_store, driver, dst_kind, seed
):
    src = make_store("local", driver, _FILES)
    dst = make_store(dst_kind, driver)
    if seed == "file":
        dst.local.parent.mkdir(exist_ok=True)
        dst.local.write_bytes(b"not a directory")
    else:
        dst.put("other/object", b"foreign")
    before = dst.tree()

    with pytest.raises(FileExistsError):
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert dst.tree() == before
    assert seed != "file" or dst.local.read_bytes() == b"not a directory"


@pytest.mark.integration
@_DRIVERS
@pytest.mark.parametrize("state", ["missing", "empty", "empty-subdirectories"])
def test_copy_store_accepts_a_missing_or_empty_local_destination(make_store, driver, state):
    src = make_store("local", driver, _FILES)
    dst = make_store("local", driver)
    if state != "missing":
        (dst.local / ("sub/dir" if state == "empty-subdirectories" else "")).mkdir(parents=True)

    copy_store(src.session, dst.session, _inventory(_FILES))

    assert dst.tree() == _FILES


@pytest.mark.integration
@_DRIVERS
@pytest.mark.parametrize("key", [_HIDDEN[0], ".firecube/claims/c.json"])
def test_copy_store_refuses_an_inventory_that_lists_a_claim_or_temporary_before_any_write(
    make_store, driver, key
):
    files = {**_FILES, key: b"claim"}
    src = make_store("local", driver, files)
    dst = make_store("local", driver)

    with pytest.raises(ManifestError, match=re.escape(key)):
        copy_store(src.session, dst.session, _inventory(files))

    assert not dst.local.exists()


@pytest.mark.integration
@_DRIVERS
@_DESTINATION
def test_copy_store_mid_copy_oserror_leaves_nothing_at_the_destination(
    make_store, monkeypatch, driver, dst_kind
):
    src = make_store("local", driver, _FILES)
    dst = make_store(dst_kind, driver)
    _source_fails(monkeypatch, driver, src, OSError("disk gone"))

    with pytest.raises(OSError, match="disk gone"):
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert dst.tree() == {}
    assert dst.local is None or not dst.local.exists()  # the root the copy created is removed


@pytest.mark.integration
@_DRIVERS
@_DESTINATION
def test_copy_store_writes_the_root_zarr_json_last(make_store, monkeypatch, driver, dst_kind):
    src = make_store("local", driver, _FILES)
    dst = make_store(dst_kind, driver)
    order: list[str] = []

    def wrapper(real: Callable[..., Any], fs: Any, uri: StorageUri, mode: str) -> Any:
        if mode == "wb" and uri.protocol == dst.uri.protocol and uri.authority == dst.uri.authority:
            order.append(uri.path.removeprefix(dst.uri.path + "/"))
        return real(fs, uri, mode)

    _patch_open(monkeypatch, driver, wrapper)

    copy_store(src.session, dst.session, _inventory(_FILES))

    documents = ["g/x/zarr.json", "g/zarr.json", "zarr.json"]
    assert sorted(order) == sorted(_FILES)
    assert [k for k in order if k in documents] == documents  # deepest first, root last
    assert order[-3:] == documents  # every data object, `zz/c/0` included, comes before them


@pytest.mark.integration
@_DRIVERS
@pytest.mark.parametrize("case", ["inside-the-source", "the-source-itself"])
def test_copy_store_refuses_a_destination_inside_the_source(make_store, driver, case):
    src = make_store("local", driver, _FILES)
    dst = (
        src.session
        if case == "the-source-itself"
        else make_test_session(
            src.local,
            product="sub",
            driver=driver,  # type: ignore[arg-type]
        )
    )

    with pytest.raises(ValueError, match="inside the other"):
        copy_store(src.session, dst, _inventory(_FILES))

    assert src.tree() == _FILES
    assert not (src.local / "sub").exists()


@pytest.mark.integration
@_DRIVERS
@_DESTINATION
def test_copy_store_keeps_a_foreign_object_when_the_source_cannot_be_opened(
    make_store, monkeypatch, driver, dst_kind
):
    src = make_store("local", driver, _FILES)
    dst = make_store(dst_kind, driver)
    _source_fails(
        monkeypatch, driver, src, OSError("cannot open"), first=lambda: dst.put(_FAIL, b"foreign")
    )

    with pytest.raises(OSError, match="cannot open"):
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert dst.tree() == {_FAIL: b"foreign"}


@pytest.mark.integration
@_DRIVERS
@_DESTINATION
@pytest.mark.parametrize("name", _HIDDEN)
def test_copy_store_refuses_a_destination_holding_a_hidden_temporary_or_claim_guard(
    make_store, driver, dst_kind, name
):
    src = make_store("local", driver, _FILES)
    dst = make_store(dst_kind, driver)
    dst.put(name, b"foreign")

    with pytest.raises(FileExistsError, match="not empty"):
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert dst.tree() == {name: b"foreign"}


@pytest.mark.integration
@_DRIVERS
@_DESTINATION
@pytest.mark.parametrize("name", _HIDDEN)
def test_copy_store_refuses_and_keeps_a_hidden_file_written_during_the_copy(
    make_store, monkeypatch, driver, dst_kind, name
):
    src = make_store("local", driver, _FILES)
    dst = make_store(dst_kind, driver)
    _before_check(monkeypatch, lambda: dst.put(name, b"foreign"))

    with pytest.raises(ManifestError, match=re.escape(name)):
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert dst.tree() == {name: b"foreign"}


@pytest.mark.integration
@_DRIVERS
def test_copy_store_failed_copy_keeps_pre_existing_empty_directories(
    make_store, monkeypatch, driver
):
    src = make_store("local", driver, _FILES)
    dst = make_store("local", driver)
    (dst.local / "g/x/c").mkdir(parents=True)
    _source_fails(monkeypatch, driver, src, OSError("disk gone"))

    with pytest.raises(OSError, match="disk gone"):
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert sorted(p.relative_to(dst.local).as_posix() for p in dst.local.rglob("*")) == [
        "g",
        "g/x",
        "g/x/c",
    ]


@pytest.mark.integration
@_DRIVERS
def test_copy_store_a_failed_delete_does_not_stop_the_removal_of_the_other_objects(
    make_store, monkeypatch, driver
):
    src = make_store("local", driver, _FILES)
    dst = make_store("local", driver)
    _source_fails(monkeypatch, driver, src, OSError("disk gone"))
    _delete_fails(monkeypatch, dst, "g/x/c/1")  # the first key the cleanup deletes

    with pytest.raises(ManifestError, match="g/x/c/1"):
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert set(dst.tree()) == {"g/x/c/1"}


@pytest.mark.integration
@_DRIVERS
def test_copy_store_keyboard_interrupt_keeps_its_identity_and_notes_a_cleanup_failure(
    make_store, monkeypatch, driver
):
    src = make_store("local", driver, _FILES)
    dst = make_store("local", driver)
    _source_fails(monkeypatch, driver, src, KeyboardInterrupt())
    _delete_fails(monkeypatch, dst, "a/c/0")

    with pytest.raises(KeyboardInterrupt) as raised:
        copy_store(src.session, dst.session, _inventory(_FILES))

    assert any("a/c/0" in note for note in raised.value.__notes__)
    assert set(dst.tree()) == {"a/c/0"}


@pytest.mark.integration
@_DRIVERS
@_DESTINATION
def test_find_lists_publication_temporaries_and_claim_guards_only_when_asked_for_hidden(
    make_store, driver, dst_kind
):
    store = make_store(dst_kind, driver, {"a/b": b"1", **dict.fromkeys(_HIDDEN, b"x")})
    fs = store.session.fs()

    def keys(uris: Any) -> set[str]:
        return {u.path.removeprefix(store.uri.path + "/") for u in uris}

    assert keys(fs.find(store.uri, hidden=True)) == {"a/b", *_HIDDEN}
    assert keys(fs.find(store.uri)) == {"a/b"}

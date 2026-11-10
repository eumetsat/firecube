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
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any, ClassVar, Literal

import boto3
import pytest
from fsspec.asyn import get_loop
from moto.server import ThreadedMotoServer

from firecube.core.credentials import Credentials
from firecube.core.filesystem import fsspec_backend, obstore_backend
from firecube.core.filesystem.fsspec_backend import FsspecFilesystem
from firecube.core.filesystem.instrumentation import collect_filesystem_metrics
from firecube.core.filesystem.obstore_backend import ObstoreFilesystem
from firecube.core.filesystem.ops import create_filesystem
from firecube.core.filesystem.protocol import StagedUpload, StorageFilesystem
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.uri import StorageUri
from tests.helpers.storage import make_test_binding


@pytest.fixture
def moto_s3(tmp_path: Path) -> Iterator[tuple[FsspecFilesystem, Any]]:
    """An fsspec filesystem bound to a moto bucket, and a separate boto3 client of the same bucket."""
    server = ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    try:
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
            region_name="us-east-1",
        )
        client.create_bucket(Bucket="bucket")
        identity = make_test_binding(tmp_path, protocol="s3", authority="bucket").identity
        binding = StorageBinding(
            identity=identity,
            driver=StorageDriverConfig(
                driver="fsspec",
                endpoint_url=endpoint,
                credentials=Credentials(access_key="testing", secret_key="testing"),
                region="us-east-1",
                path_style=True,
            ),
        )
        yield FsspecFilesystem.from_binding(binding), client
    finally:
        server.stop()


@pytest.mark.unit
class TestFsspecFilesystem:
    def test_isinstance_storage_filesystem(self, tmp_path: Path) -> None:
        fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))

        assert isinstance(fs, StorageFilesystem)

    def test_exists_and_open_use_storage_uri(self, tmp_path: Path) -> None:
        fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))
        uri = StorageUri.from_local_path(tmp_path / "test.txt")

        with fs.open(uri, "wb") as fh:
            fh.write(b"hello")

        assert fs.exists(uri)
        with fs.open(uri, "rb") as fh:
            assert fh.read() == b"hello"

    def test_find_returns_storage_uris(self, tmp_path: Path) -> None:
        fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))
        root = StorageUri.from_local_path(tmp_path)
        uri = root.join("nested", "test.txt")

        fs.makedirs(uri.parent(), exist_ok=True)
        with fs.open(uri, "wb") as fh:
            fh.write(b"hello")

        assert uri in fs.find(root)

    @pytest.mark.parametrize("name", ["a#b.bin", "a?b.bin"])
    def test_find_lists_local_name_with_fragment_or_query_character(
        self, tmp_path: Path, name: str
    ) -> None:
        (tmp_path / name).write_bytes(b"x")
        fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))

        found = fs.find(StorageUri.from_local_path(tmp_path))

        assert StorageUri.from_local_path(tmp_path / name) in found

    @pytest.mark.parametrize("name", ["a\tb.bin", "a\nb.bin"])
    def test_find_keeps_tab_or_newline_in_local_name_exact(self, tmp_path: Path, name: str) -> None:
        (tmp_path / name).write_bytes(b"x")
        fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))

        found = fs.find(StorageUri.from_local_path(tmp_path))

        assert [u.path for u in found] == [str(tmp_path / name)]

    def test_read_bytes_roundtrip(self, tmp_path: Path) -> None:
        fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))
        uri = StorageUri.from_local_path(tmp_path / "meta.json")
        with fs.open(uri, "wb") as fh:
            fh.write(b'{"k": 1}')

        assert fs.read_bytes(uri) == b'{"k": 1}'

    def test_read_bytes_uses_single_shot_cat_file_not_open(self, tmp_path: Path) -> None:
        """A local read_bytes must issue a plain read (cat_file), never open().read().

        Uses an isolated fake raw fs (NOT the shared LocalFileSystem singleton,
        which must never be mutated by a test).
        """
        calls: list[str] = []

        class _FakeRawFs:
            def cat_file(self, path: str) -> bytes:
                calls.append(path)
                return b"payload"

            def open(self, *_args: object, **_kwargs: object):
                raise AssertionError("read_bytes must not use open() (conditional fetch)")

        fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))
        fs._fs = _FakeRawFs()  # type: ignore[attr-defined]
        uri = StorageUri.from_local_path(tmp_path / "zarr.json")

        assert fs.read_bytes(uri) == b"payload"
        assert calls == [str(tmp_path / "zarr.json")]

    def test_read_bytes_on_s3_is_one_get_object_without_listing_or_size(
        self, tmp_path: Path
    ) -> None:
        """An s3 read_bytes is one GetObject; it never trusts a listing-derived size or existence."""
        calls: list[tuple[str, dict[str, object]]] = []

        class _Body:
            async def read(self) -> bytes:
                return b"payload"

            def close(self) -> None:
                pass

        class _FakeS3Fs:
            loop = get_loop()
            req_kw: ClassVar[dict[str, object]] = {}

            async def _call_s3(self, method: str, **params: object) -> dict[str, object]:
                calls.append((method, params))
                return {"Body": _Body(), "ETag": '"e"'}

            def __getattr__(self, name: str) -> object:
                raise AssertionError(f"s3 read_bytes must not use {name}()")

        fs = FsspecFilesystem.from_binding(
            make_test_binding(tmp_path, protocol="s3", authority="bucket")
        )
        fs._fs = _FakeS3Fs()  # type: ignore[attr-defined]

        data = fs.read_bytes(StorageUri.parse("s3://bucket/prefix/zarr.json"))

        assert data == b"payload"
        assert calls == [("get_object", {"Bucket": "bucket", "Key": "prefix/zarr.json"})]

    @pytest.mark.s3
    def test_read_bytes_on_s3_finds_object_written_after_parent_was_listed(
        self, moto_s3: tuple[FsspecFilesystem, Any]
    ) -> None:
        """A cached listing of the parent must not hide an object another client published."""
        fs, client = moto_s3
        client.put_object(Bucket="bucket", Key="product.zarr/old.json", Body=b"old")
        fs._fs.ls("bucket/product.zarr")  # fills the s3fs dircache
        client.put_object(Bucket="bucket", Key="product.zarr/zarr.json", Body=b"new")

        assert fs.read_bytes(StorageUri.parse("s3://bucket/product.zarr/zarr.json")) == b"new"

    @pytest.mark.s3
    def test_read_bytes_on_s3_raises_file_not_found_for_a_missing_key(
        self, moto_s3: tuple[FsspecFilesystem, Any]
    ) -> None:
        fs, _client = moto_s3

        with pytest.raises(FileNotFoundError):
            fs.read_bytes(StorageUri.parse("s3://bucket/product.zarr/absent.json"))

    def test_to_path_uses_bucket_key_for_remote(self) -> None:
        fs = object.__new__(FsspecFilesystem)

        assert (
            fs._to_path(StorageUri.parse("s3://bucket/prefix/file.bin")) == "bucket/prefix/file.bin"
        )


@pytest.mark.unit
class TestObstoreFilesystem:
    def test_isinstance_storage_filesystem(self, tmp_path: Path) -> None:
        fs = ObstoreFilesystem.from_local(str(tmp_path))

        assert isinstance(fs, StorageFilesystem)

    def test_write_and_read_use_storage_uri(self, tmp_path: Path) -> None:
        root = StorageUri.from_local_path(tmp_path)
        fs = ObstoreFilesystem.from_local(str(tmp_path))
        uri = root.join("hello.txt")

        with fs.open(uri, "wb") as fh:
            fh.write(b"obstore works")

        assert fs.exists(uri)
        with fs.open(uri, "rb") as fh:
            assert fh.read() == b"obstore works"

    def test_read_bytes_roundtrip(self, tmp_path: Path) -> None:
        root = StorageUri.from_local_path(tmp_path)
        fs = ObstoreFilesystem.from_local(str(tmp_path))
        uri = root.join("meta.json")
        with fs.open(uri, "wb") as fh:
            fh.write(b'{"k": 2}')

        assert fs.read_bytes(uri) == b'{"k": 2}'

    def test_put_uses_storage_uris(self, tmp_path: Path) -> None:
        root = StorageUri.from_local_path(tmp_path)
        fs = ObstoreFilesystem.from_local(str(tmp_path))
        local_file = tmp_path / "local.txt"
        local_file.write_bytes(b"put test")
        dst = root.join("remote.txt")

        fs.put(StorageUri.from_local_path(local_file), dst)

        assert fs.exists(dst)

    def test_resolve_path_strips_bucket_for_s3(self) -> None:
        key = ObstoreFilesystem._test_resolve_path(StorageUri.parse("s3://bucket/prefix/file.bin"))

        assert key == "prefix/file.bin"
        assert "bucket" not in key

    def test_resolve_path_strips_store_prefix_for_s3(self) -> None:
        key = ObstoreFilesystem._test_resolve_path(
            StorageUri.parse("s3://bucket/data/product.zarr/chunk.0"),
            store_prefix="data/product.zarr",
        )

        assert key == "chunk.0"

    def test_resolve_path_returns_empty_for_root_uri(self) -> None:
        key = ObstoreFilesystem._test_resolve_path(
            StorageUri.parse("s3://bucket/data/product.zarr"),
            store_prefix="data/product.zarr",
        )

        assert key == ""


@pytest.mark.unit
class TestCreateFilesystemDispatch:
    def test_fsspec_driver(self, tmp_path: Path) -> None:
        result = create_filesystem(make_test_binding(tmp_path, driver="fsspec"))

        assert isinstance(result, FsspecFilesystem)

    def test_obstore_driver(self, tmp_path: Path) -> None:
        result = create_filesystem(make_test_binding(tmp_path, driver="obstore"))

        assert isinstance(result, ObstoreFilesystem)


_BLOCK = 1024
_DRIVERS = pytest.mark.parametrize("driver", ["fsspec", "obstore"])


@pytest.fixture
def small_blocks(monkeypatch: pytest.MonkeyPatch) -> int:
    for module in (fsspec_backend, obstore_backend):
        monkeypatch.setattr(module, "HASH_BLOCK_BYTES", _BLOCK)
    return _BLOCK


@pytest.mark.unit
@_DRIVERS
@pytest.mark.parametrize("size", [0, 1, _BLOCK, _BLOCK + 1, 2 * _BLOCK + 7])
def test_hash_object_matches_sha256_at_every_block_boundary(
    tmp_path: Path, small_blocks: int, driver: Literal["fsspec", "obstore"], size: int
) -> None:
    data = (bytes(range(256)) * (size // 256 + 1))[:size]
    (tmp_path / "o.bin").write_bytes(data)
    fs = create_filesystem(make_test_binding(tmp_path, driver=driver))
    got = fs.hash_object(StorageUri.from_local_path(tmp_path / "o.bin"))
    assert got == (len(data), hashlib.sha256(data).hexdigest())


@pytest.mark.unit
def test_fsspec_hash_object_reports_bytes_read_not_the_size_info_lists(tmp_path: Path) -> None:
    data = b"unchanged-generation"
    (tmp_path / "o.bin").write_bytes(data)
    fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))
    real = fs._fs

    class StaleInfo:
        def __getattr__(self, name: str):
            return getattr(real, name)

        def info(self, *args, **kwargs):
            return {**real.info(*args, **kwargs), "size": 999}

    fs._fs = StaleInfo()  # type: ignore[assignment]
    got = fs.hash_object(StorageUri.from_local_path(tmp_path / "o.bin"))
    assert got == (len(data), hashlib.sha256(data).hexdigest())


@pytest.mark.unit
@_DRIVERS
def test_hash_object_of_a_missing_key_raises_file_not_found(
    tmp_path: Path, driver: Literal["fsspec", "obstore"]
) -> None:
    fs = create_filesystem(make_test_binding(tmp_path, driver=driver))
    with pytest.raises(FileNotFoundError):
        fs.hash_object(StorageUri.from_local_path(tmp_path / "nope.bin"))


@pytest.mark.unit
def test_obstore_hash_refuses_an_object_replaced_between_blocks(
    tmp_path: Path, small_blocks: int
) -> None:
    path = tmp_path / "o.bin"
    path.write_bytes(bytes(3 * small_blocks))
    fs = ObstoreFilesystem.from_local(str(tmp_path))
    real, gets = fs._store, []

    class ReplacedAfterFirstBlock:
        def __getattr__(self, name: str):
            return getattr(real, name)

        def get(self, *args, **kwargs):
            gets.append(1)
            if len(gets) == 2:
                path.write_bytes(b"\x01" * (3 * small_blocks))
            return real.get(*args, **kwargs)

    fs._store = ReplacedAfterFirstBlock()  # type: ignore[assignment]
    with pytest.raises(OSError, match="changed while it was read"):
        fs.hash_object(StorageUri.from_local_path(path))


@pytest.mark.unit
@_DRIVERS
def test_instrumented_hash_object_counts_one_call_with_the_bytes_it_read(
    tmp_path: Path, driver: Literal["fsspec", "obstore"]
) -> None:
    (tmp_path / "o.bin").write_bytes(b"x" * 5000)
    with collect_filesystem_metrics() as metrics:
        fs = create_filesystem(make_test_binding(tmp_path, driver=driver))
        got = fs.hash_object(StorageUri.from_local_path(tmp_path / "o.bin"))
    assert got == (5000, hashlib.sha256(b"x" * 5000).hexdigest())
    assert (metrics.request_count, metrics.bytes_read) == (1, 5000)


_HASH_CHILD = """
import resource, sys
from pathlib import Path
from firecube.core.filesystem.ops import create_filesystem
from firecube.core.storage.uri import StorageUri
from tests.helpers.storage import make_test_binding
root = Path(sys.argv[1])
fs = create_filesystem(make_test_binding(root, driver=sys.argv[2]))
fs.hash_object(StorageUri.from_local_path(root / "small"))  # primes threads and runtimes
vm = next(int(l.split()[1]) << 10 for l in open("/proc/self/status") if l.startswith("VmSize:"))
resource.setrlimit(resource.RLIMIT_AS, (vm + (256 << 20),) * 2)
print(*fs.hash_object(StorageUri.from_local_path(root / "big")))
"""


# Bounds address-space headroom (RLIMIT_AS over the primed VmSize), not resident memory.
@pytest.mark.unit
@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc/self/status and sets RLIMIT_AS")
@_DRIVERS
def test_hash_object_of_a_1_gib_object_stays_within_256_mib_of_address_space(
    tmp_path: Path, driver: Literal["fsspec", "obstore"]
) -> None:
    size = 1 << 30
    (tmp_path / "small").write_bytes(b"s")
    with (tmp_path / "big").open("wb") as fh:
        fh.truncate(size)
    zeros, expected = bytes(8 << 20), hashlib.sha256()
    for _ in range(size // len(zeros)):
        expected.update(zeros)

    run = subprocess.run(
        [sys.executable, "-c", _HASH_CHILD, str(tmp_path), driver],
        cwd=Path(__file__).parents[2],
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert (run.returncode, run.stdout.split()) == (0, [str(size), expected.hexdigest()]), (
        run.stderr
    )


@pytest.mark.unit
@_DRIVERS
def test_remove_staged_upload_removes_one_regular_staging_file_and_refuses_the_rest(
    tmp_path: Path, driver: Literal["fsspec", "obstore"], subtests: Any
) -> None:
    fs = create_filesystem(make_test_binding(tmp_path, driver=driver))
    (tmp_path / "keep").write_bytes(b"payload")
    (tmp_path / "a#1").write_bytes(b"half")
    (tmp_path / "b#2").symlink_to(tmp_path / "keep")
    (tmp_path / "d#3").mkdir()
    uri = StorageUri.from_local_path
    found = {upload.uri.path: upload.key.path for upload in fs.staged_uploads(uri(tmp_path))}  # type: ignore[attr-defined]
    with subtests.test("lists the regular staging file only"):
        assert found == {str(tmp_path / "a#1"): str(tmp_path / "a")}
    refused = {
        "symlink": (tmp_path / "b#2", tmp_path / "b"),
        "directory": (tmp_path / "d#3", tmp_path / "d"),
        "not a staging name": (tmp_path / "keep", tmp_path / "keep"),
        "key of another name": (tmp_path / "a#1", tmp_path / "other"),
    }
    for case, (staged, key) in refused.items():
        with subtests.test(case), pytest.raises(ValueError):
            fs.remove_staged_upload(StagedUpload(uri(staged), uri(key)))  # type: ignore[attr-defined]
    with subtests.test("removes the staging file and nothing else"):
        fs.remove_staged_upload(StagedUpload(uri(tmp_path / "a#1"), uri(tmp_path / "a")))  # type: ignore[attr-defined]
        assert sorted(p.name for p in tmp_path.iterdir()) == ["b#2", "d#3", "keep"]
        assert (tmp_path / "keep").read_bytes() == b"payload"

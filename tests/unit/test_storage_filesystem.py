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
import hashlib
import subprocess
import sys
import uuid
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
from tests.unit._helpers.counting_fs import CountingMotoServer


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


def _obstore_on_moto(server: CountingMotoServer, keys: list[str]) -> tuple[ObstoreFilesystem, str]:
    """An obstore driver on a fresh moto bucket holding empty objects at ``keys``; the log is cleared."""
    bucket = f"b{uuid.uuid4().hex[:12]}"
    client = boto3.client(
        "s3",
        endpoint_url=server.endpoint,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )
    client.create_bucket(Bucket=bucket)
    for key in keys:
        client.put_object(Bucket=bucket, Key=key, Body=b"")
    server.clear()
    return ObstoreFilesystem.from_binding(
        server.binding(bucket, "p.zarr", driver="obstore")
    ), bucket


@pytest.mark.unit
@pytest.mark.parametrize("records", [5, 50])
def test_staged_list_obstore_directory_probe_lists_one_level_only(
    records: int,
) -> None:
    """`exists` of `.firecube` sends delimiter-listings that name no claim record, at any count."""
    with CountingMotoServer() as server:
        keys = [f"p.zarr/.firecube/claims/{i:064x}.json" for i in range(records)]
        fs, bucket = _obstore_on_moto(server, keys)

        assert fs.exists(StorageUri.parse(f"s3://{bucket}/p.zarr/.firecube"))

        listings = list(server.listings)
    assert listings
    assert {delimiter for _prefix, delimiter, _named in listings} == {"/"}
    assert [k for _prefix, _delimiter, named in listings for k in named if "/claims/" in k] == []


@pytest.mark.unit
def test_staged_list_obstore_isdir_of_a_deep_prefix_names_no_key() -> None:
    """One `isdir` of a prefix with objects only far below it sends one listing and returns no key."""
    with CountingMotoServer() as server:
        fs, bucket = _obstore_on_moto(server, [f"p.zarr/deep/sub/{i}.bin" for i in range(30)])

        assert fs.isdir(StorageUri.parse(f"s3://{bucket}/p.zarr/deep"))

        listings = list(server.listings)
    assert [(len(named)) for _prefix, _delimiter, named in listings] == [0]


@pytest.mark.unit
def test_obstore_exists_and_isdir_answer_the_same_for_prefixes_markers_and_objects(
    subtests: Any,
) -> None:
    """The directory probe keeps the answers for a prefix, a file, a zero-byte marker and a near name."""
    keys = ["p.zarr/zarr.json", "p.zarr/a/b/c", "p.zarr/m/", "p.zarr/foo_bar/x"]
    cases = {
        "": (True, True),
        "zarr.json": (True, False),
        "a": (True, True),
        "a/": (True, True),
        "a/b/c/": (True, False),
        "a/x": (False, False),
        "m": (True, True),
        "foo": (False, False),
        "nope/": (False, False),
    }
    with CountingMotoServer() as server:
        fs, bucket = _obstore_on_moto(server, keys)
        for name, expected in cases.items():
            with subtests.test(name):
                uri = StorageUri.parse(f"s3://{bucket}/p.zarr/{name}")
                assert (fs.exists(uri), fs.isdir(uri)) == expected


@pytest.mark.unit
@pytest.mark.parametrize("entry", ["sub/", "x#1"])
def test_local_obstore_directory_without_a_file_is_neither_a_directory_nor_present(
    tmp_path: Path, entry: str
) -> None:
    """A directory holding only an empty subdirectory or a staging file does not exist."""
    directory = tmp_path / "d"
    (directory / entry).parent.mkdir(parents=True)
    if entry.endswith("/"):
        (directory / entry).mkdir()
    else:
        (directory / entry).write_bytes(b"half")
    fs = create_filesystem(make_test_binding(tmp_path, driver="obstore"))

    uri = StorageUri.from_local_path(directory)
    assert (fs.exists(uri), fs.isdir(uri)) == (False, False)


def _fsspec_on_moto(server: CountingMotoServer, keys: list[str]) -> tuple[FsspecFilesystem, str]:
    """An fsspec driver bound to s3 on a fresh moto bucket holding empty objects at ``keys``."""
    bucket = f"b{uuid.uuid4().hex[:12]}"
    client = boto3.client(
        "s3",
        endpoint_url=server.endpoint,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )
    client.create_bucket(Bucket=bucket)
    for key in keys:
        client.put_object(Bucket=bucket, Key=key, Body=b"")
    server.clear()
    return FsspecFilesystem.from_binding(server.binding(bucket, "p.zarr")), bucket


@pytest.mark.unit
def test_staged_list_s3_ls_of_an_absent_directory_costs_the_same_at_any_sibling_count() -> None:
    """`ls` of an absent directory sends as many requests beside 10 siblings as beside 1,010, and lists no parent."""
    keys = [
        f"p.zarr/{parent}/{i:04d}/r.json"
        for parent, n in (("few", 10), ("many", 1010))
        for i in range(n)
    ]
    sent: dict[str, int] = {}
    parent_listings: dict[str, list[str]] = {}
    with CountingMotoServer() as server:
        fs, bucket = _fsspec_on_moto(server, keys)
        for parent in ("few", "many"):
            fs._fs.invalidate_cache()
            server.clear()
            with pytest.raises(FileNotFoundError):
                fs.ls(StorageUri.parse(f"s3://{bucket}/p.zarr/{parent}/nope"))
            sent[parent] = len(server.requests)
            parent_listings[parent] = [
                p for p, _d, _n in server.listings if p == f"p.zarr/{parent}/"
            ]
    assert sent["few"] == sent["many"]
    assert parent_listings == {"few": [], "many": []}


_STAGED_LIST_KEYS = [
    *("p.zarr/zarr.json", "p.zarr/d/x", "p.zarr/d/y", "p.zarr/fp", "p.zarr/fp2", "p.zarr/fp.bak"),
    *("p.zarr/abc/x", "p.zarr/ab_d", "p.zarr/fd", "p.zarr/fd/x", "p.zarr/m/", "p.zarr/m2/"),
    *(f"p.zarr/big/{i:04d}" for i in range(1010)),
]


@pytest.mark.unit
def test_staged_list_s3_ls_answers_as_s3fs_ls_does(subtests: Any) -> None:
    """The answer of `ls` equals s3fs `ls` for every shape of name, cold, after the parent, and refreshed."""
    names = ["", "d", "d/", "d/nope/deeper", "zarr.json", "fp", "ab", "fd", "m", "m/", "big"]
    hidden = fsspec_backend._is_hidden_listing_entry

    def answer(ls: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return [entry for entry in ls(*args, **kwargs) if not hidden(entry)]
        except FileNotFoundError:
            return "absent"

    with CountingMotoServer() as server:
        fs, bucket = _fsspec_on_moto(server, _STAGED_LIST_KEYS)
        for name in names:
            uri = StorageUri.parse(f"s3://{bucket}/p.zarr/{name}")
            path = fs._to_path(uri)
            parent = StorageUri.parse(f"s3://{path.rstrip('/').rpartition('/')[0]}")
            for detail in (False, True):
                expected = answer(fs._fs.ls, path, detail=detail, refresh=True)
                for mode in ("cold", "after the parent", "refreshed"):
                    with subtests.test(f"{name!r} detail={detail} {mode}"):
                        fs._fs.invalidate_cache()
                        if mode != "cold":
                            answer(fs.ls, parent)  # an absent parent is listed as far as it goes
                        assert answer(fs.ls, uri, detail, mode == "refreshed") == expected


@pytest.mark.unit
def test_staged_list_s3_ls_of_an_absent_child_after_its_parent_sends_at_most_one_request() -> None:
    """The parent listing is cached: an absent child costs its own directory probe and no more."""
    with CountingMotoServer() as server:
        fs, bucket = _fsspec_on_moto(server, [f"p.zarr/few/{i:04d}/r.json" for i in range(10)])
        fs.ls(StorageUri.parse(f"s3://{bucket}/p.zarr/few"))
        server.clear()
        with pytest.raises(FileNotFoundError):
            fs.ls(StorageUri.parse(f"s3://{bucket}/p.zarr/few/nope"))
        assert len(server.requests) <= 1


@pytest.mark.unit
@pytest.mark.parametrize("name", ["a.bin", "nope"])
def test_staged_list_s3_ls_of_a_file_or_absent_name_caches_no_partial_parent_listing(
    name: str,
) -> None:
    """A cold `ls` of a name lists only the keys starting with it, and the parent listing stays whole."""
    keys = ["p.zarr/few/a.bin", "p.zarr/few/a.bin.bak", "p.zarr/few/b/x", "p.zarr/few/z.bin"]
    with CountingMotoServer() as server:
        fs, bucket = _fsspec_on_moto(server, keys)
        parent = StorageUri.parse(f"s3://{bucket}/p.zarr/few")
        with contextlib.suppress(FileNotFoundError):
            fs.ls(parent.join(name))
        assert f"{bucket}/p.zarr/few" not in fs._fs.dircache
        assert fs.ls(parent) == fs._fs.ls(f"{bucket}/p.zarr/few", refresh=True)
        assert len(fs.ls(parent)) == 4


@pytest.mark.unit
def test_staged_list_s3_ls_of_a_name_whose_listing_is_denied_raises_file_not_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A store error on the lookup of a file by name answers as s3fs does: no such file."""
    from botocore.exceptions import ClientError

    class Denying:
        """The real S3 client, except a listing whose prefix is not ``p.zarr/few/a.bin/`` is denied."""

        def __init__(self, real: Any) -> None:
            self._real = real

        def __getattr__(self, attr: str) -> Any:
            return getattr(self._real, attr)

        @staticmethod
        def _deny() -> ClientError:
            return ClientError(
                {"Error": {"Code": "AccessDenied", "Message": "no"}}, "ListObjectsV2"
            )

        async def list_objects_v2(self, **kw: Any) -> Any:
            if kw.get("Prefix") != "p.zarr/few/a.bin/":
                raise self._deny()
            return await self._real.list_objects_v2(**kw)

        async def list_object_versions(self, **kw: Any) -> Any:
            if kw.get("Prefix") != "p.zarr/few/a.bin/":
                raise self._deny()
            return await self._real.list_object_versions(**kw)

        def get_paginator(self, name: str) -> Any:
            paginator, deny = self._real.get_paginator(name), self._deny

            class Paginator:
                def paginate(self, **kw: Any) -> Any:
                    if kw.get("Prefix") != "p.zarr/few/a.bin/":
                        raise deny()
                    return paginator.paginate(**kw)

            return Paginator()

    with CountingMotoServer() as server:
        fs, bucket = _fsspec_on_moto(server, ["p.zarr/few/a.bin", "p.zarr/few/b/x"])
        real_get_s3 = fs._fs.get_s3

        async def get_s3(bucket_name: str | None = None) -> Denying:
            return Denying(await real_get_s3(bucket_name))

        monkeypatch.setattr(fs._fs, "get_s3", get_s3)
        with pytest.raises(FileNotFoundError):
            fs.ls(StorageUri.parse(f"s3://{bucket}/p.zarr/few/a.bin"))


@pytest.mark.unit
def test_staged_list_s3_ls_of_a_name_beside_colliding_siblings_costs_two_requests_at_any_count() -> (
    None
):
    """An absent name and a file are each answered in 2 requests beside 10, 990 and 1,010 siblings named like them."""
    hidden = fsspec_backend._is_hidden_listing_entry
    sent: dict[tuple[int, str], int] = {}
    with CountingMotoServer() as server:
        for n in (10, 990, 1010):
            siblings = [f"a-{i:05d}/x" for i in range(n - 2)] + ["a.x/y", "a0/z"]
            keys = [f"p.zarr/abs/{s}" for s in siblings]
            keys += ["p.zarr/fil/a", *(f"p.zarr/fil/{s}" for s in siblings[:-1])]
            fs, bucket = _fsspec_on_moto(server, keys)
            for name in ("abs/a", "abs/a-0", "fil/a"):
                fs._fs.invalidate_cache()
                server.clear()
                uri = StorageUri.parse(f"s3://{bucket}/p.zarr/{name}")
                if name == "fil/a":
                    listed = fs.ls(uri)
                    sent[(n, name)] = len(server.requests)
                    raw = fs._fs.ls(f"{bucket}/p.zarr/{name}", refresh=True)
                    assert listed == [e for e in raw if not hidden(e)] == [f"{bucket}/p.zarr/fil/a"]
                else:
                    with pytest.raises(FileNotFoundError):
                        fs.ls(uri)
                    sent[(n, name)] = len(server.requests)
    assert sent == dict.fromkeys(sent, 2)


@pytest.mark.unit
def test_local_fsspec_ls_of_an_absent_path_raises_file_not_found_and_lists_as_before(
    tmp_path: Path,
) -> None:
    """A file-bound driver keeps raising for an absent path and answers a directory as fsspec does."""
    (tmp_path / "d").mkdir()
    (tmp_path / "d" / "x.bin").write_bytes(b"x")
    fs = FsspecFilesystem.from_binding(make_test_binding(tmp_path))

    with pytest.raises(FileNotFoundError):
        fs.ls(StorageUri.from_local_path(tmp_path / "d" / "nope"))
    for detail in (False, True):
        assert fs.ls(StorageUri.from_local_path(tmp_path / "d"), detail) == fs._fs.ls(
            str(tmp_path / "d"), detail=detail
        )

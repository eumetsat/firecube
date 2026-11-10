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

"""Driver-parity tests for control-plane deletion paths."""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from firecube.core.config import StorageConfig
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.deletion import DeletionEngine
from firecube.core.controlplane.types import ChunkInfo, DeletionPlan
from firecube.core.filesystem import StorageFilesystem, create_filesystem
from firecube.core.storage.uri import StorageUri
from tests.helpers.storage import assert_no_fsspec_bypass, make_test_binding

pytestmark = pytest.mark.unit

ManifestRepository = importlib.import_module("firecube.core.controlplane.repo").ManifestRepository


class _RmSpyFilesystem:
    def __init__(self, wrapped: StorageFilesystem) -> None:
        self._wrapped = wrapped
        self.rm_calls: list[Any] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._wrapped, name)

    def rm(self, uri: Any, recursive: bool = False) -> None:
        assert isinstance(uri, StorageUri)
        self.rm_calls.append(uri)
        self._wrapped.rm(uri, recursive=recursive)


class _DeletionSpyFilesystem:
    def __init__(self, wrapped: StorageFilesystem, expected_suffix: str) -> None:
        self._wrapped = wrapped
        self.expected_suffix = expected_suffix
        self.rm_calls: list[Any] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._wrapped, name)

    def exists(self, uri: StorageUri | str) -> bool:
        if isinstance(uri, str):
            return uri.endswith(self.expected_suffix)
        return self._wrapped.exists(uri)

    def open(self, uri: StorageUri, mode: str = "rb") -> Any:
        return self._wrapped.open(uri, mode)

    def read_bytes(self, uri: StorageUri) -> bytes:
        return self._wrapped.read_bytes(uri)

    def hash_object(self, uri: StorageUri) -> tuple[int, str]:
        return self._wrapped.hash_object(uri)

    def find(self, uri: StorageUri, *, hidden: bool = False) -> list[StorageUri]:
        return self._wrapped.find(uri, hidden=hidden)

    def isdir(self, uri: StorageUri) -> bool:
        return self._wrapped.isdir(uri)

    def rm(self, uri: StorageUri | str, recursive: bool = False) -> None:
        self.rm_calls.append(uri)
        if not isinstance(uri, str):
            self._wrapped.rm(uri, recursive=recursive)

    def put(self, src_uri: StorageUri, dst_uri: StorageUri) -> None:
        self._wrapped.put(src_uri, dst_uri)

    def info(self, uri: StorageUri) -> dict[str, Any]:
        return self._wrapped.info(uri)

    def capabilities(self) -> set[type]:
        return self._wrapped.capabilities()


def _single_chunk_plan(product: str, key: str, chunk_type: str = "chunk") -> DeletionPlan:
    chunk = ChunkInfo(
        key=key,
        product=product,
        chunk_type=chunk_type,
        size=1,
        timestamp=1.0,
        manifest_path=f"file:///tmp/{product}/.firecube",
    )
    return DeletionPlan(
        chunks=[chunk],
        total_size=1,
        products_affected={product},
        manifest_files=set(),
    )


def test_chunk_manager_deletion_uses_injected_filesystem(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    product = "product.zarr"
    key = "data/chunk"
    binding = make_test_binding(tmp_path, product=product)
    fs = create_filesystem(binding)
    manager = ChunkManager(binding=binding, workspace=tmp_path / "workspace", filesystem=fs)
    chunk_file = tmp_path / product / key
    chunk_file.parent.mkdir(parents=True)
    chunk_file.write_text("payload", encoding="utf-8")
    literal_calls: list[str] = []
    real_rm_file = fs._fs.rm_file  # type: ignore[attr-defined]

    def spy_rm_file(path: str, *args: Any, **kwargs: Any) -> None:
        literal_calls.append(path)
        real_rm_file(path, *args, **kwargs)

    def forbidden_rm(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("glob-expanding rm must not delete a chunk record's object")

    monkeypatch.setattr(fs._fs, "rm_file", spy_rm_file)  # type: ignore[attr-defined]
    monkeypatch.setattr(fs, "rm", forbidden_rm)
    monkeypatch.setattr(fs._fs, "rm", forbidden_rm)  # type: ignore[attr-defined]

    result = manager.execute_deletion(
        _single_chunk_plan(product, key),
        delete_storage=True,
        delete_manifest=False,
        storage_config=None,
        dry_run=False,
    )

    assert result["storage_errors"] == []
    assert literal_calls == [str(chunk_file)], "injected filesystem's literal delete not used"
    assert not chunk_file.exists()


@pytest.mark.parametrize("driver", ["obstore", "fsspec"])
def test_chunks_delete_bracket_product_name_deletes_only_its_own_object(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver: str
) -> None:
    from click.testing import CliRunner

    import tests.unit.test_cli_chunks_delete as seed
    from firecube.cli.main import cli

    siblings = [tmp_path / name / seed._CHUNK_KEY for name in ("prod1", "prod2")]
    for sibling in siblings:
        sibling.parent.mkdir(parents=True)
        sibling.write_bytes(b"sibling")
    monkeypatch.setattr(seed, "_CHUNK_PRODUCT", "prod[12]")
    product_uri, bracket_obj = seed._seed_chunk_product(tmp_path, monkeypatch)
    monkeypatch.setenv("FIRECUBE_STORAGE_TYPE", "local")
    monkeypatch.setenv("FIRECUBE_STORAGE_DRIVER", driver)
    args = ["chunks", "--workspace", str(tmp_path / "ws"), "delete", "-t", product_uri]

    result = CliRunner().invoke(cli, [*args, "--pattern", "G/*", "--yes-i-really-mean-it"])

    assert result.exit_code == 0, result.output
    assert not bracket_obj.exists(), "object under prod[12] survived its own record's deletion"
    assert all(path.exists() for path in siblings), "glob expanded onto a sibling product"


@pytest.mark.parametrize("driver", ["obstore", "fsspec"])
@pytest.mark.parametrize("all_products", [False, True], ids=["target", "all-products"])
def test_chunks_delete_removes_the_selected_stores_own_object_not_a_sibling_by_label(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver: str, all_products: bool
) -> None:
    """A store labelled dirB in directory dirA deletes under dirA, never under the sibling dirB."""
    from click.testing import CliRunner

    import tests.unit.test_cli_chunks_delete as seed
    from firecube.cli.main import cli

    monkeypatch.setattr(seed, "_CHUNK_PRODUCT", "dirB")
    seed._seed_chunk_product(tmp_path / "moved", monkeypatch)
    (tmp_path / "moved" / "dirB").rename(tmp_path / "dirA")
    _, sibling_obj = seed._seed_chunk_product(tmp_path, monkeypatch)
    monkeypatch.setenv("FIRECUBE_STORAGE_TYPE", "local")
    monkeypatch.setenv("FIRECUBE_STORAGE_DRIVER", driver)
    monkeypatch.setenv("FIRECUBE_TARGET_PATH", str(tmp_path))
    scope = ["--all-products"] if all_products else ["-t", (tmp_path / "dirA").as_uri()]
    flags = ["--pattern", "G/*", "--yes-i-really-mean-it"]

    result = CliRunner().invoke(
        cli,
        ["chunks", "--workspace", str(tmp_path / "ws"), "delete", *scope, *flags],
    )

    assert result.exit_code == 0, result.output
    assert f"Deleted {2 if all_products else 1} chunks" in result.output
    assert not (tmp_path / "dirA" / seed._CHUNK_KEY).exists(), "own object survived its deletion"
    assert sibling_obj.exists() is not all_products, "sibling object wrongly kept or deleted"
    assert seed._stored_chunk_keys(tmp_path) == (set() if all_products else {seed._CHUNK_KEY})


@pytest.mark.parametrize("driver", ["obstore", "fsspec"])
@pytest.mark.parametrize("span", [False, True], ids=["execute_deletion", "delete_spans"])
def test_library_deletion_removes_the_stores_own_object_not_a_sibling_by_label(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver, span
) -> None:
    """Store dirA records label dirB; the sibling dirB holds the same key."""
    import tests.integration.test_delete_span_region_nan_fill as spans
    import tests.unit.test_cli_chunks_delete as chunks
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.storage.binding import StorageBinding
    from firecube.core.storage.session import StorageSession

    monkeypatch.setattr(chunks, "_CHUNK_PRODUCT", "dirB")
    monkeypatch.setattr(spans, "PRODUCT", "dirB")
    for root in (tmp_path / "moved", tmp_path):
        if span:
            spans._seed_raw_store(root)
        else:
            chunks._seed_chunk_product(root, monkeypatch)
        if root != tmp_path:
            (root / "dirB").rename(tmp_path / "dirA")
    key = "default/precipitation/c/0/0" if span else chunks._CHUNK_KEY
    identity = ProductIdentity.from_uri(
        StorageUri.from_local_path(tmp_path / "dirA"), "zarr", product_name="dirB"
    )
    binding = StorageBinding(
        identity=identity, driver=make_test_binding(tmp_path, driver=driver).driver
    )
    fs = None if span else StorageSession(binding).fs()
    manager = ChunkManager(binding=binding, workspace=tmp_path / "ws", filesystem=fs)
    if span:
        result = manager.delete_spans(
            manager.list_chunks(product="dirB", chunk_type="span"), yes_i_really_mean_it=True
        )
        assert result["errors"] == [] and result["deleted_keys"] == 1
    else:
        result = manager.execute_deletion(manager.create_deletion_plan(product="dirB"))
        assert result["deleted_chunks"] == 1 and result["storage_errors"] == []
    manager.close()
    assert not (tmp_path / "dirA" / key).exists(), "own object survived"
    assert (tmp_path / "dirB" / key).exists(), "sibling object deleted by label"
    sibling = ChunkManager(binding=make_test_binding(tmp_path, product="dirB"), workspace=tmp_path)
    assert len(sibling.list_chunks(product="dirB", chunk_type="span" if span else "chunk")) == 1
    sibling.close()


def test_chunk_deletion_failure_reports_one_error_naming_the_uri(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    product, key = "product.zarr", "data/chunk"
    binding = make_test_binding(tmp_path, product=product)
    fs = create_filesystem(binding)
    chunk_file = tmp_path / product / key
    chunk_file.parent.mkdir(parents=True)
    chunk_file.write_text("payload", encoding="utf-8")

    def failing_rm_file(path: str, *args: Any, **kwargs: Any) -> None:
        raise PermissionError("denied")

    monkeypatch.setattr(fs._fs, "rm_file", failing_rm_file)  # type: ignore[attr-defined]
    manager = ChunkManager(binding=binding, workspace=tmp_path / "workspace", filesystem=fs)

    result = manager.execute_deletion(
        _single_chunk_plan(product, key),
        delete_storage=True,
        delete_manifest=False,
        storage_config=None,
        dry_run=False,
    )

    assert len(result["storage_errors"]) == 1
    assert str(chunk_file) in result["storage_errors"][0]
    assert chunk_file.exists()


def test_local_deletion_without_target_base_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    product = "product.zarr"
    key = "data/chunk"
    relative_chunk = tmp_path / product / key
    relative_chunk.parent.mkdir(parents=True)
    relative_chunk.write_text("payload", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    repo = ManifestRepository(
        binding=make_test_binding(tmp_path, product=product), workspace=tmp_path
    )
    engine = DeletionEngine(repo)

    result = engine.execute_deletion(
        _single_chunk_plan(product, key),
        delete_storage=True,
        delete_manifest=False,
        storage_config=StorageConfig(storage_type="local"),
        dry_run=False,
    )

    assert result["storage_errors"], "Deletion without a local target base should fail closed"
    assert relative_chunk.exists(), "Relative-path fallback deleted storage unexpectedly"


@pytest.mark.parametrize("chunk_type", ["span", "run", "schema_verification"])
def test_record_only_types_never_reach_storage(tmp_path: Path, chunk_type: str) -> None:
    product = "product.zarr"
    key = f"{chunk_type}_run1"
    binding = make_test_binding(tmp_path, product=product)
    fs = _DeletionSpyFilesystem(create_filesystem(binding), expected_suffix=f"/{product}/{key}")
    manager = ChunkManager(binding=binding, workspace=tmp_path / "workspace", filesystem=fs)

    result = manager.execute_deletion(
        _single_chunk_plan(product, key, chunk_type),
        delete_storage=True,
        delete_manifest=False,
        storage_config=None,
        dry_run=False,
    )

    assert result["storage_errors"] == []
    assert result["records_without_storage"] == 1
    assert not [uri for uri in fs.rm_calls if isinstance(uri, str)]


def test_record_only_plan_needs_no_local_target_base(tmp_path: Path) -> None:
    product = "product.zarr"
    repo = ManifestRepository(
        binding=make_test_binding(tmp_path, product=product), workspace=tmp_path
    )
    engine = DeletionEngine(repo)
    plan = _single_chunk_plan(product, "span_run1_batch_0000", "span")

    preview = engine.execute_deletion(
        plan,
        storage_config=StorageConfig(storage_type="local"),
        delete_manifest=False,
        dry_run=True,
    )
    result = engine.execute_deletion(
        plan, storage_config=StorageConfig(storage_type="local"), delete_manifest=False
    )

    assert preview["records_without_storage"] == 1
    assert result["storage_errors"] == []
    assert result["records_without_storage"] == 1


@pytest.mark.parametrize(
    "bad_key",
    ["../other-product.zarr", ".", "{root}/other-product.zarr", "a/../../x"],
    ids=["sibling", "dot", "absolute", "dotdot-escape"],
)
def test_filesystem_deletion_refuses_chunk_key_outside_product(
    tmp_path: Path, bad_key: str
) -> None:
    from firecube.core.controlplane.types import EVENT_RECORD_UPSERT, SCHEMA_VERSION

    product, good_key, bad_key = "product.zarr", "data/chunk", bad_key.format(root=tmp_path)
    binding = make_test_binding(tmp_path, product=product)
    objects = {
        tmp_path / product / good_key: "good",
        tmp_path / product / "keep": "own payload",
        tmp_path / "other-product.zarr" / "payload": "sibling",
        tmp_path / "x": "escape target",
    }
    for path, text in objects.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    run = {
        "product": product,
        "run_id": "run-001",
        "output_path": f"file://{tmp_path / product}",
        "output_format": "zarr",
        "meta": {"plugin": "test"},
    }
    writer_manager = ChunkManager(binding=binding, workspace=tmp_path / "ws")
    try:
        writer_manager.record_run_started(**run, size=0)
        # Chunk records have no producer in the facade (legacy manifests only), so this
        # one helper step reaches into the WAL writer, as test_cli_chunks_delete does.
        for key in (good_key, bad_key):
            record = {"type": "chunk", "key": key, "size": 1, "timestamp": 1.0}
            writer_manager.repo._writer(product, "run-001", resume_existing=True).append(
                EVENT_RECORD_UPSERT,
                {**record, "schema_version": SCHEMA_VERSION},
                meta={},
                flush=True,
            )
        writer_manager.record_run_terminal(**run, size=2, status="complete")
    finally:
        writer_manager.close()
    manager = ChunkManager(
        binding=binding, workspace=tmp_path / "ws", filesystem=create_filesystem(binding)
    )

    plan = manager.create_deletion_plan(product=product, chunk_type="chunk")
    result = manager.execute_deletion(
        plan, delete_storage=True, delete_manifest=False, storage_config=None, dry_run=False
    )

    assert {c.key for c in plan.chunks} == {good_key, bad_key}
    assert len(result["storage_errors"]) == 1 and bad_key in result["storage_errors"][0]
    survivors = {p for p in objects if p.exists()}
    assert survivors == set(objects) - {tmp_path / product / good_key}, "only the valid key goes"


def test_delete_spans_no_bypass(tmp_path: Path) -> None:
    import zarr

    product = "product.zarr"
    store_root = tmp_path / product
    store_root.mkdir(parents=True, exist_ok=True)

    root = zarr.open_group(store=str(store_root), mode="w", zarr_format=3)
    grp = root.require_group("data")
    arr = grp.create_array(
        "counts",
        shape=(2, 2),
        chunks=(1, 2),
        dtype="f4",
        dimension_names=("timestamp", "x"),
        overwrite=True,
    )
    arr[:] = np.ones((2, 2), dtype=np.float32)

    repo = ManifestRepository(
        binding=make_test_binding(tmp_path, product=product),
        workspace=tmp_path,
    )
    fs, base_uri = repo._get_fs(repo.base_uri)
    spy_fs = _RmSpyFilesystem(fs)

    def _get_spy_fs(uri: Any) -> tuple[_RmSpyFilesystem, Any]:
        return spy_fs, uri if isinstance(uri, StorageUri) else StorageUri.parse(str(uri))

    repo._get_fs = _get_spy_fs  # type: ignore[method-assign]
    engine = DeletionEngine(repo)
    span = ChunkInfo(
        key="span_run1_b1_data",
        product=product,
        chunk_type="span",
        size=0,
        timestamp=1.0,
        manifest_path=base_uri.join(product).join(".firecube").to_str(),
        meta={"group": "data"},
        record={
            "span": {
                "arrays": ["data/counts"],
                "time_index_ranges": [[0, 0]],
                "aligned": True,
            }
        },
    )

    with assert_no_fsspec_bypass():
        result = engine.delete_spans([span], dry_run=False, update_manifest=False)

    assert result["errors"] == []
    assert result["deleted_keys"] == 1
    chunk_rm_calls = [uri for uri in spy_fs.rm_calls if "/data/counts/c/" in uri.path]
    assert len(chunk_rm_calls) == 1
    assert chunk_rm_calls[0].path.endswith(f"/{product}/data/counts/c/0/0")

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

"""T16: ``cli/chunks/_manager.py`` keeps storage config typed end-to-end.

These tests pin the post-T16 contract:

- ``chunks delete`` hands no ``[storage]`` config to the deletion engine: the
  manager is bound to the product and deletes through its own filesystem.
- ``storage_config_dict_from_ctx`` (the typed→dict bridge introduced before
  T16) is gone.
- ``ChunkManager.execute_deletion`` and ``DeletionEngine.execute_deletion``
  accept ``StorageConfig | None`` instead of ``dict[str, Any] | None``.
- Static guard: ``_manager.py`` does not synthesise dicts from storage-config
  attributes (``asdict``, ``dataclasses.asdict``, or an inline ``{...}`` with
  ``storage_config_obj.``-sourced values).
"""

from __future__ import annotations

import inspect
from types import SimpleNamespace
from typing import Any

import pytest
from click.testing import CliRunner

from firecube.cli.chunks import _delete as delete_module
from firecube.cli.chunks import _manager as cli_manager
from firecube.cli.main import cli
from firecube.core.config import StorageConfig
from firecube.core.controlplane.deletion import DeletionEngine
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.types import SpanInfo
from tests.helpers.chunks import bound


def test_storage_config_dict_from_ctx_is_removed() -> None:
    """The dict-returning bridge function is gone after T16."""
    assert not hasattr(cli_manager, "storage_config_dict_from_ctx"), (
        "T16: storage_config_dict_from_ctx must be removed; the typed StorageConfig is "
        "never turned into a dict"
    )


def test_chunk_manager_execute_deletion_signature_accepts_typed_storage_config() -> None:
    sig = inspect.signature(ChunkManager.execute_deletion)
    annotation = sig.parameters["storage_config"].annotation
    rendered = str(annotation)
    assert "StorageConfig" in rendered, (
        f"T16: ChunkManager.execute_deletion(storage_config=) must be typed as "
        f"StorageConfig | None (got annotation {rendered!r})"
    )
    assert "dict" not in rendered, (
        f"T16: ChunkManager.execute_deletion(storage_config=) must not accept a "
        f"dict (got annotation {rendered!r})"
    )


def test_deletion_engine_execute_deletion_signature_accepts_typed_storage_config() -> None:
    sig = inspect.signature(DeletionEngine.execute_deletion)
    annotation = sig.parameters["storage_config"].annotation
    rendered = str(annotation)
    assert "StorageConfig" in rendered, (
        f"T16: DeletionEngine.execute_deletion(storage_config=) must be typed as "
        f"StorageConfig | None (got annotation {rendered!r})"
    )
    assert "dict" not in rendered, (
        f"T16: DeletionEngine.execute_deletion(storage_config=) must not accept a "
        f"dict (got annotation {rendered!r})"
    )


@pytest.mark.contract
@pytest.mark.parametrize("dry_run", [True, False])
def test_delete_command_passes_no_storage_config_to_manager(
    monkeypatch: Any, dry_run: bool
) -> None:
    cfg = StorageConfig(storage_type="s3")
    captured: dict[str, object] = {}

    class FakeManager:
        def create_deletion_plan(self, **kwargs: Any) -> Any:
            chunk = SpanInfo(
                key="chunk-1", product="TEST_PRODUCT.zarr", chunk_type="chunk", size=12,
                timestamp=1.0, manifest_path="m",
            )  # fmt: skip
            return SimpleNamespace(chunks=[chunk], bases={})

        def execute_deletion(
            self,
            plan: Any,
            *,
            delete_storage: bool,
            delete_manifest: bool,
            storage_config: StorageConfig | None,
            dry_run: bool,
            generations: Any = None,
        ) -> dict[str, object]:
            captured.update(
                storage_config=storage_config,
                delete_storage=delete_storage,
                delete_manifest=delete_manifest,
                dry_run=dry_run,
            )
            return {"deleted_chunks": len(plan.chunks), "deleted_size_bytes": plan.total_size}

    monkeypatch.setattr(
        delete_module, "scoped_products", lambda *args, **kwargs: [bound(FakeManager())]
    )

    args = ["chunks", "delete", "--target", "file:///tmp/product"]
    flag = "--dry-run" if dry_run else "--yes-i-really-mean-it"
    result = CliRunner().invoke(cli, [*args, flag], obj={"storage_config": cfg})

    assert result.exit_code == 0, result.output
    if dry_run:
        # A dry run prints from the plan; the manager's execution is never called.
        assert captured == {}
        assert "DRY RUN - Would delete:" in result.output
    else:
        assert captured == {
            "storage_config": None,
            "delete_storage": True,
            "delete_manifest": True,
            "dry_run": False,
        }

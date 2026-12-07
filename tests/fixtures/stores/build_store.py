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

"""Build one fixture store tree from the control-plane code of the interpreter's firecube.

Usage: python build_store.py {branch|v018} <target directory>

The target directory receives one store, `store.zarr/`, holding only the `.firecube/`
control plane. The `branch` profile writes every record kind that the layout with
active-run markers and no ledger knows: a complete, a failed, an abandoned, a started and a
damaged run, the store mark and a compact cache. The `v018` profile writes what firecube v0.1.8 writes: three
complete runs, one failed run and one started run, and no `.firecube/active/`.
"""

# This script targets the tree before the ledger, which still has `controlplane._active` and
# `ChunkManager.rebuild_compact`; neither exists in the current source.
# pyright: reportMissingImports=false, reportAttributeAccessIssue=false

from __future__ import annotations

import sys
import tempfile
from pathlib import Path
from typing import Any

from firecube.core.controlplane import ChunkManager, SpanCoverage
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.uri import StorageUri

PRODUCT = "store.zarr"
GROUP = "grp"


def _manager(parent: Path) -> ChunkManager:
    uri = StorageUri.from_local_path(parent / PRODUCT)
    identity = ProductIdentity.from_uri(uri, "zarr", product_name=PRODUCT)
    binding = StorageBinding(identity=identity, driver=StorageDriverConfig(driver="fsspec"))
    workspace = Path(tempfile.mkdtemp(prefix="fixture_ws_"))
    return ChunkManager(binding=binding, workspace=workspace)


def _common(run_id: str) -> dict[str, Any]:
    return {
        "product": PRODUCT,
        "run_id": run_id,
        "output_path": PRODUCT,
        "output_format": "zarr",
        "size": 1,
        "meta": {"plugin": "fixture"},
    }


def _complete(cm: ChunkManager, run_id: str, first: int) -> None:
    cm.record_run_started(**_common(run_id))
    cm.record_span(
        PRODUCT,
        run_id,
        "batch-0",
        GROUP,
        "active",
        coverage=SpanCoverage(
            group=GROUP,
            arrays=["precip"],
            time_index_ranges=[[first, first + 9]],
            time_min="2026-01-01T00:00:00",
            time_max="2026-01-01T09:00:00",
        ),
    )
    cm.record_run_terminal(**_common(run_id), status="complete")


def _failed(cm: ChunkManager, run_id: str) -> None:
    cm.record_run_started(**_common(run_id))
    cm.record_run_failed(**_common(run_id), error="fixture failure")


def build_branch(parent: Path) -> None:
    from firecube.core.controlplane._active import write_marker

    cm = _manager(parent)
    _complete(cm, "run-complete", 0)
    _failed(cm, "run-failed")
    cm.record_run_started(**_common("run-abandoned"))
    cm.abandon_run(product=PRODUCT, run_id="run-abandoned", reason="fixture abandon")
    cm.rebuild_compact(PRODUCT)
    cm.record_run_started(**_common("run-started"))
    damaged = parent / PRODUCT / ".firecube" / "runs" / "run-damaged"
    damaged.mkdir(parents=True)
    (damaged / "run.json").write_bytes(b'["not", "a", "run"]')
    control_path, _ = cm.repo._resolver(PRODUCT)  # type: ignore[misc]
    write_marker(cm.repo._fs, control_path, "run-damaged")  # type: ignore[arg-type]


def build_v018(parent: Path) -> None:
    cm = _manager(parent)
    for index in range(3):
        _complete(cm, f"run-complete-{index}", index * 10)
    _failed(cm, "run-failed")
    cm.record_run_started(**_common("run-started"))


if __name__ == "__main__":
    profile, target = sys.argv[1], Path(sys.argv[2]).resolve()
    target.mkdir(parents=True, exist_ok=True)
    {"branch": build_branch, "v018": build_v018}[profile](target)

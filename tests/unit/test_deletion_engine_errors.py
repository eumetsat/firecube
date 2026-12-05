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

from pathlib import Path
from typing import Any

import pytest

from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.deletion import DeletionEngine
from firecube.core.controlplane.types import SpanInfo
from firecube.core.errors import ManifestError
from tests.helpers.rows import table_row
from tests.helpers.storage import make_test_binding


def _span_chunk(*, product: str) -> SpanInfo:
    return SpanInfo(
        key=f"span_{product}_b1_F120",
        product=product,
        chunk_type="span",
        size=0,
        timestamp=1.0,
        manifest_path=f"/tmp/{product}/.firecube/spans/span_b1_F120.json",
        meta={"group": ""},
        record={"span": {"arrays": [], "time_index_ranges": []}},
    )


@pytest.mark.unit
def test_delete_spans_refusals(subtests: Any, tmp_path: Path) -> None:
    with table_row(subtests, "delete_spans_raises_for_mixed_products", tmp_path) as (workdir, _):
        manager = ChunkManager(binding=make_test_binding(workdir), workspace=workdir)
        repo = manager.repo
        engine = DeletionEngine(manager)

        spans = [_span_chunk(product="p1"), _span_chunk(product="p2")]
        with pytest.raises(ManifestError) as exc:
            engine.delete_spans(spans, dry_run=True)

        assert "single product" in str(exc.value)

    with table_row(
        subtests, "delete_spans_raises_when_repository_filesystem_is_missing", tmp_path
    ) as (workdir, _):
        manager = ChunkManager(binding=make_test_binding(workdir), workspace=workdir)
        repo = manager.repo

        def _missing_fs(_base_uri: str):
            raise ManifestError("filesystem is not available")

        repo._get_fs = _missing_fs  # type: ignore[method-assign]
        engine = DeletionEngine(manager)

        with pytest.raises(ManifestError) as exc:
            engine.delete_spans([_span_chunk(product="p1")], dry_run=True)

        assert "filesystem is not available" in str(exc.value)

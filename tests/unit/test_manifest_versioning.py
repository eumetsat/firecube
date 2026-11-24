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

import gzip
import json
from typing import Any

from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.types import SpanCoverage
from tests.helpers.storage import make_test_binding


def test_control_plane_schema_version_p23fix_e2(tmp_path):
    """Verify that `.firecube/` event envelopes carry schema_version='v3'; the v2 records and the checkpoint blocks keep 'v2'."""
    workspace = tmp_path / "workspace"
    output_root = tmp_path / "repo"
    output_root.mkdir()

    cm = ChunkManager(binding=make_test_binding(output_root), workspace=workspace)

    cm.record_run_started(
        product="test-product",
        run_id="run-001",
        output_path="s3://bucket/test",
        output_format="zarr",
        size=100,
        meta={"env": "test"},
    )
    cm.record_span(
        product="test-product",
        run_id="run-001",
        batch_id="batch-001",
        group="group-A",
        status="active",
        coverage=SpanCoverage(
            group="group-A",
            arrays=["group-A/data"],
            time_index_ranges=[[0, 1]],
        ),
        meta={"env": "test"},
    )
    cm.record_run_terminal(
        product="test-product",
        run_id="run-001",
        output_path="s3://bucket/test",
        output_format="zarr",
        size=100,
        meta={"env": "test"},
        status="complete",
    )
    cm.write_checkpoint("test-product")
    cm.close()

    control_root = output_root / "test-product" / ".firecube"
    assert control_root.exists()

    run_dir = control_root / "runs" / "run-001"
    lines: list[dict] = []
    for events_file in sorted(run_dir.glob("events-*.jsonl")):
        lines.extend(
            json.loads(line)
            for line in events_file.read_text(encoding="utf-8").splitlines()
            if line.strip()
        )
    assert len(lines) >= 3
    for event in lines:
        assert event["schema_version"] == "v3"
        assert "event_type" in event
        assert event["record"]["schema_version"] == "v2"

    assert not (control_root / "compact").exists()
    blocks = sorted((control_root / "checkpoint" / "blocks").glob("*/*/*.json.gz"))
    assert blocks, "write_checkpoint stored no block"
    versions: list[Any] = []

    def collect(node: Any) -> None:
        if isinstance(node, dict):
            versions.extend([node["schema_version"]] if "schema_version" in node else [])
            [collect(child) for child in node.values()]
        elif isinstance(node, list):
            [collect(child) for child in node]

    [collect(json.loads(gzip.decompress(block.read_bytes()))) for block in blocks]
    assert versions and set(versions) == {"v2"}, "records in a block keep the record version"

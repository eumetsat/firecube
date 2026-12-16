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

import logging
from pathlib import Path
from typing import Any

import pytest

from firecube.ingestor.templates.generic import GenericZarrIngestor
from firecube.ingestor.types.context import (
    IngestContext,
    IngestResult,
    PipelineRunState,
    PluginContext,
    RuntimeIngestContext,
)
from tests.helpers.rows import table_row


class _DummyZarrIngestor(GenericZarrIngestor):
    PRODUCT_NAME = "dummy_zarr"

    def build_dataset(self, group, items, ctx):  # pragma: no cover - not needed in this unit test
        _ = (group, items, ctx)
        return None

    def ingest(self, ctx: IngestContext) -> IngestResult:
        _ = ctx
        raise NotImplementedError


@pytest.mark.unit
def test_on_pipeline_start_checks(subtests: Any, tmp_path: Path, caplog) -> None:
    with table_row(
        subtests, "on_pipeline_start_warns_when_parallel_writes_are_serialized", tmp_path
    ) as (workdir, _):
        ingestor = _DummyZarrIngestor(name="dummy_zarr")

        state = PipelineRunState(
            product="dummy",
            pipeline_workers=4,
            batch_size=8,
            batches=(),
            ingestion_start_time=0.0,
            batch_creation_duration=0.0,
            processing_start_time=0.0,
        )
        input_ctx = IngestContext(source=".", target="out.zarr", output_format="zarr")
        runtime_ctx = RuntimeIngestContext.from_ingest_context(
            input_ctx,
            run_id="run-1",
            temp_root=workdir,
            materializer=lambda source: Path(source),
        )
        ctx = PluginContext(runtime_ctx)

        with caplog.at_level(logging.WARNING, logger="firecube.ingestor.dummy_zarr"):
            ingestor.on_pipeline_start(ctx, state)

        assert any(
            "appends commit in batch order" in rec.message and "prepare_batch_data" in rec.message
            for rec in caplog.records
        )

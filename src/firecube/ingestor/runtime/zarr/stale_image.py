# Copyright 2025-2026 EUMETSAT
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Detect a run that grew arrays beside a consolidated image of the root or of a written group."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from firecube.core.filesystem.protocol import StorageFilesystem
    from firecube.core.storage.uri import StorageUri
    from firecube.ingestor.types.context import PipelineResult, RuntimeIngestContext

_CONSOLIDATED_FIELD = "consolidated_metadata"
_NODE_DOCUMENT = "zarr.json"
logger = logging.getLogger(__name__)


def run_left_consolidated_image_stale(
    ctx: RuntimeIngestContext, results: Iterable[PipelineResult]
) -> bool:
    """Return whether a Zarr run grew arrays beside a consolidated image it did not refresh.

    Reads the root `zarr.json`, then the `zarr.json` of each group the run grew and of its
    parents, one GET each. A growing batch whose coverage names no group counts all its groups. Reads nothing unless a successful batch grew an array.

    Args:
        ctx: The run's context; its output session names the store.
        results: The run's batch results.
    """
    if str(ctx.output_format or "").lower() != "zarr" or ctx.storage is None:
        return False
    output = ctx.storage.output
    results = list(results)
    if output is None or not run_grew_arrays(results):
        return False
    fs, store_root = output.fs(), output.product.product_uri
    return any(
        document_carries_consolidated_image(fs, store_root, path)
        for path in _image_documents(results)
    )


def run_grew_arrays(results: Iterable[PipelineResult]) -> bool:
    """Return whether a successful batch result sets ``metrics["zarr"]["arrays_grew"]``.

    Args:
        results: The run's batch results.
    """
    return any(_grew_arrays(result) for result in results)


def _grew_arrays(result: PipelineResult) -> bool:
    zarr_metrics = result.metrics.get("zarr")
    return bool(
        result.success and isinstance(zarr_metrics, dict) and zarr_metrics.get("arrays_grew")
    )


def _grown_groups(result: PipelineResult) -> list[str]:
    """Return the groups named by the result's coverage, or the batch's groups when it names none.

    A group that received only static intents is absent from coverage, so empty coverage falls back.
    """
    coverage = result.metrics.get("coverage") or []
    groups = [
        str(entry["group"])
        for entry in coverage
        if isinstance(entry, dict) and entry.get("group") is not None
    ]
    return groups or [str(group) for group in result.batch.groups]


def _image_documents(results: Iterable[PipelineResult]) -> list[str]:
    """Return the root `zarr.json` first, then that of each group a growing batch grew and of its parents."""
    nodes: set[str] = set()
    for result in results:
        if not _grew_arrays(result):
            continue
        for group in _grown_groups(result):
            parts = [part for part in str(group).split("/") if part]
            nodes.update("/".join(parts[:depth]) for depth in range(1, len(parts) + 1))
    return [_NODE_DOCUMENT, *(f"{node}/{_NODE_DOCUMENT}" for node in sorted(nodes))]


def document_carries_consolidated_image(
    fs: StorageFilesystem, store_root: StorageUri, path: str = _NODE_DOCUMENT
) -> bool:
    """Return whether the group document at `path` below the store root carries a consolidated image.

    Reads the document with one GET. A missing or unreadable document gives ``False``.

    Args:
        fs: The driver bound to the store.
        store_root: The store root.
        path: The store-relative path of the group's `zarr.json`; the root's by default.
    """
    try:
        document = json.loads(fs.read_bytes(store_root.join(path)))
    except (OSError, ValueError) as exc:
        logger.debug("%s not read for the consolidated image check: %s", path, exc)
        return False
    return isinstance(document, dict) and bool(document.get(_CONSOLIDATED_FIELD))

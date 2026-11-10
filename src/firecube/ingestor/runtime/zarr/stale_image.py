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

"""Detect a run that grew arrays beside a consolidated image of the root `zarr.json`."""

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
logger = logging.getLogger(__name__)


def run_left_consolidated_image_stale(
    ctx: RuntimeIngestContext, results: Iterable[PipelineResult]
) -> bool:
    """Return whether a Zarr run grew arrays beside a root consolidated image it did not refresh.

    Reads the root ``zarr.json`` once, and only when a successful batch grew an array.

    Args:
        ctx: The run's context; its output session names the store.
        results: The run's batch results.
    """
    if str(ctx.output_format or "").lower() != "zarr" or ctx.storage is None:
        return False
    output = ctx.storage.output
    if output is None or not run_grew_arrays(results):
        return False
    return root_carries_consolidated_image(output.fs(), output.product.product_uri)


def run_grew_arrays(results: Iterable[PipelineResult]) -> bool:
    """Return whether a successful batch result sets ``metrics["zarr"]["arrays_grew"]``.

    Args:
        results: The run's batch results.
    """
    for result in results:
        zarr_metrics = result.metrics.get("zarr")
        if result.success and isinstance(zarr_metrics, dict) and zarr_metrics.get("arrays_grew"):
            return True
    return False


def root_carries_consolidated_image(fs: StorageFilesystem, store_root: StorageUri) -> bool:
    """Return whether the root `zarr.json` carries a consolidated metadata image.

    Reads the root document with one GET. A missing or unreadable document gives ``False``.

    Args:
        fs: The driver bound to the store.
        store_root: The store root.
    """
    try:
        document = json.loads(fs.read_bytes(store_root.join("zarr.json")))
    except (OSError, ValueError) as exc:
        logger.debug("Root zarr.json not read for the consolidated image check: %s", exc)
        return False
    return isinstance(document, dict) and bool(document.get(_CONSOLIDATED_FIELD))

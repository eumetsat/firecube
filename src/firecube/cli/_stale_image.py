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

"""Warn after `ingest` that the run left a consolidated image of the root or of a group stale."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from firecube.plugin_sdk import IngestResult

log = logging.getLogger("firecube.cli")


def warn_if_consolidated_image_is_stale(result: IngestResult, target_uri: str) -> bool:
    """Log one warning when the run grew arrays beside a consolidated image it did not refresh.

    Args:
        result: The result of the run.
        target_uri: The run's target URI, named in the refresh command.

    Returns:
        ``True`` when the warning was logged.
    """
    zarr_metrics = result.metrics.get("zarr")
    if not (isinstance(zarr_metrics, dict) and zarr_metrics.get("stale_consolidated_image")):
        return False
    log.warning(
        "This run grew arrays, but a consolidated metadata image, in the root zarr.json or "
        "in the zarr.json of a group the run wrote, still describes the old shapes. "
        "Refresh it with: firecube zarr metadata consolidate --target %s",
        target_uri,
    )
    return True

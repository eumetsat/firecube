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

"""Wrap the shared maintenance refusals into the archive's public claim error."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from firecube.core.errors import ExclusiveMaintenanceRefusedError, ProductUnderMaintenanceError
from firecube.maintenance.archive.errors import ArchiveClaimError


@contextmanager
def _claim_refusals_as_archive_errors(*, product: str, operation: str) -> Iterator[None]:
    """Raise `ArchiveClaimError` for an admission or claim refusal in the block.

    The error keeps the refusal's message, so its facts and recovery stay.

    Raises:
        ArchiveClaimError: The block raised `ExclusiveMaintenanceRefusedError` or
            `ProductUnderMaintenanceError`; the refusal is the cause.
    """
    try:
        yield
    except (ExclusiveMaintenanceRefusedError, ProductUnderMaintenanceError) as exc:
        raise ArchiveClaimError(
            exc.message or str(exc), product=product, operation=operation
        ) from exc

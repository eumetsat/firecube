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

"""Refusals that both the Zarr metadata engine and the Zarr upgrade engine raise."""

from __future__ import annotations

from firecube.core.errors import FirecubeError


class MigrationRefusedError(FirecubeError):
    """The executor refuses the migration.

    Attributes:
        step_id: The step the refusal concerns, or `None` when it concerns no step.
    """

    def __init__(self, message: str, *, step_id: str | None = None) -> None:
        self.step_id = step_id
        super().__init__(message)


class MetadataStateError(MigrationRefusedError):
    """Documents of the store hold bytes that neither the plan's before nor its after state has.

    Attributes:
        run_id: The run whose plan the documents are compared with, or `None`.
        paths: The store-relative paths of those documents.
    """

    def __init__(
        self,
        message: str,
        *,
        paths: tuple[str, ...],
        run_id: str | None = None,
        step_id: str | None = None,
    ) -> None:
        self.run_id = run_id
        self.paths = paths
        super().__init__(message, step_id=step_id)

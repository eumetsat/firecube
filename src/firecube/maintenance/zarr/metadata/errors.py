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

"""Errors that a Zarr metadata revision, an adoption or a consolidation raises when it
refuses a product.
"""

from __future__ import annotations

from typing import Final

from firecube.core.errors import CommandName, FirecubeError, Message
from firecube.maintenance.zarr.metadata.types import AttributeVerdict

_ADOPT_COMMAND: Final = CommandName(("adopt",), library="adopt_product")


_UPGRADE_COMMAND: Final = CommandName(("zarr", "upgrade"), library="upgrade_product")


class MigrationRefusedError(FirecubeError):
    """The executor refuses the migration.

    Attributes:
        step_id: The step the refusal concerns, or `None` when it concerns no step.
    """

    def __init__(self, message: str, *, step_id: str | None = None) -> None:
        self.step_id = step_id
        super().__init__(message)


class StepIdentityError(MigrationRefusedError):
    """The step is not installed, has no distribution, or ran before at another version.

    Attributes:
        recorded: `(distribution, version)` of an earlier run of the step, or `None`.
        installed: `(distribution, version)` of the installed step, or `None`.
    """

    def __init__(
        self,
        message: str,
        *,
        step_id: str | None,
        recorded: tuple[str, str] | None = None,
        installed: tuple[str, str] | None = None,
    ) -> None:
        self.recorded = recorded
        self.installed = installed
        super().__init__(message, step_id=step_id)


class StepPreconditionError(MigrationRefusedError):
    """The store has not applied a step this one depends on, or is at another release.

    Attributes:
        missing: The ids of required steps the store has not applied.
        from_release: The release the step requires, or `None`.
        current_release: The store's current release, or `None`.
    """

    def __init__(
        self,
        message: str,
        *,
        step_id: str,
        missing: tuple[str, ...] = (),
        from_release: str | None = None,
        current_release: str | None = None,
    ) -> None:
        self.missing = missing
        self.from_release = from_release
        self.current_release = current_release
        super().__init__(message, step_id=step_id)


class MigrationPlanError(MigrationRefusedError):
    """The step's plan cannot be applied to the store as it stands."""


class AttributeClassError(MigrationRefusedError):
    """The plan changes attributes its classes refuse.

    Attributes:
        refused: The refused attributes.
    """

    def __init__(self, message: str, *, step_id: str, refused: tuple[AttributeVerdict, ...]):
        self.refused = refused
        super().__init__(message, step_id=step_id)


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


def _error_text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else str(exc)


class MetadataConsolidationRefusedError(FirecubeError):
    """A metadata consolidation refuses the product and writes no metadata document."""

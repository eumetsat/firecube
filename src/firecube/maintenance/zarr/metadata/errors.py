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
from firecube.maintenance.zarr._refusal import MetadataStateError as MetadataStateError
from firecube.maintenance.zarr._refusal import MigrationRefusedError as MigrationRefusedError
from firecube.maintenance.zarr.metadata.types import AttributeVerdict

_ADOPT_COMMAND: Final = CommandName(("adopt",), library="adopt_product")


_UPGRADE_COMMAND: Final = CommandName(("zarr", "upgrade"), library="upgrade_product")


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
    """The store has not applied a step this one depends on.

    Attributes:
        missing: The ids of required steps the store has not applied.
    """

    def __init__(self, message: str, *, step_id: str, missing: tuple[str, ...] = ()) -> None:
        self.missing = missing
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


def _error_text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else str(exc)


class MetadataConsolidationRefusedError(FirecubeError):
    """A metadata consolidation refuses the product and writes no metadata document."""


class SnapshotRestoreRefusedError(FirecubeError):
    """A snapshot restore refuses the product and writes no metadata document.

    Attributes:
        snapshot_id: The snapshot as the caller named it.
        nodes: The node paths the refusal names, sorted; `""` is the root. Empty when the
            refusal concerns no node.
    """

    def __init__(self, message: Message, *, snapshot_id: str, nodes: tuple[str, ...] = ()) -> None:
        self.snapshot_id = snapshot_id
        self.nodes = nodes
        super().__init__(message)

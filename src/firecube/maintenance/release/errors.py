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

"""Errors, result types and run constants of the release engine."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Literal

from firecube.core.errors import FirecubeError
from firecube.core.zarr.migration import ReleaseRecord

if TYPE_CHECKING:
    from firecube.core.controlplane.releases import ReleaseVerification
    from firecube.maintenance.release.retention import RetentionVerification


_RUN_PREFIX: Final = "release-"
ReleaseOutcome = Literal["created", "resumed", "already-current"]
"""What a release create did: wrote the record, made an existing record current, or nothing."""

OUTCOME_CREATED: Final = "created"
OUTCOME_RESUMED: Final = "resumed"
OUTCOME_ALREADY_CURRENT: Final = "already-current"


class ReleaseRefusedError(FirecubeError):
    """The executor refuses to create the release.

    Attributes:
        version: The release version.
    """

    def __init__(self, message: str, *, version: str) -> None:
        self.version = version
        super().__init__(message)


class ReleaseConflictError(ReleaseRefusedError):
    """A record of the version exists, and the live documents differ from its snapshot.

    A version names one state of the store, so the record is never replaced.

    Attributes:
        snapshot: The snapshot id the existing record names.
        paths: The paths that differ: added, removed or changed.
    """

    def __init__(
        self, message: str, *, version: str, snapshot: str, paths: tuple[str, ...]
    ) -> None:
        self.snapshot = snapshot
        self.paths = paths
        super().__init__(message, version=version)


@dataclass(frozen=True)
class ReleaseCreateResult:
    """What `create_release_for_product` did.

    Attributes:
        outcome: `"created"` when this run wrote the record, `"resumed"` when it made an
            existing record current, `"already-current"` when nothing was left to do.
        run_id: The maintenance run, or `None` when the release was already current.
        release: The release record.
        documents: The metadata documents the run wrote, in write order.
    """

    outcome: ReleaseOutcome
    run_id: str | None
    release: ReleaseRecord
    documents: tuple[str, ...]


@dataclass(frozen=True)
class ReleasePlan:
    """What a release create would do, from live reads; the preview wrote nothing.

    Attributes:
        version: The release version.
        outcome: `"create"` when it would write the record, `"resume"` when it would make
            an existing record current, `"already-current"` when nothing is left to do.
        previous: The version the record names as previous, or `None` for the first.
        note: The note the record would keep.
        documents: The root documents the stamp would write, in write order.
        retention: The retention the record would carry, without the ids and digests
            only the run can know, or `None` when it retains nothing.
    """

    version: str
    outcome: Literal["create", "resume", "already-current"]
    previous: str | None
    note: str | None
    documents: tuple[str, ...]
    retention: Mapping[str, Any] | None


@dataclass(frozen=True)
class ReleaseListing:
    """The releases of a product.

    Attributes:
        releases: Every release record, oldest first.
        current: The version of the current release, or `None` when there is none.
    """

    releases: tuple[ReleaseRecord, ...]
    current: str | None


@dataclass(frozen=True)
class ReleaseCheck:
    """The result of `verify_release_for_product`.

    Attributes:
        verification: The comparison of the live metadata with the release snapshot.
        retention: The check of what the release retains.
    """

    verification: ReleaseVerification
    retention: RetentionVerification

    @property
    def holds(self) -> bool:
        """Whether the metadata matches the snapshot and the retention holds."""
        return self.verification.matches and self.retention.holds

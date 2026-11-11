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

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

from firecube.core.errors import FirecubeError, Message
from firecube.core.zarr.migration import ReleaseRecord

if TYPE_CHECKING:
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


class ReleaseNotPinnedError(ReleaseRefusedError):
    """The release records no object versions: it is copied, and its artifact holds its bytes.

    Attributes:
        kind: The kind the release records, `"copied"`.
        artifact: The URI of the release's artifact, or `None` when the caller gave none.
    """

    def __init__(
        self, message: str, *, version: str, kind: str | None, artifact: str | None = None
    ) -> None:
        self.kind = kind
        self.artifact = artifact
        super().__init__(message, version=version)


class ReleaseNotReadyError(ReleaseRefusedError):
    """The product is not ready for the release; each unmet condition names the command to run.

    Attributes:
        unmet: One message per unmet condition.
    """

    def __init__(self, message: str, *, version: str, unmet: tuple[Message, ...]) -> None:
        self.unmet = unmet
        super().__init__(message, version=version)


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
    """

    outcome: ReleaseOutcome
    run_id: str | None
    release: ReleaseRecord


@dataclass(frozen=True)
class ReleasePlan:
    """What a release create would do, from live reads; the preview wrote nothing.

    Attributes:
        version: The release version.
        outcome: `"create"` when it would write the record, `"resume"` when it would make
            an existing record current, `"already-current"` when nothing is left to do.
        kind: `"copied"` or `"pinned"`.
        artifact: The URI of the artifact a copied release writes, or `None`.
        note: The note the record would keep.
        version_attribute: The root attribute checked against the version, or `None`.
        writes: What the run would write, in write order: product-relative paths and the
            artifact URI.
        unmet: One message per condition the product does not meet; each names the
            command to run first. A run with any refuses and writes nothing.
    """

    version: str
    outcome: Literal["create", "resume", "already-current"]
    kind: str
    artifact: str | None
    note: str | None
    version_attribute: str | None
    writes: tuple[str, ...]
    unmet: tuple[Message, ...]


@dataclass(frozen=True)
class ReleaseExportResult:
    """What `export_release_for_product` wrote.

    Attributes:
        version: The exported release.
        artifact: The URI of the artifact written.
        objects: The number of objects the artifact holds and was checked for, its
            release documents included.
        bytes_copied: The bytes read at the recorded versions and written.
    """

    version: str
    artifact: str
    objects: int
    bytes_copied: int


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
        version: The release that was checked.
        retention: The check of the release's artifact or version pins.
    """

    version: str
    retention: RetentionVerification

    @property
    def holds(self) -> bool:
        """Whether the artifact or the version pins are intact."""
        return self.retention.holds

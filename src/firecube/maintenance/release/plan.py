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

"""Plan a release from live reads, writing nothing."""

from __future__ import annotations

import posixpath
from typing import TYPE_CHECKING, Literal

from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    INVENTORIES_DIRNAME,
    METADATA_DIRNAME,
    RELEASES_DIRNAME,
)
from firecube.core.errors import Message
from firecube.maintenance.release.errors import ReleasePlan

if TYPE_CHECKING:
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.storage.uri import StorageUri
    from firecube.maintenance.release.admission import ArtifactKind


def _kind_name(kind: ArtifactKind) -> str:
    from firecube.core.controlplane.releases import RELEASE_KIND_COPIED, RELEASE_KIND_PINNED

    return RELEASE_KIND_PINNED if kind == "pinned" else RELEASE_KIND_COPIED


def existing_plan(
    existing: StoredRelease, outcome: Literal["resume", "already-current"]
) -> ReleasePlan:
    """Return the plan of a release whose record exists; only its ref can be left to write."""
    from firecube.core.controlplane.releases import CURRENT_REF_KEY

    return ReleasePlan(
        version=existing.version,
        outcome=outcome,
        kind=existing.kind,
        artifact=existing.artifact,
        note=existing.note,
        version_attribute=None,
        writes=(CURRENT_REF_KEY,) if outcome == "resume" else (),
        unmet=(),
    )


def new_plan(
    *,
    version: str,
    kind: ArtifactKind,
    output: StorageUri | None,
    note: str | None,
    version_attribute: str | None,
    unmet: tuple[Message, ...],
) -> ReleasePlan:
    """Return the plan of a new release: what its run would write, in order, and what is unmet."""
    from firecube.core.controlplane.releases import CURRENT_REF_KEY, record_key

    releases = posixpath.join(CONTROL_DIRNAME, RELEASES_DIRNAME)
    writes = [
        posixpath.join(CONTROL_DIRNAME, METADATA_DIRNAME) + "/",
        posixpath.join(releases, INVENTORIES_DIRNAME) + "/",
    ]
    if output is not None:
        writes.append(output.to_str())
    writes += [record_key(version), CURRENT_REF_KEY]
    return ReleasePlan(
        version=version,
        outcome="create",
        kind=_kind_name(kind),
        artifact=None if output is None else output.to_str(),
        note=note,
        version_attribute=version_attribute,
        writes=tuple(writes),
        unmet=unmet,
    )

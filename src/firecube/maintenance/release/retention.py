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

"""Verify the artifact or the version pins of a release.

`verify_retention` checks a copied release's artifact against its inventory and the
documents its release adds, through the archive engine, or a pinned release's listed
object versions. The pins are checked in `versions`.
"""

from __future__ import annotations

import os
import zipfile
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

from firecube.core.controlplane.types import INVENTORY_KIND_S3_VERSIONS
from firecube.core.errors import ControlPlaneCorruptionError
from firecube.core.storage.uri import StorageUri

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.product.open import Product
    from firecube.maintenance.archive import ArtifactCheck

RETENTION_KIND_ZIP: Final = "zip"
RETENTION_KIND_STORE: Final = "store"
RETENTION_KIND_VERSIONS: Final = INVENTORY_KIND_S3_VERSIONS
ArchiveState = Literal["present", "missing", "changed"]
"""Whether a release's zip artifact exists and still holds what its inventory records."""
BackupChainState = Literal["intact", "broken"]
"""Whether every previous backup below a zip artifact is intact; a full artifact has none."""
RecordedState = Literal["unchanged", "changed"]
"""Whether a bucket setting still equals the value the release recorded."""
InventoryState = Literal["intact", "lost", "changed"]
"""Whether the pinned versions still exist, or a store artifact matches its inventory."""
CheckedScope = Literal["all", "sample"]
"""Whether every listed object version was checked, or a random sample."""


@dataclass(frozen=True)
class RetentionVerification:
    """Whether a release's artifact or version pins still hold what its inventory records.

    Attributes:
        version: The release version.
        kind: `"zip"` or `"store"` for a copied release, `"s3-versions"` for a pinned one.
        archive: `"present"`, `"missing"` or `"changed"` for a zip artifact, else `None`.
        backup_chain: `"intact"` for a zip artifact, which is a full backup, else `None`.
        broken_at: The version of the first broken backup, or `None`.
        retention: For `"s3-versions"`, `"changed"` when the bucket's versioning state
            differs from the recorded one, else `"unchanged"`; otherwise `None`.
        lifecycle: For `"s3-versions"`, `"changed"` when the bucket's lifecycle
            configuration differs from the recorded one, else `"unchanged"`; otherwise `None`.
        inventory: For `"s3-versions"`, `"lost"` when a checked version is gone or no
            longer an object, else `"intact"`. For `"store"`, `"changed"` when an object
            is lost, changed or added, else `"intact"`. Otherwise `None`.
        lost: The number of checked versions or objects that are lost, or `None`.
        lost_keys: The keys of the lost versions or objects, sorted.
        checked: `"all"` when every listed version or object was checked, `"sample"` when
            a random sample was.
        checked_count: The number of versions or objects checked, or `None`.
        changed_keys: The keys whose artifact bytes differ, sorted.
        added_keys: The keys an artifact holds beyond its inventory and its release
            documents, sorted.
    """

    version: str
    kind: str | None
    archive: ArchiveState | None = None
    backup_chain: BackupChainState | None = None
    broken_at: str | None = None
    retention: RecordedState | None = None
    lifecycle: RecordedState | None = None
    inventory: InventoryState | None = None
    lost: int | None = None
    lost_keys: tuple[str, ...] = ()
    checked: CheckedScope | None = None
    checked_count: int | None = None
    # Appended last, so a positional construction of the earlier fields keeps its meaning.
    changed_keys: tuple[str, ...] = ()
    added_keys: tuple[str, ...] = ()

    @property
    def holds(self) -> bool:
        """Whether the artifact or the version pins are intact."""
        if self.kind is None:
            return True
        if self.kind == RETENTION_KIND_VERSIONS:
            return (
                self.retention == "unchanged"
                and self.lifecycle == "unchanged"
                and self.inventory == "intact"
            )
        if self.kind == RETENTION_KIND_STORE:
            return self.inventory == "intact"
        return self.archive == "present" and self.backup_chain == "intact"


def _artifact_uri(release: StoredRelease) -> StorageUri:
    """Return the parsed artifact URI of a copied release.

    Raises:
        ControlPlaneCorruptionError: The record names no artifact, or not a URI.
    """
    try:
        return StorageUri.parse(str(release.artifact))
    except ValueError as exc:
        raise ControlPlaneCorruptionError(
            f"release {release.version!r} names {release.artifact!r}, not a URI: {exc}"
        ) from exc


def _verified(release: StoredRelease, kind: str, check: ArtifactCheck) -> RetentionVerification:
    """Return the verification of a copied release from its artifact check."""
    if kind == RETENTION_KIND_ZIP:
        state: ArchiveState = "present" if check.holds else "changed"
        return RetentionVerification(
            version=release.version,
            kind=kind,
            archive=state,
            backup_chain="intact",
            lost=len(check.lost),
            lost_keys=check.lost,
            checked="all",
            checked_count=check.checked,
            changed_keys=check.changed,
            added_keys=check.added,
        )
    return RetentionVerification(
        version=release.version,
        kind=kind,
        inventory="intact" if check.holds else "changed",
        lost=len(check.lost),
        lost_keys=check.lost,
        checked="all",
        checked_count=check.checked,
        changed_keys=check.changed,
        added_keys=check.added,
    )


def _verify_artifact(
    product: Product, manager: ChunkManager, label: str, release: StoredRelease
) -> RetentionVerification:
    """Check a copied release's artifact against its inventory; read the artifact only.

    Raises:
        ManifestError: The release's inventory is missing.
        ControlPlaneCorruptionError: The record or the inventory is malformed.
        OSError: A read of a store artifact failed.
    """
    from firecube.core.controlplane.releases import artifact_documents
    from firecube.core.storage.transfer import session_for_uri
    from firecube.maintenance.archive import (
        check_store_artifact,
        check_zip_artifact,
        full_marker,
    )

    uri = _artifact_uri(release)
    inventory = manager.read_inventory(label, release.inventory)
    documents = artifact_documents(release, inventory)
    if not uri.path.rstrip("/").lower().endswith(".zip"):
        target = session_for_uri(uri, product.session.driver, format="zarr")
        check = check_store_artifact(target, inventory, documents)
        return _verified(release, RETENTION_KIND_STORE, check)
    if uri.protocol != "file":
        raise ControlPlaneCorruptionError(
            f"release {release.version!r} names {release.artifact!r}, not a local zip file"
        )
    if not os.path.isfile(uri.path):
        return RetentionVerification(
            version=release.version,
            kind=RETENTION_KIND_ZIP,
            archive="missing",
            backup_chain="intact",
        )
    manifest = manager.read_snapshot(label, release.snapshot).record.manifest
    marker = full_marker(version=release.version, inventory=release.inventory, manifest=manifest)
    try:
        check = check_zip_artifact(uri.path, inventory, documents, marker=marker)
    except zipfile.BadZipFile:
        return RetentionVerification(
            version=release.version,
            kind=RETENTION_KIND_ZIP,
            archive="changed",
            backup_chain="intact",
        )
    return _verified(release, RETENTION_KIND_ZIP, check)


def verify_retention(
    product: Product, version: str | None = None, *, sample: int | None = None
) -> RetentionVerification:
    """Check a release's artifact or its version pins against its inventory.

    For a copied release the call hashes every object of the artifact, through the
    archive engine. For a pinned release it re-reads the bucket's versioning and
    lifecycle and sends one HEAD per listed object version, or per version of a random
    sample. A HEAD that fails counts as a lost version. The call writes nothing and
    takes no claim.

    Args:
        product: The open product, from `open_product`.
        version: The release to check; `None` names the current release.
        sample: Check this many randomly chosen versions instead of all; a copied
            release ignores it.

    Raises:
        ValueError: `sample` is less than 1.
        ReleaseNotFoundError: No such release, or no current release.
        ReleaseRefusedError: The release pins object versions and the driver lists none.
        ManifestError: The release's inventory is missing.
        ControlPlaneCorruptionError: The record or the inventory is malformed.
    """
    from firecube.core.controlplane.releases import RELEASE_KIND_PINNED
    from firecube.maintenance.release.versions import verify_versions

    if sample is not None and sample < 1:
        raise ValueError(f"sample must be at least 1, not {sample}")
    session = product.session
    manager = session.control_plane()
    label = session.product.product_name
    try:
        release = manager.read_release(label, version)
        if release.kind == RELEASE_KIND_PINNED:
            return verify_versions(session, manager, release, sample)
        return _verify_artifact(product, manager, label, release)
    finally:
        manager.close()

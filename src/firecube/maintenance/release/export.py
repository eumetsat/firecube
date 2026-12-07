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

"""Export a pinned release to a new artifact, read at its recorded versions, and check it."""

from __future__ import annotations

import os
from collections.abc import Callable
from typing import TYPE_CHECKING

from firecube.core.errors import Message
from firecube.core.filesystem.protocol import ObjectVersions
from firecube.maintenance.release.admission import (
    _admit_artifact,
    _admit_output,
    _as_release_refusal,
)
from firecube.maintenance.release.errors import (
    ReleaseExportResult,
    ReleaseNotPinnedError,
    ReleaseRefusedError,
)
from firecube.maintenance.release.records import _ignore_line

if TYPE_CHECKING:
    from firecube.core.controlplane.types import Inventory
    from firecube.core.product.open import Product
    from firecube.core.storage.uri import StorageUri


def _admit_zip_path(version: str, path: str, inventory: Inventory) -> None:
    """Refuse a zip export path, or a release the zip writer would refuse; read only.

    Raises:
        ReleaseRefusedError: Something exists at `path`, or the release pins no root
            `zarr.json` or pins the zip marker entry.
    """
    from firecube.core.archive.zip.marker import MARKER_ENTRY

    if os.path.lexists(path):
        raise ReleaseRefusedError(
            Message("Something exists at {path}; an artifact never replaces a file.", path=path),
            version=version,
        )
    pinned = {item.key for item in inventory.objects if not item.delete_marker}
    if "zarr.json" not in pinned or MARKER_ENTRY in pinned:
        raise ReleaseRefusedError(
            Message(
                "Release {version!r} pins {state}, and a zip artifact holds a Zarr v3 store "
                "with no {marker} key. Name a directory for a Zarr store instead.",
                version=version,
                state="the key " + MARKER_ENTRY if MARKER_ENTRY in pinned else "no root zarr.json",
                marker=MARKER_ENTRY,
            ),
            version=version,
        )


def export_release_for_product(
    product: Product,
    version: str,
    *,
    output: StorageUri,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
) -> ReleaseExportResult:
    """Copy the objects of pinned release `version` to a new artifact and check it.

    The call reads each object at the version the release pins, so an object deleted or
    overwritten since then exports its released bytes. The artifact is a full zip archive
    when `output` ends in `.zip`, else a plain Zarr store. Like a copied release's
    artifact, it holds the pinned objects, the release record, its inventory and a
    `refs/current.json` naming the release. The call hashes every object as it reads it,
    and checks the artifact against those digests and the documents with the checkers of
    `verify_release_for_product`. It writes nothing to the product, takes no claim and
    records no run, so the release record stays as it is.

    Args:
        product: The open product, from `open_product`.
        version: The pinned release to export.
        output: The artifact to write, `file://` or `s3://`; a `.zip` artifact is local.
            Nothing may exist there. A zip export copies the objects to a sibling
            directory first, so it needs their space twice while it runs.
        report: Receives progress lines.
        warn: Receives each warning line, "Warning: " included.

    Returns:
        The release, the artifact URI, the number of objects it holds and the bytes copied.

    Raises:
        ReleaseNotFoundError: No such release.
        ReleaseNotPinnedError: The release is copied; the error names its artifact.
        ReleaseRefusedError: The storage driver cannot read an object by version, a
            `.zip` output is not local, something exists at `output`, the store overlaps
            the product, the release cannot be zipped, or the artifact differs from the
            bytes read.
        ReleaseVersionUnstorableError: A store artifact cannot hold the record of `version`.
        ArchiveConversionError: The copy or a write failed, or a pinned version is gone
            from the bucket; nothing is left of the artifact.
        ManifestError: The release's inventory or snapshot is missing, or the removal of a
            failed store artifact failed; the message names it.
        ControlPlaneCorruptionError: A record, an inventory or a snapshot is malformed.
    """
    from firecube.core.controlplane.releases import RELEASE_KIND_PINNED, artifact_documents
    from firecube.maintenance.archive import (
        export_store_artifact,
        export_zip_artifact,
        full_marker,
    )

    manager, label, session = product.manager, product.label, product.session
    release = manager.read_release(label, version)
    if release.kind != RELEASE_KIND_PINNED:
        raise ReleaseNotPinnedError(
            Message(
                "Release {version!r} is copied: its artifact {artifact} holds its bytes "
                "already. Only a release that pins object versions is exported.",
                version=release.version,
                artifact=release.artifact,
            ),
            version=release.version,
            kind=release.kind,
            artifact=release.artifact,
        )
    kind = _admit_output(release.version, output, retain_versions=False)
    if ObjectVersions not in session.fs().capabilities():
        raise ReleaseRefusedError(
            Message(
                "The release {version!r} records object versions, and the storage driver "
                "{driver} cannot read an object by version.",
                version=release.version,
                driver=session.driver.driver,
            ),
            version=release.version,
        )
    inventory = manager.read_inventory(label, release.inventory)
    documents = artifact_documents(release, inventory)
    artifact = output.to_str()
    report(f"release {release.version!r} pins its objects in inventory {release.inventory}")
    if kind == "zip":
        _admit_zip_path(release.version, output.path, inventory)
        manifest = manager.read_snapshot(label, release.snapshot).record.manifest
        marker = full_marker(
            version=release.version, inventory=release.inventory, manifest=manifest
        )
        with _as_release_refusal(release.version):
            _size, copied = export_zip_artifact(
                session,
                inventory,
                path=output.path,
                documents=documents,
                marker=marker,
                warn=warn,
            )
    else:
        _admit_artifact(product, version=release.version, kind="store", output=output)
        with _as_release_refusal(release.version):
            _result, copied = export_store_artifact(
                session, inventory, destination=output, documents=documents
            )
    objects = len({item.key for item in copied.objects} | documents.keys())
    copied_bytes = sum(item.size for item in copied.objects)
    report(f"artifact {artifact} holds {objects} objects, checked; {copied_bytes} bytes copied")
    return ReleaseExportResult(
        version=release.version, artifact=artifact, objects=objects, bytes_copied=copied_bytes
    )

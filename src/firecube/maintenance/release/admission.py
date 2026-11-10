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

"""Refuse a release from reads only, before its run writes anything."""

from __future__ import annotations

from typing import TYPE_CHECKING

from firecube.core.controlplane.types import INVENTORY_KIND_S3_VERSIONS, canonical_json_bytes
from firecube.core.errors import ExclusiveMaintenanceRefusedError, Message, Param
from firecube.maintenance.release.errors import (
    _RUN_PREFIX,
    ReleaseConflictError,
    ReleaseRefusedError,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.storage.session import StorageSession
    from firecube.core.storage.uri import StorageUri


def _check_version(version: str, note: str | None) -> None:
    """Refuse a version or note that cannot be stored, before anything is written."""
    from firecube.core.controlplane.releases import release_key

    if note is not None and not isinstance(note, str):
        raise TypeError(f"a release note is a string, not {type(note).__name__}")
    # A lone surrogate cannot be encoded as UTF-8, so neither the record nor the stamp could hold it.
    release_key(version).encode("utf-8")
    canonical_json_bytes({"version": version, "note": note})


def _require_match(manager: ChunkManager, product: str, existing: StoredRelease) -> None:
    """Refuse when the live documents differ from the snapshot the existing record names."""
    verification = manager.verify_release(product, existing.version)
    if verification.matches:
        return
    paths = (*verification.added, *verification.removed, *verification.changed)
    raise ReleaseConflictError(
        f"release {existing.version!r} exists and names snapshot {existing.snapshot}, and "
        f"the store's metadata no longer matches it at {', '.join(paths)}; a version names "
        "one state of the store, so choose another version",
        version=existing.version,
        snapshot=existing.snapshot,
        paths=paths,
    )


def _refuse_mixed_formats(session: StorageSession, product: str, *, version: str) -> None:
    """Refuse a store whose metadata uses both Zarr formats, from reads only.

    Raises:
        ReleaseRefusedError: The store holds v3 and v2 documents; the message names `zarr upgrade`.
    """
    from firecube.core.errors import CommandName
    from firecube.core.zarr.metadata_documents import store_formats

    formats = store_formats(session.fs(), session.product.product_uri)
    if not formats.mixed:
        return
    raise ReleaseRefusedError(
        Message(
            "The product {product} holds both Zarr v3 and v2 metadata, for example {v3_path} "
            "and {v2_path}, and a release would keep both. Finish or re-run the interrupted "
            "{upgrade}; a store that no upgrade wrote keeps one format only, so remove the "
            "documents of the other first.",
            product=product,
            v3_path=formats.v3,
            v2_path=formats.v2,
            upgrade=CommandName(("zarr", "upgrade"), library="upgrade_product"),
        ),
        version=version,
    )


def _admit_archive(version: str, archive: StorageUri | None, archive_full: bool) -> str | None:
    """Return the local path of the release archive, or `None` without one.

    Raises:
        ReleaseRefusedError: `archive_full` is set without `archive`, or `archive` is
            not a `file://` URI.
    """
    if archive is None:
        if archive_full:
            raise ReleaseRefusedError(
                Message(
                    "{archive_full} needs {archive}: it chooses the kind of the archive to write.",
                    archive_full=Param("archive_full"),
                    archive=Param("archive"),
                ),
                version=version,
            )
        return None
    from firecube.maintenance.release.retention import require_local_archive

    return require_local_archive(archive, version=version)


def _recorded_retention(existing: StoredRelease) -> str:
    """Name what the existing record of a version retains, for a refusal."""
    from firecube.maintenance.release.retention import (
        RETENTION_KIND_INVENTORY,
        RETENTION_KIND_ZIP,
    )

    retention = existing.retention
    if retention is None:
        return "nothing"
    kind = retention.get("kind")
    if kind == RETENTION_KIND_ZIP:
        return f"the archive {retention.get('uri')}"
    if kind == INVENTORY_KIND_S3_VERSIONS:
        return "object versions"
    if kind == RETENTION_KIND_INVENTORY:
        return "a digest inventory"
    return f"retention of kind {kind!r}"


def _require_recorded_archive(existing: StoredRelease, archive: StorageUri) -> None:
    """Refuse an archive that the existing record of the version does not retain.

    Raises:
        ReleaseRefusedError: The record retains nothing, another archive, or by other means.
    """
    recorded = None if existing.retention is None else existing.retention.get("uri")
    if recorded == archive.to_str():
        return
    raise ReleaseRefusedError(
        Message(
            "Release {version!r} exists and retains {recorded}, not the archive {archive_uri} "
            "given as {archive}. A record is never rewritten, so choose another version.",
            version=existing.version,
            recorded=_recorded_retention(existing),
            archive_uri=archive.to_str(),
            archive=Param("archive"),
        ),
        version=existing.version,
    )


def _admit_retention(
    version: str, archive: StorageUri | None, retain_versions: bool, inventory: bool
) -> None:
    """Refuse more than one of `archive`, `retain_versions` and `inventory`.

    Raises:
        ReleaseRefusedError: Two are set; a release retains by one means.
    """
    if retain_versions and archive is not None:
        raise ReleaseRefusedError(
            Message(
                "{retain_versions} and {archive} cannot be combined: a release retains its "
                "objects as a zip archive or as bucket versions, not both.",
                retain_versions=Param("retain_versions"),
                archive=Param("archive"),
            ),
            version=version,
        )
    if inventory and (archive is not None or retain_versions):
        raise ReleaseRefusedError(
            Message(
                "{inventory} and {other} cannot be combined: a release retains its objects "
                "as a zip archive, as bucket versions or as a digest inventory, one of them.",
                inventory=Param("inventory"),
                other=Param("archive" if archive is not None else "retain_versions"),
            ),
            version=version,
        )


def _require_recorded_kind(existing: StoredRelease, kind: str, *, asked: str, param: str) -> None:
    """Refuse a retention option for an existing record that retains another kind.

    Raises:
        ReleaseRefusedError: The record retains nothing, or something else than `kind`.
    """
    if existing.retention is not None and existing.retention.get("kind") == kind:
        return
    raise ReleaseRefusedError(
        Message(
            "Release {version!r} exists and retains {recorded}, not {asked} as asked by "
            "{option}. A record is never rewritten, so choose another version.",
            version=existing.version,
            recorded=_recorded_retention(existing),
            asked=asked,
            option=Param(param),
        ),
        version=existing.version,
    )


def _require_recorded_retention(
    existing: StoredRelease,
    *,
    archive: StorageUri | None,
    retain_versions: bool,
    inventory: bool,
) -> None:
    """Refuse a retention option that the existing record of the version does not hold.

    Raises:
        ReleaseRefusedError: The record retains nothing, or by other means than asked.
    """
    from firecube.maintenance.release.retention import RETENTION_KIND_INVENTORY

    if archive is not None:
        _require_recorded_archive(existing, archive)
    if retain_versions:
        _require_recorded_kind(
            existing,
            INVENTORY_KIND_S3_VERSIONS,
            asked="object versions",
            param="retain_versions",
        )
    if inventory:
        _require_recorded_kind(
            existing, RETENTION_KIND_INVENTORY, asked="a digest inventory", param="inventory"
        )


def _refuse_held_maintenance(manager: ChunkManager, product: str) -> None:
    """Refuse, from reads only, what the exclusive maintenance claim of a run would refuse.

    Raises:
        ProductUnderMaintenanceError: Another owner holds the exclusive maintenance claim.
        ExclusiveMaintenanceRefusedError: Other claims, or unfinished or unreadable runs, exist.
    """
    manager.check_exclusive_maintenance(product=product, owner_id=f"{_RUN_PREFIX}dry-run")
    claims = manager.list_claims(product=product)
    runs, unreadable = manager.scan_runs(product=product)
    unfinished = [run for run in runs if not run.is_terminal]
    if not (claims or unfinished or unreadable):
        return
    details: list[str] = []
    if claims:
        named = ", ".join(f"{claim.domain} (owner={claim.owner_id})" for claim in claims)
        details.append(f"active write claim(s) exist: {named}")
    if unfinished or unreadable:
        named = ", ".join(
            [f"{run.run_id} (status={run.status})" for run in unfinished]
            + [f"{run_id} (unreadable: {error})" for run_id, error in unreadable]
        )
        details.append(f"non-terminal or unreadable run(s) exist: {named}")
    raise ExclusiveMaintenanceRefusedError(
        f"A release of product {product} would be refused its exclusive maintenance claim: "
        + "; ".join(details),
        product=product,
        claims=[claim.domain for claim in claims],
        runs=[run.run_id for run in unfinished] + [run_id for run_id, _error in unreadable],
    )

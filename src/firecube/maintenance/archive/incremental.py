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

"""Scope a zip archive against a base inventory, and find the archive a base recorded.

`_backup_scope` picks the keys a full or incremental zip archive holds and the keys it
deletes. `_resolve_base` reads the base that `since` names, a release or a snapshot, and
the recorded archive of its inventory, the predecessor of the incremental archive.
Each archive that `create_archive` scopes itself journals its record in its run, so a
later incremental archive finds it. Archive files are local ZIP files, read directly.
"""

from __future__ import annotations

import json
import os
import zipfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

from firecube.core.archive.zip.marker import (
    MARKER_ENTRY,
    MODE_FULL,
    MODE_INCREMENTAL,
    deleted_key_problem,
)
from firecube.core.controlplane._run_state import RunState, describe_damage
from firecube.core.controlplane.types import canonical_json_bytes
from firecube.core.errors import (
    CommandName,
    ControlPlaneCorruptionError,
    ManifestError,
    Message,
    Param,
)
from firecube.core.storage.uri import StorageUri
from firecube.maintenance.archive.errors import ArchiveRefusedError

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.controlplane.types import Inventory

ARCHIVE_RUN_PREFIX: Final = "archive-create-"
"""The prefix of every archive create run id."""

# The kind of the run journal that records an archive create's scope.
_JOURNAL_KIND: Final = "archive-create"
_SNAPSHOT_TRIGGER: Final = "archive-create"
# The Zarr v3 and v2 metadata documents; an incremental backup holds each one whatever its digest.
_METADATA_DOCUMENTS: Final = frozenset({"zarr.json", ".zgroup", ".zarray", ".zattrs", ".zmetadata"})
# How a refusal names the full archive that a missing or unusable base calls for.
_FULL_ARCHIVE: Final = Message(
    "{archive_create} without {since}",
    archive_create=CommandName(("archive", "create"), library="create_archive"),
    since=Param("since"),
)


@dataclass(frozen=True)
class _RecordedArchive:
    """A zip archive whose record names the base inventory: the predecessor of an incremental.

    Attributes:
        uri: The `file://` URI of the archive.
        digest: The `sha256:<hex>` digest of the archive file.
        version: The version its marker names.
        chain_length: The number of backups its chain restore reads, itself included.
    """

    uri: str
    digest: str
    version: str
    chain_length: int


@dataclass(frozen=True)
class _ArchiveBase:
    """The base an incremental archive is scoped against, and its predecessor.

    Attributes:
        since: The release version or snapshot id the caller named.
        name: The base as a message names it, `release '<version>'` or `snapshot <id>`.
        inventory_id: The id of the base's digest inventory.
        inventory: The base's digest inventory.
        predecessor: The recorded archive of that inventory.
    """

    since: str
    name: str
    inventory_id: str
    inventory: Inventory
    predecessor: _RecordedArchive


@dataclass(frozen=True)
class _Scope:
    """The snapshot and inventory an archive create took, and what its archive holds.

    Attributes:
        snapshot: The id of the snapshot taken before the inventory.
        inventory: The id of the digest inventory.
        keys: The product keys a zip archive holds, or `None` for a tensogram archive.
        digests: The inventory's digest of each key, or `None` for a tensogram archive.
        marker: The marker of a zip archive, or `None` for a tensogram archive.
        predecessor: The archive an incremental zip archive chains to, or `None`.
    """

    snapshot: str
    inventory: str
    keys: list[str] | None = None
    digests: Mapping[str, str] | None = None
    marker: Mapping[str, Any] | None = None
    predecessor: _RecordedArchive | None = None

    @property
    def chain_length(self) -> int | None:
        """The number of backups a chain restore of a zip archive reads, or `None`."""
        if self.marker is None:
            return None
        return 1 if self.predecessor is None else self.predecessor.chain_length + 1

    def meta(self) -> dict[str, Any]:
        """Return the fields the run's scope meta records."""
        return {
            "snapshot": self.snapshot,
            "inventory": self.inventory,
            "mode": None if self.marker is None else self.marker["mode"],
            "chain_length": self.chain_length,
            "predecessor": None if self.predecessor is None else self.predecessor.uri,
        }

    def journal(self, *, archive: str, digest: str) -> bytes | None:
        """Return the run journal a later incremental archive reads, or `None` for a tensogram."""
        if self.marker is None or self.chain_length is None:
            return None
        return _journal_bytes(
            snapshot=self.snapshot,
            inventory=self.inventory,
            archive=archive,
            digest=digest,
            version=self.marker["version"],
            mode=self.marker["mode"],
            chain_length=self.chain_length,
            predecessor=None if self.predecessor is None else self.predecessor.uri,
        )


def _take_scope(
    manager: ChunkManager,
    product: str,
    *,
    run_id: str,
    holder_run_id: str | None,
    archive_format: str,
    base: _ArchiveBase | None,
) -> _Scope:
    """Take a snapshot, then a digest inventory, and scope a zip archive against `base`.

    The snapshot is coherent under a holder's exclusive claim, otherwise an observation.
    The inventory follows it, as a release's does, so it lists the snapshot's own files
    and the zip archive can hold exactly its bytes. A zip archive holds the inventory's
    keys, or with `base` the keys new or changed since its inventory plus every metadata
    document. Its marker names `run_id` as its version. A refusal writes no inventory.

    Raises:
        ManifestError: The snapshot or the inventory is refused.
        ArchiveRefusedError: The product has no `zarr.json`, or the incremental archive
            would delete a key a backup chain restore refuses.
    """
    record = manager.take_snapshot(
        product,
        run_id=holder_run_id,
        trigger=_SNAPSHOT_TRIGGER,
        consistency="observation" if holder_run_id is None else "coherent",
    )
    inventory = manager.take_digest_inventory(product)
    if archive_format != "zip":
        inventory_id = manager.write_inventory(product, inventory)
        return _Scope(snapshot=record.snapshot_id, inventory=inventory_id)
    digests = {item.key: str(item.digest) for item in inventory.objects}
    keys, deleted_keys = _backup_scope(
        product,
        digests,
        None if base is None else base.inventory,
        base_name="" if base is None else base.name,
        full=_FULL_ARCHIVE,
    )
    inventory_id = manager.write_inventory(product, inventory)
    predecessor = None if base is None else base.predecessor
    marker: dict[str, Any] = {
        "version": run_id,
        "mode": MODE_FULL if predecessor is None else MODE_INCREMENTAL,
        "previous_release": None if predecessor is None else predecessor.version,
        "previous_backup_uri": None if predecessor is None else predecessor.uri,
        "previous_backup_digest": None if predecessor is None else predecessor.digest,
        "inventory": inventory_id,
        "metadata_manifest": record.manifest,
        "deleted_keys": deleted_keys,
    }
    return _Scope(
        snapshot=record.snapshot_id,
        inventory=inventory_id,
        keys=keys,
        digests=digests,
        marker=marker,
        predecessor=predecessor,
    )


def _is_metadata_document(key: str) -> bool:
    return key.rpartition("/")[2] in _METADATA_DOCUMENTS


def _chain_length(previous: Mapping[str, Any] | None, name: str) -> int:
    length = None if previous is None else previous.get("chain_length")
    if isinstance(length, bool) or not isinstance(length, int) or length < 1:
        raise ControlPlaneCorruptionError(f"the record of {name} has no valid chain_length")
    return length


def _require_inventory_bytes(
    archive_path: str, digests: Mapping[str, str], keys: list[str]
) -> None:
    """Refuse an archive whose entries are not exactly `keys` with the inventory's digests.

    Raises:
        ArchiveRefusedError: An entry is missing, extra, or holds other bytes than the
            inventory recorded; the archive file is kept.
    """
    # Call-time import: no zip archive module loads when this module does.
    from firecube.core.archive.zip.backup_chain import _stream_digest

    def refuse(key: str) -> ArchiveRefusedError:
        return ArchiveRefusedError(
            Message(
                "The archive {archive_path} does not hold {key!r} as its inventory recorded "
                "it: the product changed while the archive was written. Stop every writer, "
                "remove the archive and run again.",
                archive_path=archive_path,
                key=key,
            )
        )

    with zipfile.ZipFile(archive_path) as zf:
        names = sorted(name for name in zf.namelist() if name != MARKER_ENTRY)
        if names != keys:
            differing = sorted(set(names).symmetric_difference(keys))
            raise refuse(differing[0] if differing else MARKER_ENTRY)
        for name in names:
            with zf.open(name) as entry:
                digest = _stream_digest(entry)
            if digest != digests[name]:
                raise refuse(name)


def _refuse_unrestorable_deletes(deleted_keys: list[str], base: str, *, full: object) -> None:
    """Refuse an incremental backup whose marker lists a deleted key a restore refuses.

    Raises:
        ArchiveRefusedError: A deleted key fails the restore's admission; nothing is archived.
    """
    refused = [(key, problem) for key in deleted_keys if (problem := deleted_key_problem(key))]
    if not refused:
        return
    key, problem = refused[0]
    raise ArchiveRefusedError(
        Message(
            "The key {key!r} was deleted since {base} and {problem}, so "
            "it cannot be restored from a backup chain and no incremental backup lists it. "
            "Deleted keys refused: {count}. Write a full backup with {full} instead.",
            key=key,
            base=base,
            problem=problem,
            count=len(refused),
            full=full,
        )
    )


def _backup_scope(
    product: str,
    digests: Mapping[str, str],
    base: Inventory | None,
    *,
    base_name: str,
    full: object,
) -> tuple[list[str], list[str]]:
    """Return the keys to archive and the deleted keys, against the base inventory.

    A `None` base gives a full backup. `base_name` and `full` word the refusal.

    Raises:
        ArchiveRefusedError: The product has no `zarr.json`, or an incremental backup
            would delete a key a backup chain restore refuses.
    """
    if "zarr.json" not in digests:
        raise ArchiveRefusedError(
            Message(
                "The product {product} has no Zarr v3 root document zarr.json, so it "
                "cannot be retained in a zip archive.",
                product=product,
            )
        )
    if base is None:
        return sorted(digests), []
    previous_digests = {item.key: item.digest for item in base.objects}
    keys = sorted(
        key
        for key, digest in digests.items()
        if previous_digests.get(key) != digest or _is_metadata_document(key)
    )
    deleted_keys = sorted(set(previous_digests).difference(digests))
    _refuse_unrestorable_deletes(deleted_keys, base_name, full=full)
    return keys, deleted_keys


def _journal_bytes(
    *,
    snapshot: str,
    inventory: str,
    archive: str,
    digest: str,
    version: str,
    mode: str,
    chain_length: int,
    predecessor: str | None,
) -> bytes:
    """Return the run journal that records an archive create's scope, as canonical JSON."""
    return canonical_json_bytes(
        {
            "kind": _JOURNAL_KIND,
            "snapshot": snapshot,
            "inventory": inventory,
            "archive": archive,
            "digest": digest,
            "version": version,
            "mode": mode,
            "chain_length": chain_length,
            "predecessor": predecessor,
        }
    )


def _text(record: Mapping[str, Any], name: str, owner: str) -> str:
    value = record.get(name)
    if not isinstance(value, str) or not value:
        raise ControlPlaneCorruptionError(f"the record of {owner} has no {name}")
    return value


def _unreadable_archive_runs(product: str, runs: Iterable[tuple[str, str]]) -> ArchiveRefusedError:
    """Return the refusal that names each `(run_id, why)` archive run whose record cannot be read."""
    return ArchiveRefusedError(
        Message(
            "The records of archive runs of product {product} cannot be read: {runs}.",
            product=product,
            runs=", ".join(f"{run_id} ({why})" for run_id, why in sorted(runs)),
        )
    )


def _archive_journal(run_id: str, data: bytes | None) -> dict[str, Any] | None:
    """Parse the journal of archive run `run_id`; `None` bytes give `None`.

    Raises:
        ControlPlaneCorruptionError: The journal does not parse or is not an archive record.
    """
    if data is None:
        return None
    try:
        payload = json.loads(data)
    except ValueError as exc:
        raise ControlPlaneCorruptionError(
            f"the journal of archive run {run_id} does not parse: {exc}"
        ) from exc
    if not isinstance(payload, dict) or payload.get("kind") != _JOURNAL_KIND:
        raise ControlPlaneCorruptionError(
            f"the journal of archive run {run_id} is not an archive record"
        )
    return payload


def _journaled_archives(manager: ChunkManager, product: str) -> list[tuple[str, dict[str, Any]]]:
    """Return the journal of each completed archive create run that journaled its scope.

    Raises:
        ArchiveRefusedError: The run record of a journaled run cannot be read or is damaged.
        ControlPlaneCorruptionError: A journal does not parse or is not an archive record.
    """
    runs, unreadable = manager._scan_runs(product=product)
    journaled = manager._list_run_journals(product, prefix=ARCHIVE_RUN_PREFIX)
    ids = set(journaled)
    broken = [item for item in unreadable if item[0] in ids]
    broken += [
        (run.run_id, describe_damage(run.error))
        for run in runs
        if run.is_damaged and run.run_id in ids
    ]
    if broken:
        raise _unreadable_archive_runs(product, broken)
    complete = {run.run_id for run in runs if run.status == RunState.COMPLETE}
    journals: list[tuple[str, dict[str, Any]]] = []
    for run_id in journaled:
        data = (
            manager.find_run_journal(product=product, run_id=run_id) if run_id in complete else None
        )
        payload = _archive_journal(run_id, data)
        if payload is not None:
            journals.append((run_id, payload))
    return journals


def _journaled_archive(
    manager: ChunkManager, product: str, inventory_id: str
) -> tuple[str, _RecordedArchive] | None:
    """Return the owner and the archive a completed archive create run journaled for `inventory_id`.

    Returns `None` when no such run journaled one.

    Raises:
        ArchiveRefusedError: The run record of a journaled run cannot be read or is damaged.
        ControlPlaneCorruptionError: A journal does not parse, is not an archive record or
            lacks a field, or two archive runs name the inventory.
    """
    from firecube.core.controlplane.manager import (
        JournaledRunsUnreadableError,
        RunJournalUnreadableError,
    )

    try:
        run_id = manager.owner_of_inventory(product=product, inventory_id=inventory_id)
    except JournaledRunsUnreadableError as exc:
        raise _unreadable_archive_runs(product, exc.runs) from None
    except RunJournalUnreadableError as exc:
        raise ControlPlaneCorruptionError(exc.args[0]) from exc.__cause__
    if run_id is None:
        return None
    owner = f"archive run {run_id}"
    journal = _archive_journal(run_id, manager.find_run_journal(product=product, run_id=run_id))
    if journal is None:
        raise ControlPlaneCorruptionError(f"the journal of {owner} is missing")
    recorded = _RecordedArchive(
        uri=_text(journal, "archive", owner),
        digest=_text(journal, "digest", owner),
        version=_text(journal, "version", owner),
        chain_length=_chain_length(journal, owner),
    )
    return owner, recorded


def _is_zip_release(release: StoredRelease) -> bool:
    """Return whether a release is copied to a zip artifact."""
    from firecube.core.controlplane.releases import RELEASE_KIND_COPIED

    artifact = release.artifact
    return release.kind == RELEASE_KIND_COPIED and artifact is not None and _is_zip_uri(artifact)


def _is_zip_uri(uri: str) -> bool:
    return uri.rstrip("/").lower().endswith(".zip")


def _release_archive(
    manager: ChunkManager, product: str, release: StoredRelease
) -> _RecordedArchive:
    """Return the zip artifact of a copied release, after checking it against its inventory.

    The digest is the artifact file's digest now; a full artifact starts its own chain.

    Raises:
        ArchiveRefusedError: The artifact is not a local file, is missing, or differs from
            its inventory and the documents its release adds.
        ManifestError: The release's inventory is missing.
        ControlPlaneCorruptionError: The inventory does not match its id.
    """
    import zipfile

    from firecube.core.archive.zip.backup_chain import _file_digest
    from firecube.core.controlplane.releases import artifact_documents
    from firecube.maintenance.archive.artifact import check_zip_artifact, full_marker

    uri = str(release.artifact)
    try:
        parsed = StorageUri.parse(uri)
    except ValueError:
        parsed = None
    if parsed is None or parsed.protocol != "file":
        raise ArchiveRefusedError(
            Message(
                "The artifact {artifact} of release {version!r} is not a local file:// URI, so "
                "a backup chain restore cannot read it. Write a full archive with {full}.",
                artifact=uri,
                version=release.version,
                full=_FULL_ARCHIVE,
            )
        )
    inventory = manager.read_inventory(product, release.inventory)
    manifest = manager.read_snapshot(product, release.snapshot).record.manifest
    marker = full_marker(version=release.version, inventory=release.inventory, manifest=manifest)
    try:
        check = check_zip_artifact(
            parsed.path, inventory, artifact_documents(release, inventory), marker=marker
        )
        digest = _file_digest(Path(parsed.path))
    except (OSError, zipfile.BadZipFile) as exc:
        raise ArchiveRefusedError(
            Message(
                "The artifact {artifact} of release {version!r} cannot be read: {error}. "
                "Write a full archive with {full}.",
                artifact=uri,
                version=release.version,
                error=str(exc),
                full=_FULL_ARCHIVE,
            )
        ) from exc
    if not check.holds:
        keys = (*check.lost, *check.changed, *check.added)
        raise ArchiveRefusedError(
            Message(
                "The artifact {artifact} of release {version!r} differs from its inventory, "
                "first at {key!r}, so no incremental archive chains to it. Write a full "
                "archive with {full}.",
                artifact=uri,
                version=release.version,
                key=keys[0],
                full=_FULL_ARCHIVE,
            )
        )
    return _RecordedArchive(uri=uri, digest=digest, version=release.version, chain_length=1)


def _recorded_archive(
    manager: ChunkManager, product: str, inventory_id: str, release: StoredRelease | None
) -> _RecordedArchive | None:
    """Return the zip archive whose record names `inventory_id`, or `None`.

    A release copied to a zip artifact names its own. Otherwise an archive create run
    journal, or another release's zip artifact, names it.

    Raises:
        ControlPlaneCorruptionError: A record is malformed, or two archives name the inventory.
        ArchiveRefusedError: A release's zip artifact fails its check, or the run record of a
            journaled archive run cannot be read.
    """
    if release is not None and _is_zip_release(release):
        return _release_archive(manager, product, release)
    journaled = _journaled_archive(manager, product, inventory_id)
    found: list[tuple[str, _RecordedArchive]] = [] if journaled is None else [journaled]
    found.extend(
        (f"release {stored.version!r}", _release_archive(manager, product, stored))
        for stored in manager.list_releases(product)
        if _is_zip_release(stored) and stored.inventory == inventory_id
    )
    if len(found) > 1:
        owners = ", ".join(owner for owner, _recorded in found)
        raise ControlPlaneCorruptionError(
            f"{owners} each record an archive of the inventory {inventory_id}"
        )
    return found[0][1] if found else None


def _base_inventory_id(
    manager: ChunkManager, product: str, since: str
) -> tuple[str, str, StoredRelease | None]:
    """Return the name, the inventory id and the release of the base `since` names.

    A release version is read first, then a snapshot id. A snapshot's inventory is the
    one its record names, else the one the archive run that took it recorded.

    Raises:
        ArchiveRefusedError: `since` names neither, or its base has no digest inventory, or
            the run record of a journaled archive run cannot be read.
        ControlPlaneCorruptionError: A release or snapshot record, or a journal, is malformed.
    """
    from firecube.core.controlplane.releases import RELEASE_KIND_COPIED

    release = manager.find_release(product, since)
    if release is not None:
        if release.kind != RELEASE_KIND_COPIED:
            raise ArchiveRefusedError(
                Message(
                    "Release {since!r} pins object versions and records no digest inventory, "
                    "so it cannot be the base of an incremental archive. Write a full archive "
                    "with {full}.",
                    since=since,
                    full=_FULL_ARCHIVE,
                )
            )
        return f"release {since!r}", release.inventory, release
    try:
        record = manager.read_snapshot(product, since).record
    except ControlPlaneCorruptionError:
        raise
    except ManifestError:
        raise ArchiveRefusedError(
            Message(
                "{since!r} names no release and no snapshot of product {product}. Name a "
                "release version or a snapshot id.",
                since=since,
                product=product,
            )
        ) from None
    name = f"snapshot {record.snapshot_id}"
    if record.inventory is not None:
        return name, record.inventory, None
    recorded = [
        _text(journal, "inventory", f"archive run {run_id}")
        for run_id, journal in _journaled_archives(manager, product)
        if journal.get("snapshot") == record.snapshot_id
    ]
    if len(recorded) > 1:
        raise ControlPlaneCorruptionError(
            f"archive runs each record an inventory of the snapshot {record.snapshot_id}"
        )
    if not recorded:
        raise ArchiveRefusedError(
            Message(
                "Snapshot {snapshot} has no digest inventory and no archive recorded one with "
                "it, so it cannot be the base of an incremental archive. Write a full "
                "archive with {full}; its run records a snapshot and an inventory.",
                snapshot=record.snapshot_id,
                full=_FULL_ARCHIVE,
            )
        )
    return name, recorded[0], None


def _resolve_base(
    manager: ChunkManager, product: str, since: str, *, archive_path: str
) -> _ArchiveBase:
    """Return the base `since` names, with its inventory and its recorded archive; read only.

    Raises:
        ArchiveRefusedError: Something exists at `archive_path`, `since` names no release
            and no snapshot, its base has no digest inventory, no archive records that
            inventory, the recorded archive is not a local file, or `archive_path` is the
            recorded archive itself.
        ControlPlaneCorruptionError: A record or the inventory is malformed.
        ManifestError: The base inventory is missing.
    """
    if os.path.lexists(archive_path):
        # Overwrite would let the new archive replace an archive of its own chain.
        raise ArchiveRefusedError(
            Message(
                "Something exists at {archive_path}, the path given as {archive}. An "
                "incremental archive never reuses or overwrites a file, even with "
                "{overwrite}: remove it or pick another path, then run again.",
                archive_path=archive_path,
                archive=Param("archive"),
                overwrite=Param("overwrite"),
            )
        )
    name, inventory_id, release = _base_inventory_id(manager, product, since)
    predecessor = _recorded_archive(manager, product, inventory_id, release)
    if predecessor is None:
        raise ArchiveRefusedError(
            Message(
                "No archive records the inventory {inventory} of {base}, so an incremental "
                "archive has no predecessor. Write a full archive with {full} first.",
                inventory=inventory_id,
                base=name,
                full=_FULL_ARCHIVE,
            )
        )
    try:
        parsed = StorageUri.parse(predecessor.uri)
    except ValueError:
        parsed = None
    if parsed is None or parsed.protocol != "file":
        raise ArchiveRefusedError(
            Message(
                "The archive {predecessor} recorded for {base} is not a local file:// URI, so "
                "a backup chain restore cannot read it. Write a full archive with {full}.",
                predecessor=predecessor.uri,
                base=name,
                full=_FULL_ARCHIVE,
            )
        )
    if os.path.realpath(archive_path) == os.path.realpath(Path(parsed.path)):
        raise ArchiveRefusedError(
            Message(
                "The archive path {archive_path} is the predecessor of {base}; an incremental "
                "archive never replaces its own predecessor. Pick another path.",
                archive_path=archive_path,
                base=name,
            )
        )
    return _ArchiveBase(
        since=since,
        name=name,
        inventory_id=inventory_id,
        inventory=manager.read_inventory(product, inventory_id),
        predecessor=predecessor,
    )

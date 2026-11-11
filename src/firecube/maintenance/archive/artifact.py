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

"""Write and check the artifact of a release: a full zip archive or a plain Zarr store.

An artifact holds the objects of a digest inventory and the documents its release adds
beyond them, each by key. A document replaces the inventory's object of its key. The
writers check the artifact before they return, and remove what they wrote when the check
or a write fails. The checkers compare an artifact with what it must hold and write nothing.
The export writers copy a pinned release's objects at their versions, hashing what they
read, and check the artifact against those digests.
"""

from __future__ import annotations

import contextlib
import errno
import hashlib
import os
import uuid
import zipfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast

from firecube.core.controlplane.types import INVENTORY_KIND_DIGEST, Inventory, InventoryObject
from firecube.core.errors import ManifestError, Message
from firecube.maintenance.archive.errors import (
    ArchiveConversionError,
    ArchiveRefusedError,
    _error_text,
)

if TYPE_CHECKING:
    from firecube.core.archive.store import StoreCopyResult
    from firecube.core.product.open import Product
    from firecube.core.storage.session import StorageSession
    from firecube.core.storage.uri import StorageUri

_STAGING_SUFFIX: Final = "release-partial"
"""The name part of the sibling file a zip artifact is written to before it is published."""
_EXPORT_STAGING_SUFFIX: Final = "export-partial"
"""The name part of the sibling directory a zip export copies the pinned objects to first."""
_DIRECTORY_KEPT: Final = frozenset({errno.ENOTEMPTY, errno.EEXIST})
"""The `rmdir` errors that mean an entry keeps the directory."""


@dataclass(frozen=True)
class ArtifactCheck:
    """How an artifact differs from the objects it must hold.

    Attributes:
        lost: The keys it must hold and lacks, sorted.
        changed: The keys it holds with other bytes, sorted.
        added: The keys the artifact holds beyond them, sorted.
        checked: The number of keys it must hold.
        marker: Why a zip artifact's marker is not the one full marker of its release, or
            `None` when it is or the artifact is a store. A bad marker counts as changed.
    """

    lost: tuple[str, ...]
    changed: tuple[str, ...]
    added: tuple[str, ...]
    checked: int
    marker: str | None = None

    @property
    def holds(self) -> bool:
        """Whether the artifact holds exactly the objects it must hold."""
        return not (self.lost or self.changed or self.added or self.marker)


def full_marker(*, version: str, inventory: str, manifest: str) -> dict[str, Any]:
    """Return the marker of a release's full zip artifact, as a backup chain restore reads it."""
    from firecube.core.archive.zip.marker import MODE_FULL

    return {
        "version": version,
        "mode": MODE_FULL,
        "previous_release": None,
        "previous_backup_uri": None,
        "previous_backup_digest": None,
        "inventory": inventory,
        "metadata_manifest": manifest,
        "deleted_keys": [],
    }


def _marker_problem(path: str, count: int, marker: Mapping[str, Any]) -> str | None:
    """Return why the zip's marker is not exactly `marker`, checked as a restore checks it."""
    from firecube.core.archive.zip.backup_chain import BackupChainError, admit_marker
    from firecube.core.archive.zip.marker import MARKER_ENTRY

    if count != 1:
        return f"it holds {count} {MARKER_ENTRY} entries, not one"
    try:
        found = admit_marker(path)
    except BackupChainError as exc:
        return str(exc.reason)
    if found is None:
        return f"it holds no {MARKER_ENTRY} entry"
    differing = sorted(key for key in {*found, *marker} if found.get(key) != marker.get(key))
    if differing:
        return f"its marker differs from the release's at {', '.join(differing)}"
    return None


def _digest(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def expected_inventory(inventory: Inventory, documents: Mapping[str, bytes]) -> Inventory:
    """Return the digest inventory of the objects an artifact holds: `inventory` with `documents`.

    Raises:
        ValueError: `inventory` is not a digest inventory.
    """
    if inventory.kind != INVENTORY_KIND_DIGEST:
        raise ValueError(f"an artifact holds a digest inventory, not a {inventory.kind!r} one")
    objects = {item.key: item for item in inventory.objects if item.key not in documents}
    for key, data in documents.items():
        objects[key] = InventoryObject(key=key, size=len(data), digest=_digest(data))
    return Inventory(kind=INVENTORY_KIND_DIGEST, objects=tuple(objects[k] for k in sorted(objects)))


def _copied_inventory(inventory: Inventory, documents: Mapping[str, bytes]) -> Inventory:
    """Return `inventory` without the keys `documents` replace: the objects copied from the source."""
    kept = tuple(item for item in inventory.objects if item.key not in documents)
    return Inventory(kind=inventory.kind, objects=kept)


def check_zip_artifact(
    path: str,
    inventory: Inventory,
    documents: Mapping[str, bytes],
    *,
    marker: Mapping[str, Any],
) -> ArtifactCheck:
    """Hash every entry of a zip artifact and compare the entries with what it must hold.

    The archive must hold exactly one marker entry, valid as a backup chain restore checks
    it and equal to `marker`. Directory entries are not compared. A key held twice
    counts as changed.

    Raises:
        ValueError: `inventory` is not a digest inventory.
        zipfile.BadZipFile: The file is not a zip archive, or an entry fails its CRC.
        OSError: The file cannot be read.
    """
    from firecube.core.archive.zip.backup_chain import _stream_digest
    from firecube.core.archive.zip.marker import MARKER_ENTRY

    expected = {
        item.key: (item.size, item.digest)
        for item in expected_inventory(inventory, documents).objects
    }
    found: dict[str, tuple[int, str | None]] = {}
    repeated: set[str] = set()
    markers = 0
    with zipfile.ZipFile(path) as zf:
        for info in zf.infolist():
            if info.filename == MARKER_ENTRY:
                markers += 1
                continue
            if info.is_dir():
                continue
            with zf.open(info) as entry:
                digest = _stream_digest(entry)
            if info.filename in found:
                repeated.add(info.filename)
            found[info.filename] = (info.file_size, digest)
    changed = {key for key in expected.keys() & found.keys() if expected[key] != found[key]}
    problem = _marker_problem(path, markers, marker)
    if problem is not None:
        changed.add(MARKER_ENTRY)
    return ArtifactCheck(
        lost=tuple(sorted(expected.keys() - found.keys())),
        changed=tuple(sorted(changed | (repeated & expected.keys()))),
        added=tuple(sorted(found.keys() - expected.keys())),
        checked=len(expected),
        marker=problem,
    )


def check_store_artifact(
    session: StorageSession, inventory: Inventory, documents: Mapping[str, bytes]
) -> ArtifactCheck:
    """Hash every key a store artifact must hold, below the session's root, and compare them.

    The listing is unfiltered, so a hidden temporary or guard name is an added key too.

    Raises:
        ValueError: `inventory` is not a digest inventory.
        OSError: A read or the listing failed.
    """
    from firecube.core.archive.store import check_store, unexpected_keys

    expected = expected_inventory(inventory, documents)
    differences = check_store(session, expected)
    return ArtifactCheck(
        lost=tuple(sorted(d.key for d in differences if d.found_size is None)),
        changed=tuple(sorted(d.key for d in differences if d.found_size is not None)),
        added=unexpected_keys(session, expected),
        checked=len(expected.objects),
    )


def _refusal(artifact: str, check: ArtifactCheck) -> ArchiveRefusedError:
    keys = (*check.lost, *check.changed, *check.added)
    return ArchiveRefusedError(
        Message(
            "The artifact {artifact} does not hold what its inventory records, first at "
            "{key!r}: {lost} lost, {changed} changed, {added} added.{detail} The product "
            "changed while the artifact was written, or another writer wrote to it. Stop "
            "every writer and run again.",
            artifact=artifact,
            key=keys[0],
            lost=len(check.lost),
            changed=len(check.changed),
            added=len(check.added),
            detail="" if check.marker is None else f" The marker: {check.marker}.",
        )
    )


def admit_zip_artifact(product: Product, path: str) -> None:
    """Refuse a zip artifact path as the zip writer refuses it first; read only.

    Raises:
        ArchiveRefusedError: Something exists at `path`, `path` is remote or inside the
            product, or the product has no root `zarr.json`.
    """
    from firecube.maintenance.archive.create_paths import _admit_create_paths

    try:
        _admit_create_paths(product, archive_path=path, archive_format="zip", overwrite=False)
    except (FileExistsError, ValueError) as exc:
        raise ArchiveRefusedError(_error_text(exc)) from exc
    if os.path.lexists(path):
        raise ArchiveRefusedError(
            Message("Something exists at {path}; an artifact never replaces a file.", path=path)
        )


def write_zip_artifact(
    source: StorageSession,
    inventory: Inventory,
    *,
    path: str,
    documents: Mapping[str, bytes],
    marker: Mapping[str, Any],
) -> int:
    """Write a full zip artifact at `path`, check it, and publish it; return its size in bytes.

    The zip writer copies the inventory's objects from the session's store into a sibling
    file, the documents are appended, every entry is hashed and compared, and only then
    is the file linked to `path`. Entries are stored, not compressed. The writer reads
    each object whole, so memory use follows the largest object.

    Raises:
        ArchiveRefusedError: The written entries differ from the inventory and documents;
            nothing is left at `path`.
        ArchiveConversionError: The zip writer refuses the product or `path`, or a write
            fails, or something appeared at `path`; nothing is left at `path`.
    """
    from firecube.core.archive.zip.archive import zarr_to_zip

    copied = [item.key for item in _copied_inventory(inventory, documents).objects]
    staging = f"{path}.{uuid.uuid4().hex}.{_STAGING_SUFFIX}"
    try:
        try:
            zarr_to_zip(source, staging, keys=copied, marker=marker)
            with zipfile.ZipFile(staging, "a", compression=zipfile.ZIP_STORED) as zf:
                for key in sorted(documents):
                    zf.writestr(key, documents[key])
            check = check_zip_artifact(staging, inventory, documents, marker=marker)
        except (FileExistsError, ValueError, RuntimeError, OSError, zipfile.BadZipFile) as exc:
            raise ArchiveConversionError(_error_text(exc), archive=path) from exc
        if not check.holds:
            raise _refusal(path, check)
        try:
            # A hard link publishes the checked file whole and never replaces one that appeared.
            os.link(staging, path)
        except OSError as exc:
            raise ArchiveConversionError(_error_text(exc), archive=path) from exc
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(staging)
    return os.stat(path).st_size


def admit_store_artifact(product: Product, destination: StorageUri) -> None:
    """Refuse a store artifact destination as the store copy refuses it first; read only.

    Raises:
        ArchiveRefusedError: The destination is neither `file` nor `s3`, overlaps the
            product, or holds an object.
    """
    from firecube.core.archive.store.write import (
        _refuse_non_empty,
        _refuse_overlap,
        _refuse_protocol,
    )
    from firecube.core.storage.transfer import session_for_uri

    target = session_for_uri(destination, product.session.driver, format="zarr")
    try:
        _refuse_protocol(destination)
        _refuse_overlap(product.identity.product_uri, destination)
        _refuse_non_empty(target, destination)
    except (ValueError, FileExistsError) as exc:
        raise ArchiveRefusedError(_error_text(exc)) from exc


def write_store_artifact(
    product: Product,
    inventory: Inventory,
    *,
    destination: StorageUri,
    documents: Mapping[str, bytes],
) -> StoreCopyResult:
    """Copy the inventory's objects to an empty store, add the documents, and check it.

    The store copy writes and checks the objects first. The documents follow in key
    order, and every key the artifact must hold is hashed again. A failure removes
    every object the call wrote; directories it created may stay.

    Raises:
        ArchiveConversionError: The store copy refuses or fails, or a document write fails.
        ArchiveRefusedError: The artifact differs from the inventory and documents.
        ManifestError: The removal of a failed artifact failed; the message names it.
    """
    from firecube.core.storage.transfer import session_for_uri
    from firecube.maintenance.archive.store import copy_product_store

    copied = _copied_inventory(inventory, documents)
    result = copy_product_store(product, copied, destination=destination)
    target = session_for_uri(destination, product.session.driver, format="zarr")
    _finish_store_artifact(target, inventory, documents)
    return result


def _finish_store_artifact(
    target: StorageSession, inventory: Inventory, documents: Mapping[str, bytes]
) -> None:
    """Add the documents to a copied store artifact and check it; remove what it wrote on a failure.

    Each document is written create-only, in key order. On a failure the call deletes
    the copied payload keys and each document whose create-only write returned. It never
    deletes a document it did not attempt, or one that already existed. A document whose
    write failed otherwise may have committed, and may belong to another writer: it is
    kept, and the error names it when it exists.

    Raises:
        ArchiveConversionError: A document exists already, or a document write or a read fails.
        ArchiveRefusedError: The artifact differs from the inventory and documents.
        ManifestError: A removal failed, or a document of uncertain owner is kept; the
            message names them.
    """
    destination = target.product.product_uri
    created: list[str] = []
    uncertain: list[str] = []
    try:
        try:
            for key in sorted(documents, key=_document_order):
                try:
                    _create_document(target, destination.join(key), documents[key])
                except FileExistsError:
                    raise
                except BaseException:
                    uncertain.append(key)
                    raise
                created.append(key)
            check = check_store_artifact(target, inventory, documents)
        except FileExistsError as exc:
            raise ArchiveConversionError(
                Message(
                    "Another writer created {uri} in the artifact {destination} while it was "
                    "written; that object is kept.",
                    uri=str(exc),
                    destination=destination.to_str(),
                ),
                archive=destination.to_str(),
            ) from exc
        except (ValueError, OSError) as exc:
            raise ArchiveConversionError(_error_text(exc), archive=destination.to_str()) from exc
        if not check.holds:
            raise _refusal(destination.to_str(), check)
    except BaseException as exc:
        payload = [item.key for item in _copied_inventory(inventory, documents).objects]
        failures = _delete_keys(target, [*reversed(created), *payload])
        kept = [key for key in uncertain if _may_exist(target, destination.join(key))]
        error = Message("{error}", error=_error_text(exc)).without_trailing_stop()
        parts = [Message("{error}.", error=error)]
        if failures:
            parts.append(
                Message(
                    "Removing the artifact at {destination} failed: {failures}. Remove it "
                    "before you write to it again.",
                    destination=destination.to_str(),
                    failures="; ".join(failures),
                )
            )
        if kept:
            parts.append(
                Message(
                    "The document {keys} at {destination} is kept: its write may have "
                    "committed, and another writer may own it. Remove it if it is yours.",
                    keys=", ".join(kept),
                    destination=destination.to_str(),
                )
            )
        if len(parts) > 1 and isinstance(exc, Exception):
            raise ManifestError(Message.join(" ", parts)) from exc
        if len(parts) > 1:
            exc.add_note(str(Message.join(" ", parts[1:])))  # an interruption stays the error
        raise


def _create_document(target: StorageSession, uri: StorageUri, data: bytes) -> None:
    """Create one document where no object exists, with a create-only write.

    On s3 the driver's conditional create sends one PUT with `If-None-Match`. A local
    document goes to a reserved temporary beside it, then a hard link publishes it,
    which leaves no guard file and never replaces a file that appeared.

    Raises:
        FileExistsError: An object exists at `uri`; the call wrote nothing there.
        ValueError: The driver has no create-only write for `uri`.
        OSError: The write failed; on s3 it may have committed.
    """
    from firecube.core.filesystem.protocol import ConditionalWrite
    from firecube.core.filesystem.publication import publication_temp_name

    if uri.protocol != "file":
        fs = target.fs()
        if ConditionalWrite not in fs.capabilities():
            raise ValueError(f"the storage driver cannot create {uri.to_str()} create-only")
        cast(ConditionalWrite, fs).create_if_absent(uri, data)
        return
    path = Path(uri.path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(publication_temp_name())
    try:
        temporary.write_bytes(data)
        os.link(temporary, path)
    except FileExistsError as exc:
        raise FileExistsError(uri.to_str()) from exc
    finally:
        with contextlib.suppress(FileNotFoundError):
            temporary.unlink()


def _may_exist(target: StorageSession, uri: StorageUri) -> bool:
    """Return whether an object may exist at `uri`: it does, or the check itself failed."""
    try:
        return target.exists(uri)
    except Exception:
        return True


def export_store_artifact(
    source: StorageSession,
    versions: Inventory,
    *,
    destination: StorageUri,
    documents: Mapping[str, bytes],
) -> tuple[StoreCopyResult, Inventory]:
    """Copy the objects `versions` pins, each read at its version, to an empty store, and check it.

    The documents replace the pinned objects of their keys and are written after the
    copy, in key order. Every key the artifact must hold is hashed again against the
    bytes read. A failure removes every object the call wrote; directories it created
    for the documents may stay.

    Args:
        source: The session of the product the versions belong to.
        versions: The `s3-versions` inventory of the release.
        destination: The root of the store to write, `file://` or `s3://`.
        documents: The objects the artifact holds beyond the pinned ones, by key.

    Returns:
        What the copy wrote, and the digest inventory of the copied objects.

    Raises:
        ArchiveConversionError: The copy refuses or fails, a pinned version is gone, or a
            document write fails.
        ArchiveRefusedError: The artifact differs from the bytes read and the documents.
        ManifestError: The removal of a failed artifact failed; the message names it.
    """
    from firecube.core.archive.store import copy_store_versions
    from firecube.core.storage.transfer import session_for_uri

    target = session_for_uri(destination, source.driver, format="zarr")
    try:
        result, copied = copy_store_versions(source, target, _copied_inventory(versions, documents))
    except (ValueError, FileExistsError, ManifestError, OSError) as exc:
        raise ArchiveConversionError(_error_text(exc), archive=destination.to_str()) from exc
    _finish_store_artifact(target, copied, documents)
    return result, copied


def export_zip_artifact(
    source: StorageSession,
    versions: Inventory,
    *,
    path: str,
    documents: Mapping[str, bytes],
    marker: Mapping[str, Any],
    warn: Callable[[str], None],
) -> tuple[int, Inventory]:
    """Write a full zip artifact of the objects `versions` pins, each read at its version.

    The objects are copied first to a new sibling directory of `path`, then the zip
    writer archives that directory as `write_zip_artifact` does. The call removes the
    directory on success, failure or interruption, and needs the space of the objects
    twice while it runs. A process that dies leaves the directory behind.

    Args:
        source: The session of the product the versions belong to.
        versions: The `s3-versions` inventory of the release.
        path: The local path of the zip file; nothing may exist there.
        documents: The objects the artifact holds beyond the pinned ones, by key.
        marker: The marker the zip holds.
        warn: Receives one line per staging entry that cannot be removed.

    Returns:
        The zip file's size in bytes, and the digest inventory of the copied objects.

    Raises:
        ArchiveConversionError: The copy or the zip writer refuses or fails, or a pinned
            version is gone; nothing is left at `path`.
        ArchiveRefusedError: The zip differs from the bytes read and the documents.
    """
    from firecube.core.archive.store import copy_store_versions
    from firecube.core.storage.transfer import session_for_uri
    from firecube.core.storage.uri import StorageUri

    staging_path = Path(f"{path}.{uuid.uuid4().hex}.{_EXPORT_STAGING_SUFFIX}")
    staging = session_for_uri(
        StorageUri.from_local_path(staging_path), source.driver, format="zarr"
    )
    created: list[Path] = []
    copied: Inventory | None = None
    try:
        try:
            _make_directory(staging_path, created)
            _result, copied = copy_store_versions(
                source, staging, _copied_inventory(versions, documents)
            )
        except (ValueError, FileExistsError, ManifestError, OSError) as exc:
            raise ArchiveConversionError(_error_text(exc), archive=path) from exc
        size = write_zip_artifact(staging, copied, path=path, documents=documents, marker=marker)
        exported = copied
    finally:
        for failure in _remove_staging(staging, copied, created):
            warn(
                Message(
                    "Warning: the export staging directory {staging} is not removed: {error}",
                    staging=staging_path,
                    error=failure,
                )
            )
    return size, exported


def _make_directory(path: Path, created: list[Path]) -> None:
    """Create `path`, which must not exist, and its missing parents; record each one created."""
    missing: list[Path] = []
    parent = path.parent
    while not parent.exists():
        missing.append(parent)
        parent = parent.parent
    for directory in reversed(missing):
        try:
            directory.mkdir()
        except FileExistsError:
            if not directory.is_dir():
                raise
            continue  # another writer created it; it is not this call's to remove
        created.append(directory)
    path.mkdir()
    created.append(path)


def _remove_staging(
    staging: StorageSession, copied: Inventory | None, created: list[Path]
) -> list[str]:
    """Remove the staging directory of a zip export: the objects copied, then empty directories.

    Only the copied keys are deleted, so an entry another writer put there keeps its
    directories, and only the directories in `created` and below the staging directory
    are removed. Returns one line per removal that failed.
    """
    root = staging.product.product_uri
    path = Path(root.path)
    failures: list[str] = []
    if copied is not None:
        for item in copied.objects:
            try:
                staging.delete_literal(root.join(item.key))
            except FileNotFoundError:
                continue
            except Exception as exc:
                failures.append(f"{item.key!r}: {exc}")
    # Walk the staging directory only when this call created it.
    below = sorted(
        (Path(walked) for walked, _dirs, _files in os.walk(path)) if path in created else (),
        key=lambda directory: len(directory.parts),
        reverse=True,
    )
    for directory in [*(d for d in below if d != path), *reversed(created)]:
        try:
            directory.rmdir()
        except FileNotFoundError:
            continue
        except OSError as exc:
            # Only the staging directory itself must go; an entry may keep its parents.
            if exc.errno not in _DIRECTORY_KEPT or directory == path:
                failures.append(f"{directory}: {exc}")
    return failures


def _document_order(key: str) -> tuple[bool, str]:
    """Order the documents so `refs/current.json` goes last."""
    from firecube.core.controlplane.releases import CURRENT_REF_KEY

    return key == CURRENT_REF_KEY, key


def discard_store_artifact(
    product: Product,
    destination: StorageUri,
    inventory: Inventory,
    documents: Mapping[str, bytes],
) -> list[str]:
    """Delete each object a store artifact holds, the documents first; return one line per failure.

    Only keys of the inventory and the documents are deleted; directories stay. Call it
    only for an artifact the caller's own write completed, so it wrote every document.
    """
    from firecube.core.storage.transfer import session_for_uri

    target = session_for_uri(destination, product.session.driver, format="zarr")
    keys = [*sorted(documents, key=_document_order, reverse=True)]
    keys += [item.key for item in _copied_inventory(inventory, documents).objects]
    return _delete_keys(target, keys)


def _delete_keys(target: StorageSession, keys: list[str]) -> list[str]:
    """Delete each key below the session's root, in order; return one line per failure."""
    destination = target.product.product_uri
    failures: list[str] = []
    for key in keys:
        try:
            target.delete_literal(destination.join(key))
        except FileNotFoundError:
            continue
        except Exception as exc:
            failures.append(f"{key!r}: {exc}")
    return failures

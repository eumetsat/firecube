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

"""Copy the objects a digest inventory lists from one store to another, byte for byte.

The copy reads and writes one object at a time through each session's own driver, in
blocks. The obstore driver holds a whole object in memory on each side, so memory is
bounded by the block only with fsspec. The Zarr metadata documents go last, the root
ones at the very end. The copy then hashes every copied object and refuses any
difference from the inventory. A refused or failed copy removes the objects it wrote
and the directories it created. A copy whose process dies leaves its objects behind,
but no root document unless every other object was written.

`copy_store_versions` copies the objects an `s3-versions` inventory pins, each read at
its recorded version, and checks the copy against the digests of the bytes it read.
"""

from __future__ import annotations

import errno
import hashlib
import itertools
import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast

from firecube.core.archive.store.check import (
    check_store,
    listed_keys,
    require_digest_inventory,
    shown_keys,
    unexpected_keys,
)
from firecube.core.controlplane.inventories import excluded_from_inventory
from firecube.core.controlplane.types import (
    BLOB_ALGORITHM,
    CONTROL_DIRNAME,
    INVENTORY_KIND_DIGEST,
    INVENTORY_KIND_S3_VERSIONS,
    Inventory,
    InventoryObject,
)
from firecube.core.errors import ManifestError, Message
from firecube.core.filesystem.protocol import ObjectVersions

if TYPE_CHECKING:
    from collections.abc import Iterator

    from firecube.core.storage.session import StorageSession
    from firecube.core.storage.uri import StorageUri

_PROTOCOLS: Final = frozenset({"file", "s3"})
_CONTROL_PREFIX: Final = f"{CONTROL_DIRNAME}/"
_NODE_DOCUMENT_NAMES: Final = frozenset(
    {"zarr.json", ".zgroup", ".zarray", ".zattrs", ".zmetadata"}
)
_COPY_BLOCK_BYTES: Final = 1024 * 1024
"""The largest block one object copy reads and writes at once."""
_DIRECTORY_KEPT: Final = frozenset({errno.ENOTEMPTY, errno.EEXIST})
"""The `rmdir` errors that mean another writer's entry keeps the directory."""


@dataclass(frozen=True, slots=True)
class StoreCopyResult:
    """What `copy_store` wrote.

    Attributes:
        destination: The URI of the written store.
        objects_copied: The number of objects copied, one per inventory key.
        bytes_copied: The sum of their sizes in bytes.
    """

    destination: str
    objects_copied: int
    bytes_copied: int


@dataclass(slots=True)
class _Written:
    """What a copy changed at its destination, so a failed copy can undo exactly that.

    Attributes:
        keys: The keys the copy began to write, in write order.
        directories: The local directories the copy created, in creation order.
    """

    keys: list[str] = field(default_factory=list)
    directories: list[Path] = field(default_factory=list)


def copy_store(
    source: StorageSession, destination: StorageSession, inventory: Inventory
) -> StoreCopyResult:
    """Copy every inventory object from the source product root to the destination root.

    Each session's product URI is its store root, and each session's driver does its I/O.
    The destination must be missing or empty. Objects the inventory does not list are
    never read or copied. After the copy every destination object is hashed and
    compared with the inventory, and an object at the destination that the inventory
    does not list is refused too. When a write fails or a check refuses the copy, the
    call deletes each object it began to write and each local directory it created,
    then raises. It never deletes an object it did not write.

    Args:
        source: The session bound to the store the inventory was taken of.
        destination: The session bound to the store to write.
        inventory: The digest inventory to copy.

    Returns:
        The destination URI, the number of objects copied and their total size.

    Raises:
        ValueError: The inventory is not a `digest` inventory, a root is neither `file`
            nor `s3`, or one root lies inside the other; nothing is written.
        ManifestError: The inventory lists a key an inventory leaves out or cannot record,
            or, for a local destination, a key that is also the directory of another key;
            nothing is written. Or the copied objects differ from the inventory, or the
            destination holds an object outside it; the message names the keys. Or
            removing a partial copy failed; the message names the destination.
        FileExistsError: The destination holds an object, or is a file or a symlink;
            nothing is written.
        OSError: A read or a write failed; the objects written are removed.
    """
    require_digest_inventory(inventory)
    source_root = source.product.product_uri
    destination_root = destination.product.product_uri
    _refuse_protocol(source_root)
    _refuse_protocol(destination_root)
    _refuse_overlap(source_root, destination_root)
    _refuse_unadmitted_keys(inventory, source_root, destination_root)
    _refuse_non_empty(destination, destination_root)
    written = _Written()
    try:
        for item in _copy_order(inventory.objects):
            _copy_object(source, destination, item.key, written)
        _refuse_differences(destination, inventory)
        _refuse_unexpected_objects(destination, inventory)
    except BaseException as exc:
        replacement = _remove_after_failure(destination, written, exc)
        if replacement is not None:
            raise replacement from exc
        raise
    return StoreCopyResult(
        destination=destination_root.to_str(),
        objects_copied=len(inventory.objects),
        bytes_copied=sum(item.size for item in inventory.objects),
    )


def copy_store_versions(
    source: StorageSession, destination: StorageSession, inventory: Inventory
) -> tuple[StoreCopyResult, Inventory]:
    """Copy every object an `s3-versions` inventory pins, read at its version, to the destination.

    The rules of `copy_store` hold. The call reads each object through its version id,
    in ranged blocks, and hashes it as it writes it, so a key deleted or overwritten
    since the inventory still copies its pinned bytes. It copies no delete marker. Each
    object costs one HEAD request beyond its reads, which refuses a version whose size
    differs from the recorded one. It checks the copy against the digest inventory of
    the bytes read, and a failed or refused copy removes what it wrote.

    Args:
        source: The session bound to the store the inventory was taken of.
        destination: The session bound to the store to write.
        inventory: The `s3-versions` inventory whose objects to copy.

    Returns:
        What was written, and the digest inventory of the copied objects.

    Raises:
        ValueError: The inventory is not `s3-versions`, the source driver reads no object
            version, a root is neither `file` nor `s3`, or one root lies inside the other;
            nothing is written.
        ManifestError: As `copy_store` raises it.
        FileExistsError: The destination holds an object, or is a file or a symlink;
            nothing is written.
        FileNotFoundError: A pinned version is gone from the source; the objects written
            are removed.
        OSError: A read or a write failed, or a version returned another size than
            recorded; the objects written are removed.
    """
    if inventory.kind != INVENTORY_KIND_S3_VERSIONS:
        raise ValueError(
            f"a versioned store copy reads an s3-versions inventory, not a {inventory.kind!r} one"
        )
    source_root = source.product.product_uri
    destination_root = destination.product.product_uri
    fs = source.fs()
    if ObjectVersions not in fs.capabilities():
        raise ValueError(f"the storage driver of {source_root.to_str()} reads no object version")
    pinned = Inventory(
        kind=inventory.kind,
        objects=tuple(item for item in inventory.objects if not item.delete_marker),
    )
    _refuse_protocol(source_root)
    _refuse_protocol(destination_root)
    _refuse_overlap(source_root, destination_root)
    _refuse_unadmitted_keys(pinned, source_root, destination_root)
    _refuse_non_empty(destination, destination_root)
    written = _Written()
    versions = cast(ObjectVersions, fs)
    try:
        copied = [
            _copy_version(versions, source_root, destination, item, written)
            for item in _copy_order(pinned.objects)
        ]
        digests = Inventory(
            kind=INVENTORY_KIND_DIGEST, objects=tuple(sorted(copied, key=lambda item: item.key))
        )
        _refuse_differences(destination, digests)
        _refuse_unexpected_objects(destination, digests)
    except BaseException as exc:
        replacement = _remove_after_failure(destination, written, exc)
        if replacement is not None:
            raise replacement from exc
        raise
    result = StoreCopyResult(
        destination=destination_root.to_str(),
        objects_copied=len(digests.objects),
        bytes_copied=sum(item.size for item in digests.objects),
    )
    return result, digests


def _remove_after_failure(
    destination: StorageSession, written: _Written, exc: BaseException
) -> ManifestError | None:
    """Remove what a failed copy wrote; return the error to raise instead of `exc`, or `None`.

    A removal failure replaces an ordinary error and becomes a note on an interruption,
    which stays the error raised.
    """
    failures = _remove_written(destination, written)
    if not failures:
        return None
    cleanup = Message(
        "Removing the partial copy at {destination} failed: {failures}. Remove it "
        "before you copy to it again.",
        destination=destination.product.product_uri.to_str(),
        failures="; ".join(failures),
    )
    if isinstance(exc, Exception):
        return ManifestError(Message("{error} {cleanup}", error=str(exc), cleanup=cleanup))
    exc.add_note(cleanup)
    return None


def _refuse_protocol(root: StorageUri) -> None:
    if root.protocol not in _PROTOCOLS:
        raise ValueError(
            f"a store copy reads and writes file:// and s3:// stores, not {root.to_str()}"
        )


def _comparable_path(root: StorageUri) -> str:
    """Return the root's path with a local path's symlinks resolved."""
    return os.path.realpath(root.path) if root.protocol == "file" else root.path


def _refuse_overlap(source_root: StorageUri, destination_root: StorageUri) -> None:
    """Refuse a destination that is the source, lies inside it, or holds it."""
    if (source_root.protocol, source_root.authority) != (
        destination_root.protocol,
        destination_root.authority,
    ):
        return
    source_path = _comparable_path(source_root)
    destination_path = _comparable_path(destination_root)
    if (
        source_path == destination_path
        or source_path.startswith(destination_path.rstrip("/") + "/")
        or destination_path.startswith(source_path.rstrip("/") + "/")
    ):
        raise ValueError(
            f"the copy of {source_root.to_str()} cannot be written to {destination_root.to_str()}: "
            "one store lies inside the other"
        )


def _refuse_unadmitted_keys(
    inventory: Inventory, source_root: StorageUri, destination_root: StorageUri
) -> None:
    """Refuse a key no inventory of either store would list, before any write.

    Raises:
        ManifestError: A key is a claim, a writer temporary, a key that cannot be read back
            literally at either store, or, at a local destination, the directory of another key.
    """
    keys = {item.key for item in inventory.objects}
    for key in sorted(keys):
        if excluded_from_inventory(source_root, key) or excluded_from_inventory(
            destination_root, key
        ):
            raise ManifestError(
                Message(
                    "The inventory lists {key!r}, a claim or writer temporary that an inventory "
                    "leaves out, so it is not copied to {destination}.",
                    key=key,
                    destination=destination_root.to_str(),
                )
            )
        if destination_root.protocol != "file":
            continue
        segments = key.split("/")
        for depth in range(1, len(segments)):
            parent = "/".join(segments[:depth])
            if parent in keys:
                raise ManifestError(
                    Message(
                        "The inventory lists {parent!r} and {key!r} below it; a local store "
                        "at {destination} cannot hold a file and a directory of one name.",
                        parent=parent,
                        key=key,
                        destination=destination_root.to_str(),
                    )
                )


def _refuse_non_empty(session: StorageSession, root: StorageUri) -> None:
    """Refuse a destination that holds an object.

    A missing local directory, a local directory that holds only directories, and an S3
    prefix with no object below it are empty. A local file or symlink at the root is refused.

    Raises:
        FileExistsError: The destination is not empty.
    """
    if root.protocol == "file":
        path = Path(root.path)
        if path.is_symlink():
            raise FileExistsError(f"the destination {root.to_str()} is a symlink")
        if path.exists() and not path.is_dir():
            raise FileExistsError(f"the destination {root.to_str()} is a file")
    for key in listed_keys(session, root):
        raise FileExistsError(f"the destination {root.to_str()} is not empty: it holds {key!r}")


def _copy_order(objects: tuple[InventoryObject, ...]) -> list[InventoryObject]:
    """Order data and control-plane objects first, then node documents, deepest node first.

    The root documents come last, `zarr.json` and `.zmetadata` after the other root
    documents, so a reader of a partial copy finds no root document before the rest.
    """

    def rank(item: InventoryObject) -> tuple[int, int, str]:
        name = item.key.rpartition("/")[2]
        if item.key.startswith(_CONTROL_PREFIX) or name not in _NODE_DOCUMENT_NAMES:
            return 0, 0, item.key
        return 1, -item.key.count("/"), item.key

    return sorted(objects, key=rank)


def _make_parents(path: Path, written: _Written) -> None:
    """Create the missing local directories above `path`, recording each one this call creates."""
    missing: list[Path] = []
    directory = path.parent
    while not directory.exists():
        missing.append(directory)
        directory = directory.parent
    for directory in reversed(missing):
        try:
            directory.mkdir()
        except FileExistsError:
            if not directory.is_dir():
                raise
            continue  # another writer created it; it is not this call's to remove
        written.directories.append(directory)


def _copy_object(
    source: StorageSession, destination: StorageSession, key: str, written: _Written
) -> None:
    """Copy one object in blocks through both sessions' drivers; the typed URIs are not reparsed.

    The key is recorded as written once the destination object is open for writing, so a
    failed source read never makes another writer's object this call's to remove.
    """
    source_uri = source.product.product_uri.join(key)
    destination_uri = destination.product.product_uri.join(key)
    with cast(Any, source.fs()).open(source_uri, "rb") as reader:
        if destination_uri.protocol == "file":
            _make_parents(Path(destination_uri.path), written)
        with cast(Any, destination.fs()).open(destination_uri, "wb") as writer:
            written.keys.append(key)
            shutil.copyfileobj(reader, writer, _COPY_BLOCK_BYTES)


def _version_blocks(
    fs: ObjectVersions, uri: StorageUri, version_id: str, size: int
) -> Iterator[bytes]:
    """Yield the bytes of one object version in blocks, each checked against its recorded size.

    An object no larger than one block is read whole, so its full length is checked.

    Raises:
        FileNotFoundError: The version is gone; the message names it.
        OSError: A read failed, or returned another length than asked for.
    """
    ranges = (
        [(None, None)]
        if size <= _COPY_BLOCK_BYTES
        else [
            (start, min(start + _COPY_BLOCK_BYTES, size))
            for start in range(0, size, _COPY_BLOCK_BYTES)
        ]
    )
    for start, end in ranges:
        try:
            block = fs.read_version(uri, version_id, start=start, end=end)
        except FileNotFoundError as exc:
            # The store's answer is definite, so the loss is not chained as a storage error.
            raise FileNotFoundError(
                f"version {version_id!r} of {uri.to_str()} is gone, so the object it pins is "
                f"lost ({exc})"
            ) from None
        expected = size if start is None or end is None else end - start
        if len(block) != expected:
            raise OSError(
                f"{uri.to_str()} version {version_id!r}: {len(block)} bytes came back where "
                f"{expected} of the recorded {size} were asked for"
            )
        yield block


def _copy_version(
    fs: ObjectVersions,
    source_root: StorageUri,
    destination: StorageSession,
    item: InventoryObject,
    written: _Written,
) -> InventoryObject:
    """Copy one object version through the destination's driver; return its digest entry.

    One HEAD at the recorded version id first establishes that the version exists and
    holds exactly the recorded size, so the ranged reads cover the whole object. The
    first block is read before the destination opens, so a refused version writes nothing.

    Raises:
        FileNotFoundError: The version is gone, or is a delete marker.
        OSError: The version holds another size than recorded, or a request failed.
    """
    source_uri = source_root.join(item.key)
    version_id = str(item.version_id)
    found = fs.head_version(source_uri, version_id)
    if found is None or found.is_delete_marker:
        raise FileNotFoundError(
            f"version {version_id!r} of {source_uri.to_str()} is gone, so the object it pins "
            "is lost"
        )
    if found.size != item.size:
        raise OSError(
            f"version {version_id!r} of {source_uri.to_str()} holds {found.size} bytes, not "
            f"the {item.size} the inventory records, so the object it pins is not copied"
        )
    destination_uri = destination.product.product_uri.join(item.key)
    blocks = _version_blocks(fs, source_uri, version_id, item.size)
    first = next(blocks)
    if destination_uri.protocol == "file":
        _make_parents(Path(destination_uri.path), written)
    digest = hashlib.sha256()
    with cast(Any, destination.fs()).open(destination_uri, "wb") as writer:
        written.keys.append(item.key)
        for block in itertools.chain((first,), blocks):
            digest.update(block)
            writer.write(block)
    return InventoryObject(
        key=item.key, size=item.size, digest=f"{BLOB_ALGORITHM}:{digest.hexdigest()}"
    )


def _refuse_differences(destination: StorageSession, inventory: Inventory) -> None:
    """Refuse a copy with a missing object or one whose size or digest differs; name the keys."""
    differences = check_store(destination, inventory)
    if differences:
        keys = [difference.key for difference in differences]
        raise ManifestError(
            Message(
                "The copy at {destination} differs from the inventory at {count} key(s): "
                "{keys}. The source changed after the inventory was taken, or the copy was "
                "changed while it was written.",
                destination=destination.product.product_uri.to_str(),
                count=len(keys),
                keys=shown_keys(keys),
            )
        )


def _refuse_unexpected_objects(destination: StorageSession, inventory: Inventory) -> None:
    """Refuse a destination that holds a key the inventory does not list; name the keys."""
    root = destination.product.product_uri
    unexpected = unexpected_keys(destination, inventory)
    if unexpected:
        raise ManifestError(
            Message(
                "The copy at {destination} holds {count} object(s) the inventory does not "
                "list: {keys}. Another writer wrote to the destination during the copy.",
                destination=root.to_str(),
                count=len(unexpected),
                keys=shown_keys(unexpected),
            )
        )


def _remove_written(session: StorageSession, written: _Written) -> list[str]:
    """Delete each written key, the last first, then each directory the copy created.

    Every removal is tried. A directory that another writer's entry keeps is left.

    Returns:
        One line per removal that failed; empty when the copy left nothing behind.
    """
    root = session.product.product_uri
    failures: list[str] = []
    for key in reversed(written.keys):
        try:
            session.delete_literal(root.join(key))
        except FileNotFoundError:
            continue  # the failed write never created it
        except Exception as exc:
            failures.append(f"{key!r}: {exc}")
    for directory in reversed(written.directories):
        try:
            directory.rmdir()
        except FileNotFoundError:
            continue
        except OSError as exc:
            if exc.errno not in _DIRECTORY_KEPT:
                failures.append(f"{directory}: {exc}")
    return failures

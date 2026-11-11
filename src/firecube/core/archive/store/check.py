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

"""Check a store copy against the digest inventory it was copied from.

`check_store` hashes every inventory key at the store, in blocks, and returns each key
whose object is missing or differs in size or digest. It reads no other object.
`unexpected_keys` lists the keys a store holds beyond an inventory, hidden names included.
"""

from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from firecube.core.controlplane.types import (
    BLOB_ALGORITHM,
    INVENTORY_KIND_DIGEST,
    Inventory,
)

if TYPE_CHECKING:
    from firecube.core.storage.session import StorageSession
    from firecube.core.storage.uri import StorageUri

_SHOWN_KEYS = 20
"""The most keys a refusal names; it counts the rest."""


@dataclass(frozen=True, slots=True)
class StoreDifference:
    """One inventory key whose object at the store is missing or holds other bytes.

    Attributes:
        key: The product-relative key.
        expected_size: The size the inventory records.
        expected_digest: The `sha256:<hex>` digest the inventory records.
        found_size: The size of the stored object, or `None` when it is missing.
        found_digest: The `sha256:<hex>` digest of the stored object, or `None` when it is missing.
    """

    key: str
    expected_size: int
    expected_digest: str
    found_size: int | None
    found_digest: str | None


def require_digest_inventory(inventory: Inventory) -> None:
    """Refuse an inventory that records no digest for its objects.

    Raises:
        ValueError: The inventory is not a `digest` inventory.
    """
    if inventory.kind != INVENTORY_KIND_DIGEST:
        raise ValueError(
            f"a store copy is checked against a digest inventory, not a {inventory.kind!r} one"
        )


def check_store(session: StorageSession, inventory: Inventory) -> tuple[StoreDifference, ...]:
    """Hash every inventory key below the session's product root and return the differences.

    Each object is read in blocks through the session's driver. Objects the inventory
    does not list are not read.

    Args:
        session: The session bound to the store to check.
        inventory: The digest inventory the store must hold.

    Returns:
        The keys whose object is missing or differs in size or digest, in inventory order.

    Raises:
        ValueError: The inventory is not a `digest` inventory.
        OSError: A read failed, or an object changed while it was read.
    """
    require_digest_inventory(inventory)
    fs = cast(Any, session.fs())
    root = session.product.product_uri
    differences: list[StoreDifference] = []
    for item in inventory.objects:
        expected_digest = str(item.digest)
        try:
            size, hex_digest = fs.hash_object(root.join(item.key))
        except FileNotFoundError:
            differences.append(
                StoreDifference(
                    item.key, item.size, expected_digest, found_size=None, found_digest=None
                )
            )
            continue
        digest = f"{BLOB_ALGORITHM}:{hex_digest}"
        if size != item.size or digest != expected_digest:
            differences.append(
                StoreDifference(
                    item.key, item.size, expected_digest, found_size=size, found_digest=digest
                )
            )
    return tuple(differences)


def _local_entries(root_path: Path) -> Iterator[str]:
    """Yield the key of every entry but a directory below a local root; follow no symlink below it.

    Nothing is filtered, so reserved temporaries and guard files are yielded too.
    """
    pending = [root_path]
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    pending.append(Path(entry.path))
                else:
                    yield Path(entry.path).relative_to(root_path).as_posix()


def listed_keys(session: StorageSession, root: StorageUri) -> Iterator[str]:
    """Yield the key of every object below the root that the store holds.

    Nothing is filtered: a local root is walked, and the session's driver lists an S3 root
    with its publication temporaries and claim guard files.
    """
    if root.protocol == "file":
        root_path = Path(root.path)
        if root_path.is_dir():  # a symlinked root is listed, as the hashing reads through it
            yield from _local_entries(root_path)
        return
    prefix = root.path.rstrip("/") + "/"
    for uri in session.fs().find(root, hidden=True):
        if uri.path.startswith(prefix):
            yield uri.path[len(prefix) :]


def unexpected_keys(session: StorageSession, inventory: Inventory) -> tuple[str, ...]:
    """Return the sorted keys the store holds below its root that the inventory does not list.

    Raises:
        OSError: The listing failed.
    """
    listed = {item.key for item in inventory.objects}
    root = session.product.product_uri
    return tuple(sorted(key for key in listed_keys(session, root) if key not in listed))


def shown_keys(keys: Sequence[str]) -> str:
    """Return the first keys of `keys`, quoted and comma-separated, and a count of the rest."""
    shown = ", ".join(repr(key) for key in keys[:_SHOWN_KEYS])
    rest = len(keys) - _SHOWN_KEYS
    return f"{shown} and {rest} more" if rest > 0 else shown

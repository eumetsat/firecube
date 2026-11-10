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

"""The digest inventory a metadata snapshot takes, paired with its capture.

A snapshot taken with an inventory captures the metadata documents, takes the
inventory, and captures the documents again. `take_paired_inventory` refuses the
inventory unless all three hold the same metadata documents with the same digests.
The callers pass the inventory and capture steps in; this module does no I/O.
"""

from __future__ import annotations

import posixpath
from collections.abc import Callable, Iterable, Sequence
from typing import Final

from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    INDEX_CURRENT_FILENAME,
    INDEX_DIRNAME,
    SCHEMA_FILENAME,
    SLOT_INDEX_CURRENT_FILENAME,
    SLOT_INDEX_DIRNAME,
    Inventory,
)
from firecube.core.errors import ManifestError, Message
from firecube.core.zarr.metadata_documents import MetadataDocument, MetadataDocumentKind

# The names the capture reads in each node directory; `.zmetadata` is read in every node.
_NODE_DOCUMENT_NAMES: Final = frozenset(
    {"zarr.json", ".zgroup", ".zarray", ".zattrs", ".zmetadata"}
)
_CONTROL_PREFIX: Final = f"{CONTROL_DIRNAME}/"
# The control documents the capture reads, as `enumerate_metadata_documents` lists them.
_CONTROL_DOCUMENT_PATHS: Final = frozenset(
    {
        posixpath.join(CONTROL_DIRNAME, SCHEMA_FILENAME),
        posixpath.join(CONTROL_DIRNAME, INDEX_DIRNAME, INDEX_CURRENT_FILENAME),
        posixpath.join(CONTROL_DIRNAME, SLOT_INDEX_DIRNAME, SLOT_INDEX_CURRENT_FILENAME),
    }
)


def _group_nodes(documents: Iterable[MetadataDocument]) -> set[str]:
    """Return the node paths whose children the capture lists, as its walk decides.

    A node with a `zarr.json` is a group when that document is a group. A node
    without one is a group unless it holds a `.zarray`.
    """
    kinds: dict[str, set[MetadataDocumentKind]] = {}
    for document in documents:
        if not document.path.startswith(_CONTROL_PREFIX):
            kinds.setdefault(posixpath.dirname(document.path), set()).add(document.kind)
    groups: set[str] = set()
    for node, found in kinds.items():
        v3 = found & {
            MetadataDocumentKind.V3_GROUP,
            MetadataDocumentKind.V3_ARRAY,
            MetadataDocumentKind.V3_UNPARSED,
        }
        if v3:
            if MetadataDocumentKind.V3_GROUP in v3:
                groups.add(node)
        elif MetadataDocumentKind.V2_ARRAY not in found:
            groups.add(node)
    return groups


def _metadata_keys(inventory: Inventory, groups: set[str]) -> dict[str, str | None]:
    """Return the inventoried keys a capture would read as metadata documents, with digests.

    A key outside `.firecube/` counts when its name is a node document name and its
    node is the root or a child of a group in *groups*. Under `.firecube/` only
    the control documents the capture reads count.
    """
    found: dict[str, str | None] = {}
    for item in inventory.objects:
        key = item.key
        if key.startswith(_CONTROL_PREFIX):
            if key in _CONTROL_DOCUMENT_PATHS:
                found[key] = item.digest
            continue
        node, name = posixpath.split(key)
        if name in _NODE_DOCUMENT_NAMES and (not node or posixpath.dirname(node) in groups):
            found[key] = item.digest
    return found


def _require_cut(
    documents: Sequence[MetadataDocument],
    inventory: Inventory,
    again: Sequence[MetadataDocument],
) -> None:
    """Refuse an inventory whose metadata documents differ from either capture.

    Raises:
        ManifestError: A document changed, appeared or went while the inventory was taken.
    """
    captured = {document.path: document.digest for document in documents}
    recaptured = {document.path: document.digest for document in again}
    listed = _metadata_keys(inventory, _group_nodes((*documents, *again)))
    moved = sorted(
        path
        for path in captured.keys() | recaptured.keys() | listed.keys()
        if not captured.get(path) == recaptured.get(path) == listed.get(path)
    )
    if moved:
        raise ManifestError(
            Message(
                "The metadata documents changed while the digest inventory was taken. "
                "Changed paths: {count}, first {path!r}. No snapshot and no inventory is "
                "written. Take the snapshot again while no writer runs.",
                path=moved[0],
                count=len(moved),
            )
        )


def take_paired_inventory(
    documents: Sequence[MetadataDocument],
    take_inventory: Callable[[], Inventory],
    capture: Callable[[], Sequence[MetadataDocument]],
) -> Inventory:
    """Take the inventory, capture the documents again, and return the inventory.

    *documents* is the first capture. *capture* returns the captured documents as
    the snapshot reads them.

    Raises:
        ManifestError: The inventory refuses a key or a missing object, or a metadata
            document differs between the captures and the inventory.
    """
    inventory = take_inventory()
    _require_cut(documents, inventory, capture())
    return inventory

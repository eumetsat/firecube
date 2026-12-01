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

"""The diff of two metadata snapshots, by path and by parsed node facets.

`diff_snapshots` compares the manifests of two snapshots and parses each node
whose documents changed. It reads blobs only through the callable it is given.
"""

from __future__ import annotations

import posixpath
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final

from firecube.core.controlplane.types import BLOB_ALGORITHM, canonical_json_bytes
from firecube.core.errors import ControlPlaneCorruptionError
from firecube.core.zarr.metadata_documents import (
    ABSENT,
    MetadataDocument,
    MetadataDocumentKind,
    NodeView,
    parse_node_document,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.metadata_snapshots import ManifestEntry, Snapshot

_DIGEST_PREFIX: Final = f"{BLOB_ALGORITHM}:"
_NODE_DOCUMENT_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.V3_GROUP,
        MetadataDocumentKind.V3_ARRAY,
        MetadataDocumentKind.V3_UNPARSED,
        MetadataDocumentKind.V2_GROUP,
        MetadataDocumentKind.V2_ARRAY,
        MetadataDocumentKind.V2_ATTRS,
    }
)
_V3_NODE: Final = "zarr.json"
_V2_ARRAY: Final = ".zarray"
_V2_GROUP: Final = ".zgroup"
_V2_ATTRS: Final = ".zattrs"


@dataclass(frozen=True)
class NodeDiff:
    """The parsed differences of one Zarr node between two snapshots.

    A pair holds the before and the after value. ``ABSENT`` marks a key one side lacks.

    Attributes:
        path: Node path, ``""`` for the root.
        attributes_added: Attributes only the after side holds.
        attributes_removed: Attributes only the before side holds.
        attributes_changed: Attributes both sides hold with different JSON values.
        dimension_names: The changed dimension names, or ``None`` when equal.
        fill_value: The changed fill value, or ``None`` when equal.
        physical: The changed storage keys.
        extensions: The changed keys outside the core keys of the format.
    """

    path: str
    attributes_added: Mapping[str, Any]
    attributes_removed: Mapping[str, Any]
    attributes_changed: Mapping[str, tuple[Any, Any]]
    dimension_names: tuple[Any, Any] | None
    fill_value: tuple[Any, Any] | None
    physical: Mapping[str, tuple[Any, Any]]
    extensions: Mapping[str, tuple[Any, Any]]

    def __post_init__(self) -> None:
        """Replace each mapping with a read-only view of a copy."""
        for name in ("attributes_added", "attributes_removed", "attributes_changed"):
            object.__setattr__(self, name, MappingProxyType(dict(getattr(self, name))))
        object.__setattr__(self, "physical", MappingProxyType(dict(self.physical)))
        object.__setattr__(self, "extensions", MappingProxyType(dict(self.extensions)))

    def to_dict(self) -> dict[str, Any]:
        """Return the node diff as a JSON-ready dict.

        Returns:
            A dict with one key per attribute. A pair becomes ``{"before": ..., "after": ...}``
            and the key of an ``ABSENT`` side is left out; an unchanged facet is ``None``.
        """
        return {
            "path": self.path,
            "attributes_added": dict(self.attributes_added),
            "attributes_removed": dict(self.attributes_removed),
            "attributes_changed": _pairs_dict(self.attributes_changed),
            "dimension_names": None
            if self.dimension_names is None
            else _pair_dict(self.dimension_names),
            "fill_value": None if self.fill_value is None else _pair_dict(self.fill_value),
            "physical": _pairs_dict(self.physical),
            "extensions": _pairs_dict(self.extensions),
        }


@dataclass(frozen=True)
class SnapshotDiff:
    """The differences between two snapshots.

    Attributes:
        before: The id of the earlier snapshot.
        after: The id of the later snapshot.
        added: Paths only the after snapshot holds.
        removed: Paths only the before snapshot holds.
        changed: Paths both hold with different bytes.
        nodes: The parsed differences of nodes present on both sides, sorted by path.
        unparsed: Changed document paths whose node does not parse; they keep the path-level diff.
    """

    before: str
    after: str
    added: tuple[str, ...]
    removed: tuple[str, ...]
    changed: tuple[str, ...]
    nodes: tuple[NodeDiff, ...]
    unparsed: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Return the diff as a JSON-ready dict.

        Returns:
            A dict with one key per attribute. The paths are lists and each node is the
            dict `NodeDiff.to_dict` returns.
        """
        return {
            "before": self.before,
            "after": self.after,
            "added": list(self.added),
            "removed": list(self.removed),
            "changed": list(self.changed),
            "nodes": [node.to_dict() for node in self.nodes],
            "unparsed": list(self.unparsed),
        }


def _pair_dict(pair: tuple[Any, Any]) -> dict[str, Any]:
    """Return ``{"before": ..., "after": ...}``; the key of an absent side is left out."""
    before, after = pair
    payload: dict[str, Any] = {}
    if before is not ABSENT:
        payload["before"] = before
    if after is not ABSENT:
        payload["after"] = after
    return payload


def _pairs_dict(pairs: Mapping[str, tuple[Any, Any]]) -> dict[str, Any]:
    return {key: _pair_dict(pair) for key, pair in pairs.items()}


def _blob_id(entry: ManifestEntry) -> str:
    if not entry.digest.startswith(_DIGEST_PREFIX):
        raise ControlPlaneCorruptionError(
            f"manifest entry {entry.path} has digest {entry.digest!r}"
        )
    return entry.digest[len(_DIGEST_PREFIX) :]


def _json_equal(before: Any, after: Any) -> bool:
    if before is ABSENT or after is ABSENT:
        return before is after
    return canonical_json_bytes({"value": before}) == canonical_json_bytes({"value": after})


def _changed_keys(
    before: Mapping[str, Any], after: Mapping[str, Any]
) -> dict[str, tuple[Any, Any]]:
    changed: dict[str, tuple[Any, Any]] = {}
    for key in sorted({*before, *after}):
        old, new = before.get(key, ABSENT), after.get(key, ABSENT)
        if not _json_equal(old, new):
            changed[key] = (old, new)
    return changed


def _attribute_map(view: NodeView) -> Mapping[str, Any]:
    if view.attributes is ABSENT:
        return {}
    if not isinstance(view.attributes, dict):
        raise ValueError(f"the attributes of node {view.path!r} are not a JSON object")
    return view.attributes


def _facet(before: Any, after: Any) -> tuple[Any, Any] | None:
    return None if _json_equal(before, after) else (before, after)


def _node_diff(before: NodeView, after: NodeView) -> NodeDiff | None:
    old_attrs, new_attrs = _attribute_map(before), _attribute_map(after)
    changed = _changed_keys(old_attrs, new_attrs)
    diff = NodeDiff(
        path=after.path,
        attributes_added={k: new for k, (old, new) in changed.items() if old is ABSENT},
        attributes_removed={k: old for k, (old, new) in changed.items() if new is ABSENT},
        attributes_changed={
            k: (old, new)
            for k, (old, new) in changed.items()
            if old is not ABSENT and new is not ABSENT
        },
        dimension_names=_facet(before.dimension_names, after.dimension_names),
        fill_value=_facet(before.fill_value, after.fill_value),
        physical=_changed_keys(before.physical, after.physical),
        extensions=_changed_keys(before.extensions, after.extensions),
    )
    facets = (diff.dimension_names, diff.fill_value)
    if not changed and facets == (None, None) and not (diff.physical or diff.extensions):
        return None
    return diff


def _nodes(entries: Iterable[ManifestEntry]) -> dict[str, dict[str, ManifestEntry]]:
    nodes: dict[str, dict[str, ManifestEntry]] = {}
    for entry in entries:
        if entry.kind in _NODE_DOCUMENT_KINDS:
            node = nodes.setdefault(posixpath.dirname(entry.path), {})
            node[posixpath.basename(entry.path)] = entry
    return nodes


def _entry_digest(entry: ManifestEntry | None) -> str | None:
    return None if entry is None else entry.digest


def _view(node: Mapping[str, ManifestEntry], read: Callable[[str], bytes]) -> NodeView:
    """Parse a node from its captured documents; raise ``ValueError`` when it does not parse."""

    def document(entry: ManifestEntry) -> MetadataDocument:
        raw = read(_blob_id(entry))
        return MetadataDocument(path=entry.path, kind=entry.kind, raw=raw, digest=entry.digest)

    primary = node.get(_V3_NODE) or node.get(_V2_ARRAY) or node.get(_V2_GROUP)
    if primary is None:
        raise ValueError("the node has no node document")
    v2 = primary.kind in {MetadataDocumentKind.V2_ARRAY, MetadataDocumentKind.V2_GROUP}
    attrs = node.get(_V2_ATTRS) if v2 else None
    return parse_node_document(document(primary), attrs=None if attrs is None else document(attrs))


def diff_snapshots(before: Snapshot, after: Snapshot, read: Callable[[str], bytes]) -> SnapshotDiff:
    """Diff two snapshots by path, then parse each node whose documents changed.

    *read* returns a blob's bytes by id. A node that does not parse on either side
    keeps only its path-level diff, listed under ``unparsed``.
    """
    old = {entry.path: entry for entry in before.documents}
    new = {entry.path: entry for entry in after.documents}
    changed = sorted(
        path for path in old.keys() & new.keys() if old[path].digest != new[path].digest
    )

    old_nodes, new_nodes = _nodes(before.documents), _nodes(after.documents)
    nodes: list[NodeDiff] = []
    unparsed: list[str] = []
    for node_path in sorted(old_nodes.keys() & new_nodes.keys()):
        old_node, new_node = old_nodes[node_path], new_nodes[node_path]
        touched = sorted(
            posixpath.join(node_path, name)
            for name in old_node.keys() | new_node.keys()
            if _entry_digest(old_node.get(name)) != _entry_digest(new_node.get(name))
        )
        if not touched:
            continue
        try:
            diff = _node_diff(_view(old_node, read), _view(new_node, read))
        except (ValueError, RecursionError):
            unparsed.extend(touched)
            continue
        if diff is not None:
            nodes.append(diff)

    return SnapshotDiff(
        before=before.record.snapshot_id,
        after=after.record.snapshot_id,
        added=tuple(sorted(new.keys() - old.keys())),
        removed=tuple(sorted(old.keys() - new.keys())),
        changed=tuple(changed),
        nodes=tuple(nodes),
        unparsed=tuple(unparsed),
    )

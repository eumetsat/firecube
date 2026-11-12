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

"""Plan the metadata documents a revision or a consolidation writes, from captured
documents, without reading or writing a store.
"""

from __future__ import annotations

import json
import posixpath
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    LAST_MODIFIER_ATTR,
    canonical_json_bytes,
)
from firecube.core.errors import Message
from firecube.core.zarr.metadata_documents import (
    MetadataDocument,
    MetadataDocumentKind,
    build_consolidated_image,
    metadata_document_digest,
    parse_node_document,
    patch_attributes,
)
from firecube.core.zarr.migration import (
    AttributePatch,
    NodeView,
    ZarrMetadataPlan,
)
from firecube.maintenance.zarr.metadata.attributes import _report_classes
from firecube.maintenance.zarr.metadata.errors import (
    _UPGRADE_COMMAND,
    MetadataConsolidationRefusedError,
    MigrationPlanError,
)
from firecube.maintenance.zarr.metadata.types import AttributeVerdict, PlannedDocument

OUTCOME_EXECUTED: Final = "executed"


OUTCOME_ADOPTED: Final = "adopted"


_V3_NODE: Final = "zarr.json"


_V2_GROUP: Final = ".zgroup"


_V2_ARRAY: Final = ".zarray"


_V2_ATTRS: Final = ".zattrs"


_V2_IMAGE: Final = ".zmetadata"


_CONSOLIDATED_FIELD: Final = "consolidated_metadata"


_NODE_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.V3_GROUP,
        MetadataDocumentKind.V3_ARRAY,
        MetadataDocumentKind.V2_GROUP,
        MetadataDocumentKind.V2_ARRAY,
        MetadataDocumentKind.V2_ATTRS,
    }
)


def _json_equal(left: Any, right: Any) -> bool:
    return canonical_json_bytes({"v": left}) == canonical_json_bytes({"v": right})


def _node_documents(
    documents: Iterable[MetadataDocument],
) -> dict[str, dict[str, MetadataDocument]]:
    nodes: dict[str, dict[str, MetadataDocument]] = {}
    for document in documents:
        if document.path.split("/", 1)[0] == CONTROL_DIRNAME or document.kind not in _NODE_KINDS:
            continue
        node, name = posixpath.dirname(document.path), posixpath.basename(document.path)
        nodes.setdefault(node, {})[name] = document
    return nodes


def _primary(names: Mapping[str, MetadataDocument]) -> MetadataDocument | None:
    return names.get(_V3_NODE) or names.get(_V2_ARRAY) or names.get(_V2_GROUP)


def node_views(documents: Iterable[MetadataDocument]) -> list[NodeView]:
    """Parse the nodes of a store from its documents; a node that does not parse is left out."""
    views: list[NodeView] = []
    for names in _node_documents(documents).values():
        primary = _primary(names)
        if primary is None:
            continue
        attrs = (
            None
            if primary.kind in {MetadataDocumentKind.V3_GROUP, MetadataDocumentKind.V3_ARRAY}
            else (names.get(_V2_ATTRS))
        )
        try:
            views.append(parse_node_document(primary, attrs=attrs))
        except (ValueError, RecursionError):
            continue
    return views


def _zarr_format(documents: Mapping[str, MetadataDocument]) -> int:
    root = documents.get(_V3_NODE)
    if root is not None and root.kind == MetadataDocumentKind.V3_GROUP:
        return 3
    if root is None and _V2_GROUP in documents and _V2_ARRAY not in documents:
        return 2
    raise MigrationPlanError("the store has no root group document (zarr.json or .zgroup)")


def _image_path(documents: Mapping[str, MetadataDocument], zarr_format: int) -> str | None:
    """Return the root image path to rebuild, or `None`; refuse a group below the root with its own image."""
    for path, document in documents.items():
        node, name = posixpath.dirname(path), posixpath.basename(path)
        if not node or path.split("/", 1)[0] == CONTROL_DIRNAME:
            continue
        nested = name == _V2_IMAGE
        if document.kind in {MetadataDocumentKind.V3_GROUP, MetadataDocumentKind.V2_GROUP}:
            try:
                content = json.loads(document.raw)
            except (ValueError, RecursionError):
                content = None
            nested = nested or (
                isinstance(content, dict) and content.get(_CONSOLIDATED_FIELD) is not None
            )
        if nested:
            raise MigrationPlanError(
                f"group {node!r} holds its own consolidated metadata, which a migration "
                "does not rebuild; remove it or consolidate at the root only"
            )
    if zarr_format == 2:
        return _V2_IMAGE if _V2_IMAGE in documents else None
    content = json.loads(documents[_V3_NODE].raw)
    return _V3_NODE if isinstance(content.get(_CONSOLIDATED_FIELD), dict) else None


def _patch_node(
    current: dict[str, MetadataDocument], patch: AttributePatch, *, zarr_format: int
) -> tuple[str, bytes]:
    node = patch.node_path
    if node.split("/", 1)[0] == CONTROL_DIRNAME:
        raise MigrationPlanError(f"a plan cannot change {node!r}: it is not a Zarr node")
    if zarr_format == 3:
        primary = current.get(posixpath.join(node, _V3_NODE))
        attrs = None
        kinds = {MetadataDocumentKind.V3_GROUP, MetadataDocumentKind.V3_ARRAY}
    else:
        primary = current.get(posixpath.join(node, _V2_ARRAY)) or current.get(
            posixpath.join(node, _V2_GROUP)
        )
        attrs = current.get(posixpath.join(node, _V2_ATTRS))
        kinds = {MetadataDocumentKind.V2_GROUP, MetadataDocumentKind.V2_ARRAY}
    if primary is None or primary.kind not in kinds:
        raise MigrationPlanError(f"the store has no Zarr node at {node or '/'!r}")
    try:
        return patch_attributes(primary, attrs=attrs, set=patch.set, remove=patch.remove)
    except (ValueError, RecursionError) as exc:
        raise MigrationPlanError(f"node {node or '/'!r} cannot be patched: {exc}") from exc


def _rebuilt_image(documents: Mapping[str, MetadataDocument], zarr_format: int) -> bytes:
    nodes = {
        path: document.raw
        for path, document in documents.items()
        if path.split("/", 1)[0] != CONTROL_DIRNAME
    }
    try:
        return build_consolidated_image(nodes, zarr_format)
    except (ValueError, RecursionError) as exc:
        raise MigrationPlanError(f"the root consolidated image cannot be rebuilt: {exc}") from exc


def plan_consolidated_image(documents: Sequence[MetadataDocument]) -> tuple[PlannedDocument, ...]:
    """Return the root consolidated image rebuilt from `documents` when its bytes differ.

    A store without a root image, or whose image already has the rebuilt bytes, gets
    none. Nothing is read or written.

    Raises:
        MigrationPlanError: The store has no root group, a group below the root has its
            own image, or the image cannot be built.
    """
    original = {document.path: document for document in documents}
    zarr_format = _zarr_format(original)
    image = _image_path(original, zarr_format)
    if image is None:
        return ()
    data = _rebuilt_image(original, zarr_format)
    if data == original[image].raw:
        return ()
    return (
        PlannedDocument(
            path=image,
            before=original[image].digest,
            after=metadata_document_digest(data),
            data=data,
            image=True,
        ),
    )


def plan_documents(
    documents: Sequence[MetadataDocument], plan: Sequence[AttributePatch]
) -> tuple[PlannedDocument, ...]:
    """Return the documents a plan changes, with their bytes, in write order.

    Patches apply in order. When a document changes and the store has a root
    consolidated image, the image is rebuilt from the changed documents and goes
    last. Nothing is read or written.

    Args:
        documents: Every captured document of the store, as a snapshot holds them.
        plan: The attribute patches.

    Returns:
        The changed documents. An empty plan, or one that changes no byte, returns none.

    Raises:
        MigrationPlanError: A patch names no node, a node cannot be patched, the store
            has no root group, a group below the root has its own image, or the image
            cannot be built.
    """
    original = {document.path: document for document in documents}
    zarr_format = _zarr_format(original)
    image = _image_path(original, zarr_format)
    current = dict(original)
    for patch in plan:
        path, data = _patch_node(current, patch, zarr_format=zarr_format)
        kind = original[path].kind if path in original else MetadataDocumentKind.V2_ATTRS
        current[path] = MetadataDocument(
            path=path, kind=kind, raw=data, digest=metadata_document_digest(data)
        )
    changed = sorted(
        path
        for path, document in current.items()
        if path not in original or original[path].raw != document.raw
    )
    if changed and image is not None:
        data = _rebuilt_image(current, zarr_format)
        current[image] = MetadataDocument(
            path=image, kind=original[image].kind, raw=data, digest=metadata_document_digest(data)
        )
        changed = [path for path in changed if path != image] + [image]
    return tuple(
        PlannedDocument(
            path=path,
            before=original[path].digest if path in original else None,
            after=current[path].digest,
            data=current[path].raw,
            image=path == image,
        )
        for path in changed
    )


def _content(document: MetadataDocument | None) -> Any:
    if document is None:
        return {}
    return json.loads(document.raw)


def _is_noop(documents: Sequence[MetadataDocument], planned: Sequence[PlannedDocument]) -> bool:
    """Whether every changed document parses to the JSON it had before: the step changes no value.

    The consolidated image is derived, so it is left out; a v3 root keeps its own fields.
    """
    by_path = {document.path: document for document in documents}
    for item in planned:
        if item.image and item.path != _V3_NODE:
            continue
        before, after = _content(by_path.get(item.path)), json.loads(item.data or b"{}")
        if item.image:
            before.pop(_CONSOLIDATED_FIELD, None)
            after.pop(_CONSOLIDATED_FIELD, None)
        if not _json_equal(before, after):
            return False
    return True


def _addressed_paths(
    documents: Sequence[MetadataDocument], plan: Sequence[AttributePatch]
) -> list[str]:
    """Return the paths of the documents that hold the attributes the patches address."""
    current = {document.path: document for document in documents}
    zarr_format = _zarr_format(current)
    return sorted({_patch_node(current, patch, zarr_format=zarr_format)[0] for patch in plan})


@dataclass(frozen=True)
class _Prepared:
    outcome: str
    verdicts: tuple[AttributeVerdict, ...]
    documents: tuple[PlannedDocument, ...]
    patches: ZarrMetadataPlan


def _compose(
    *,
    documents: Sequence[MetadataDocument],
    patches: ZarrMetadataPlan,
    verdicts: tuple[AttributeVerdict, ...],
    stamp: Mapping[str, Any],
) -> _Prepared:
    """Compose the one after-set: the step's patches, the managed stamp, the image last.

    An adopted step keeps its addressed documents and writes the stamp only. Every
    addressed document is in the after-set, changed or not.
    """
    adopted = _is_noop(documents, plan_documents(documents, patches))
    stamped = AttributePatch("", set={LAST_MODIFIER_ATTR: dict(stamp)})
    written = plan_documents(documents, (stamped,) if adopted else (*patches, stamped))
    changed = {item.path for item in written}
    by_path = {document.path: document for document in documents}
    kept = tuple(
        PlannedDocument(
            path=path, before=by_path[path].digest, after=by_path[path].digest, data=None
        )
        for path in _addressed_paths(documents, patches)
        if path in by_path and path not in changed
    )
    outcome = OUTCOME_ADOPTED if adopted else OUTCOME_EXECUTED
    return _Prepared(outcome, verdicts, (*kept, *written), patches)


def _report_plan(report: Callable[[str], None], prepared: _Prepared) -> None:
    _report_classes(report, prepared.patches, prepared.verdicts)
    _report_documents(report, prepared)


def _report_documents(
    report: Callable[[str], None], prepared: _Prepared, *, outcome_label: str = "outcome"
) -> None:
    for item in prepared.documents:
        action = "keep" if item.before == item.after else "write"
        report(f"{action} {item.path}{' (consolidated image)' if item.image else ''}")
    report(f"{outcome_label}: {prepared.outcome}")


_V3_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.V3_GROUP,
        MetadataDocumentKind.V3_ARRAY,
        MetadataDocumentKind.V3_UNPARSED,
    }
)


_V2_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.V2_GROUP,
        MetadataDocumentKind.V2_ARRAY,
        MetadataDocumentKind.V2_ATTRS,
        MetadataDocumentKind.V2_CONSOLIDATED,
    }
)


def _imaged_groups(documents: Mapping[str, MetadataDocument], zarr_format: int) -> list[str]:
    """Return the path of each group that carries a consolidated image, deepest first, root last."""
    groups: list[str] = []
    for path, document in documents.items():
        if path.split("/", 1)[0] == CONTROL_DIRNAME:
            continue
        node, name = posixpath.dirname(path), posixpath.basename(path)
        if zarr_format == 2:
            if name == _V2_IMAGE:
                groups.append(node)
            continue
        if name != _V3_NODE or document.kind != MetadataDocumentKind.V3_GROUP:
            continue
        try:
            content = json.loads(document.raw)
        except (ValueError, RecursionError):
            continue
        if isinstance(content, dict) and isinstance(content.get(_CONSOLIDATED_FIELD), dict):
            groups.append(node)
    return sorted(groups, key=lambda node: (-(node.count("/") + 1 if node else 0), node))


def _group_image(
    documents: Mapping[str, MetadataDocument], node: str, zarr_format: int
) -> PlannedDocument | None:
    """Return the image of group `node` rebuilt from its subtree, or `None` when its bytes match."""
    path = posixpath.join(node, _V2_IMAGE if zarr_format == 2 else _V3_NODE)
    if node:
        prefix = f"{node}/"
        subtree = {
            p.removeprefix(prefix): d.raw for p, d in documents.items() if p.startswith(prefix)
        }
        try:
            data = build_consolidated_image(subtree, zarr_format)
        except (ValueError, RecursionError) as exc:
            raise MigrationPlanError(
                f"the consolidated image of group {node!r} cannot be rebuilt: {exc}"
            ) from exc
    else:
        data = _rebuilt_image(documents, zarr_format)
    if data == documents[path].raw:
        return None
    return PlannedDocument(
        path=path,
        before=documents[path].digest,
        after=metadata_document_digest(data),
        data=data,
        image=not node,
    )


def _mixed_formats(documents: Iterable[MetadataDocument]) -> tuple[str, str] | None:
    """Return one v3 and one v2 document path when the documents hold both formats, else `None`."""
    nodes = [doc for doc in documents if doc.path.split("/", 1)[0] != CONTROL_DIRNAME]
    v3 = next((doc.path for doc in nodes if doc.kind in _V3_KINDS), None)
    v2 = next((doc.path for doc in nodes if doc.kind in _V2_KINDS), None)
    return None if v3 is None or v2 is None else (v3, v2)


def _refreshed_image(
    product: str, documents: Sequence[MetadataDocument]
) -> tuple[PlannedDocument, ...] | None:
    """Return each group image that differs from its rebuilt bytes, child images first.

    Returns `()` when every image is current and `None` when no group carries one.

    Raises:
        MetadataConsolidationRefusedError: The store holds Zarr v3 and v2 metadata.
        MigrationPlanError: The store has no root group, or an image cannot be built.
    """
    mixed = _mixed_formats(documents)
    if mixed is not None:
        v3, v2 = mixed
        raise MetadataConsolidationRefusedError(
            Message(
                "The product {product} holds both Zarr v3 and v2 metadata, for example "
                "{v3_path} and {v2_path}, so its consolidated image is not refreshed. Finish "
                "or re-run the interrupted {upgrade} first.",
                product=product,
                v3_path=v3,
                v2_path=v2,
                upgrade=_UPGRADE_COMMAND,
            )
        )
    by_path = {document.path: document for document in documents}
    zarr_format = _zarr_format(by_path)
    groups = _imaged_groups(by_path, zarr_format)
    if not groups:
        return None
    planned = (_group_image(by_path, node, zarr_format) for node in groups)
    return tuple(item for item in planned if item is not None)

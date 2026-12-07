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

"""The contract between a Zarr metadata revision and the executor that applies it.

A Zarr metadata revision reads a `StoreView` and returns a `ZarrMetadataPlan`. The
executor owns every read and write. A plan changes node attributes only, so a metadata
revision never moves or rewrites a chunk. Plugins import these names from `firecube.plugin_sdk`.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Any, Literal, Protocol

from firecube.core.zarr.metadata_documents import ABSENT, NodeView

__all__ = [
    "ABSENT",
    "AppliedMetadataRevision",
    "AttributePatch",
    "NodeView",
    "ReleaseRecord",
    "StoreView",
    "ZarrMetadataPlan",
    "ZarrMetadataRevision",
]


def _node_path(path: str) -> str:
    """Spell a node path without leading or trailing slashes; `""` and `"/"` name the root."""
    if not isinstance(path, str):
        raise TypeError(f"a node path is a string, not {type(path).__name__}")
    return path.strip("/")


_DONE = object()


def _non_json_type(value: object) -> str | None:
    """Name the first part of `value` that JSON cannot carry, or return `None`.

    NaN, Infinity and a NumPy subclass of `float` or `str` count as non-JSON. Walk with an explicit stack, so nesting depth never reaches the recursion limit. A
    container that holds itself is a cycle. A container shared twice without a cycle is fine.
    """
    # Each frame is the iterator over one open container; `path` holds those containers' ids.
    path: set[int] = set()
    frames: list[tuple[int, Iterator[object]]] = []

    def open_container(container: object) -> str | None:
        if id(container) in path:
            return "cycle"
        if isinstance(container, dict):
            keys = [k for k in container if not isinstance(k, str)]
            if keys:
                return f"{type(keys[0]).__name__} key"
            items: Iterator[object] = iter(container.values())
        else:
            items = iter(container)  # type: ignore[call-overload]
        path.add(id(container))
        frames.append((id(container), items))
        return None

    def check(item: object) -> str | None:
        if type(item) is float and not math.isfinite(item):
            return f"non-finite float ({item})"
        if isinstance(item, (str, float)) and type(item) not in (str, float):
            return type(item).__name__
        if item is None or isinstance(item, (str, int, float, bool)):
            return None
        if isinstance(item, (list, tuple, dict)):
            return open_container(item)
        return type(item).__name__

    found = check(value)
    while found is None and frames:
        owner, items = frames[-1]
        item = next(items, _DONE)
        if item is _DONE:
            frames.pop()
            path.discard(owner)
        else:
            found = check(item)
    return found


@dataclass(frozen=True)
class AttributePatch:
    """Set and remove attributes of one node.

    Keys outside `set` and `remove` keep their values. A key that `set` adds goes last.

    Attributes:
        node_path: The node path, `""` for the root group. Leading and trailing slashes are dropped.
        set: Attribute names and the JSON values to give them.
        remove: Attribute names to drop. A name the node lacks is ignored.

    Raises:
        TypeError: `set` is not a mapping with string keys, a `set` value is not JSON, or
            `remove` holds a non-string.
        ValueError: A name is both in `set` and in `remove`.

    Examples:
        Set a title on the root group and drop a comment from an array:

            (
                AttributePatch("", set={"title": "Daily rainfall"}),
                AttributePatch("precip", remove=("comment",)),
            )
    """

    node_path: str
    set: Mapping[str, Any] = field(default_factory=dict)
    remove: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.set, Mapping) or not all(isinstance(k, str) for k in self.set):
            raise TypeError("AttributePatch.set must be a mapping with string keys")
        for name, value in self.set.items():
            bad = _non_json_type(value)
            if bad:
                raise TypeError(f"attribute {name!r} is not JSON: it holds a {bad}")
        remove = (self.remove,) if isinstance(self.remove, str) else tuple(self.remove)
        if not all(isinstance(name, str) for name in remove):
            raise TypeError("AttributePatch.remove must hold attribute names")
        overlap = sorted(set(self.set) & set(remove))
        if overlap:
            raise ValueError(f"attributes both set and removed: {', '.join(overlap)}")
        object.__setattr__(self, "node_path", _node_path(self.node_path))
        object.__setattr__(self, "set", MappingProxyType(dict(self.set)))
        object.__setattr__(self, "remove", remove)


ZarrMetadataPlan = tuple[AttributePatch, ...]
"""The changes a Zarr metadata revision plans, applied in order.

An `AttributePatch` is the only change a plan can hold. Two patches of one node
apply one after the other.
"""


@dataclass(frozen=True)
class AppliedMetadataRevision:
    """A Zarr metadata revision that a completed run applied to the product before a release.

    Attributes:
        id: The metadata revision id.
        distribution: The distribution that shipped it.
        version: The version of that distribution.
        run: The id of the run that applied it.
    """

    id: str
    distribution: str
    version: str
    run: str


@dataclass(frozen=True)
class ReleaseRecord:
    """A named release of a product: one snapshot, one inventory and one artifact or set of pins.

    Attributes:
        version: The release name, kept verbatim. Firecube only requires it to be unique.
        created_at: Unix time in seconds when the release was created.
        kind: `"copied"` when an artifact holds the bytes, `"pinned"` when object versions do.
        snapshot: The id of the coherent metadata snapshot the release names.
        inventory: The id of the inventory the release records.
        artifact: The URI of the artifact of a copied release, or `None` for a pinned one.
        metadata_revisions: The metadata revisions applied to the product, oldest first.
        note: The free text given at creation, or `None`.
        created_by_run: The id of the maintenance run that created the release.
    """

    version: str
    created_at: float
    kind: Literal["copied", "pinned"]
    snapshot: str
    inventory: str
    artifact: str | None
    metadata_revisions: tuple[AppliedMetadataRevision, ...]
    note: str | None
    created_by_run: str


class StoreView:
    """A read-only view of a store's metadata, as one metadata snapshot captured it.

    The executor builds it from the snapshot it takes before a step plans, so the
    plan and the run's journal see the same documents. Paths have no leading or
    trailing slash, and `""` is the root group.

    Args:
        nodes: The parsed nodes of the store.
        release: The product's current release, or `None` when it has none.
        now: The time the executor started the run, timezone-aware.

    Raises:
        ValueError: Two nodes share a path.
    """

    __slots__ = ("_nodes", "_now", "_release")

    def __init__(
        self, nodes: Iterable[NodeView], *, release: ReleaseRecord | None, now: datetime
    ) -> None:
        by_path: dict[str, NodeView] = {}
        for node in nodes:
            if node.path in by_path:
                raise ValueError(f"two nodes share the path {node.path!r}")
            by_path[node.path] = node
        self._nodes = MappingProxyType(dict(sorted(by_path.items())))
        self._release = release
        self._now = now

    @property
    def release(self) -> ReleaseRecord | None:
        """The product's current release, or `None` when it has none."""
        return self._release

    @property
    def now(self) -> datetime:
        """The time the executor started the run, timezone-aware."""
        return self._now

    def _node(self, path: str, node_type: str) -> NodeView:
        key = _node_path(path)
        node = self._nodes.get(key)
        if node is None or node.node_type != node_type:
            raise KeyError(f"the store has no {node_type} at {key!r}")
        return node

    def group(self, path: str) -> NodeView:
        """Return the group at `path`.

        Raises:
            KeyError: No group stands at `path`.
        """
        return self._node(path, "group")

    def array(self, path: str) -> NodeView:
        """Return the array at `path`.

        Raises:
            KeyError: No array stands at `path`.
        """
        return self._node(path, "array")

    def nodes(self) -> Iterator[NodeView]:
        """Yield every group and array of the store, sorted by path."""
        return iter(self._nodes.values())


class ZarrMetadataRevision(Protocol):
    """A Zarr metadata revision a plugin ships: a recorded change to metadata documents only.

    The executor applies a metadata revision once per store under an exclusive claim.
    It refuses to apply the same metadata revision again at another distribution version.
    Only `depends_on` orders metadata revisions. A metadata revision never creates a release.

    Attributes:
        id: The metadata revision's name, unique among installed ones, for example
            `"my-plugin:0.1.0-0.1.1"`.
        depends_on: The ids of metadata revisions the store must have applied first.
        descriptive_keys: Attribute names the metadata revision declares descriptive, beyond
            the built-in list. They cannot make a reserved or interpretation attribute descriptive.

    Examples:
        A metadata revision that titles the root group:

            class AddTitle:
                id = "my-plugin:add-title"
                depends_on = ()
                descriptive_keys = frozenset()

                def plan(self, view):
                    return (AttributePatch("", set={"title": "Daily rainfall"}),)
    """

    id: str
    depends_on: tuple[str, ...]
    descriptive_keys: Collection[str]

    def plan(self, view: StoreView) -> ZarrMetadataPlan:
        """Return the changes the metadata revision makes to the store `view` shows.

        Read only `view`: no I/O, no clock, no randomness. The same view must give the same plan.

        Args:
            view: The store's metadata before the metadata revision.

        Returns:
            The attribute patches, applied in order.
        """
        ...


@dataclass(frozen=True)
class InstalledZarrMetadataRevision:
    """A Zarr metadata revision that an installed distribution offers.

    Attributes:
        id: The metadata revision id, as its entry point names it.
        create: Builds the metadata revision from the run's options.
        distribution: The name of the distribution that installs it, or `None`.
        version: The version of that distribution, or `None`.
    """

    id: str
    create: Callable[[Mapping[str, Any]], ZarrMetadataRevision]
    distribution: str | None
    version: str | None

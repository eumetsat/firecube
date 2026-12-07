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

"""Hold a rechunk source to its pin, and admit only a complete source.

A source is pinned by its newest inventoried metadata snapshot or by a pinned release.
The pin whose snapshot was taken last wins, so a stale pin never shadows a newer one.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

from firecube.core.controlplane.releases import RELEASE_KIND_PINNED
from firecube.core.controlplane.types import CONTROL_DIRNAME
from firecube.core.errors import ConfigurationError, Message, Operation
from firecube.maintenance.zarr.rechunk.errors import RechunkRefusedError, RechunkVerificationError
from firecube.maintenance.zarr.rechunk.journal import (
    COMPLETENESS_PREFIX,
    RECHUNK_RUN_PREFIX,
    _pin_text,
    _read_completeness,
)
from firecube.maintenance.zarr.rechunk.source import _is_control, _zarr_documents

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.types import Inventory
    from firecube.core.product.open import Product
    from firecube.maintenance.zarr.upgrade import UpgradeMap

_GUARANTEE_INVENTORY: Final = "inventory"
_GUARANTEE_VERSIONS: Final = "versions"


def _take_snapshot(product_uri: str) -> Operation:
    """Name the command that pins the source: a metadata snapshot with an inventory."""
    return Operation("take_snapshot", target=product_uri, inventory=True)


@dataclass(frozen=True)
class _Pin:
    """A candidate pin: a pinned release or an inventoried snapshot, and where its snapshot sits."""

    position: int
    release: str
    snapshot: str
    kind: str
    inventory_id: str


@dataclass(frozen=True)
class _Guarantee:
    """The pin a rechunk holds its source to.

    `release` is empty when an inventoried snapshot pins the source.
    """

    release: str
    snapshot: str
    kind: str
    inventory_id: str
    inventory: Inventory

    @property
    def pin(self) -> str:
        """The pin as a phrase: its release, or else its snapshot."""
        return _pin_text(self.release, self.snapshot)


def _product_objects(inventory: Inventory) -> dict[str, tuple[int, str | None, str | None]]:
    control = f"{CONTROL_DIRNAME}/"
    return {
        item.key: (item.size, item.digest, item.version_id)
        for item in inventory.objects
        if not item.key.startswith(control) and not item.delete_marker
    }


def _no_guarantee(product_uri: str, detail: str | Message) -> Message:
    return Message(
        "The source {product_uri} cannot be read under a stated guarantee: {detail} A "
        "rechunk reads a source that its newest metadata snapshot with an inventory or a "
        "pinned release pins: run {take} first.",
        product_uri=product_uri,
        detail=detail,
        take=_take_snapshot(product_uri),
    )


def _pins(manager: ChunkManager, label: str) -> list[_Pin]:
    """Return every pin of the source: each snapshot with an inventory and each pinned release.

    A later snapshot without an inventory does not unpin an older one: the live-metadata
    check refuses it if the metadata moved. A release's snapshot never carries an
    inventory, so no two pins tie.

    Raises:
        RechunkRefusedError: A pinned release names a snapshot the product has no record of.
    """
    records = manager.list_snapshots(label)
    position = {record.snapshot_id: index for index, record in enumerate(records)}
    for release in manager.list_releases(label):
        if release.kind == RELEASE_KIND_PINNED and release.snapshot not in position:
            raise RechunkRefusedError(
                Message(
                    "The pinned release {version!r} names snapshot {snapshot}, which the "
                    "product has no record of.",
                    version=release.version,
                    snapshot=release.snapshot,
                )
            )
    pins = [
        _Pin(position[record.snapshot_id], "", record.snapshot_id, _GUARANTEE_INVENTORY, inventory)
        for record in records
        if (inventory := record.inventory) is not None
    ]
    pins += [
        _Pin(
            position[release.snapshot],
            release.version,
            release.snapshot,
            _GUARANTEE_VERSIONS,
            release.inventory,
        )
        for release in manager.list_releases(label)
        if release.kind == RELEASE_KIND_PINNED
    ]
    return pins


def _guarantee(source: Product, recorded: tuple[str, str] | None = None) -> _Guarantee:
    """Return the pin that holds the source and its inventory; refuse a source with none.

    *recorded* is the release and snapshot an output journal pinned. When a pin of the
    source still matches it, that pin holds the source, so a resume keeps its pin; else
    the pin whose snapshot was taken last does.

    Raises:
        ConfigurationError: No snapshot with an inventory and no pinned release.
        RechunkRefusedError: Object versions on a driver that cannot read them, or live
            metadata that differs from the pin's snapshot.
    """
    from firecube.core.filesystem.protocol import ObjectVersions

    manager, label = source.manager, source.label
    product_uri = source.identity.product_uri.to_str()
    pins = _pins(manager, label)
    pin = next((p for p in pins if (p.release, p.snapshot) == recorded), None)
    if pin is None:
        pin = max(pins, key=lambda candidate: candidate.position, default=None)
    if pin is None:
        raise ConfigurationError(
            _no_guarantee(
                product_uri, "it has no metadata snapshot with an inventory and no pinned release."
            )
        )
    if pin.kind == _GUARANTEE_VERSIONS and ObjectVersions not in source.session.fs().capabilities():
        raise RechunkRefusedError(
            _no_guarantee(
                product_uri,
                Message(
                    "its pinned release {version!r} records object versions, and the storage "
                    "driver {driver} cannot read an object by version.",
                    version=pin.release,
                    driver=source.session.driver.driver,
                ),
            )
        )
    guarantee = _Guarantee(
        release=pin.release,
        snapshot=pin.snapshot,
        kind=pin.kind,
        inventory_id=pin.inventory_id,
        inventory=manager.read_inventory(label, pin.inventory_id),
    )
    _require_pinned_documents(manager, label, guarantee, product_uri)
    return guarantee


def _require_pinned_documents(
    manager: ChunkManager, label: str, guarantee: _Guarantee, product_uri: str
) -> None:
    """Refuse a source whose live metadata documents differ from its pin's snapshot.

    Raises:
        RechunkRefusedError: A document was added, removed or changed since the snapshot.
    """
    recorded = {
        entry.path: entry.digest
        for entry in manager.read_snapshot(label, guarantee.snapshot).documents
    }
    live = {
        document.path: document.digest for document in manager.enumerate_metadata_documents(label)
    }
    listed = sorted(
        path for path in recorded.keys() | live.keys() if recorded.get(path) != live.get(path)
    )
    if not listed:
        return
    raise RechunkRefusedError(
        Message(
            "The metadata of {product_uri} changed since its {pin}, first at {document}: "
            "{count} documents differ. Run {take} before the rechunk.",
            product_uri=product_uri,
            pin=guarantee.pin,
            document=listed[0],
            count=len(listed),
            take=_take_snapshot(product_uri),
        ),
        paths=tuple(listed),
    )


def _check_guarantee(source: Product, guarantee: _Guarantee) -> tuple[str, ...]:
    """Compare the live source with its pin; return one sentence per difference.

    An inventory pin hashes every object outside the control plane, each in bounded
    blocks. A pinned release lists the bucket's versions.
    """
    recorded = _product_objects(guarantee.inventory)
    if guarantee.kind == _GUARANTEE_INVENTORY:
        live_inventory = source.manager.take_digest_inventory(source.label, control_plane=False)
        live = {key: value[:2] for key, value in _product_objects(live_inventory).items()}
        expected = {key: value[:2] for key, value in recorded.items()}
    else:
        live = _latest_versions(source)
        expected = {key: value[2] for key, value in recorded.items()}
    lost = sorted(set(expected) - set(live))
    added = sorted(set(live) - set(expected))
    changed = sorted(key for key in set(expected) & set(live) if expected[key] != live[key])
    details = [f"The source object {key!r} changed since {guarantee.pin}." for key in changed]
    details += [f"The source object {key!r} is gone since {guarantee.pin}." for key in lost]
    details += [f"The source object {key!r} was added since {guarantee.pin}." for key in added]
    return tuple(details)


def _latest_versions(source: Product) -> dict[str, Any]:
    """Return the current version id of each source object outside the control plane."""
    from firecube.core.filesystem.publication import is_publication_temp

    fs = cast(Any, source.session.fs())
    root = source.identity.product_uri
    prefix = f"{root.path.strip('/')}/" if root.path.strip("/") else ""
    latest: dict[str, Any] = {}
    for entry in fs.list_versions(root):
        if entry.is_latest is None:
            raise RechunkVerificationError(
                Message(
                    "The version listing of {product_uri} does not say which version is current.",
                    product_uri=root.to_str(),
                ),
                details=(),
            )
        if not entry.is_latest or entry.is_delete_marker or not entry.key.startswith(prefix):
            continue
        key = entry.key[len(prefix) :]
        if _is_control(key) or is_publication_temp(key):
            continue
        latest[key] = entry.version_id
    return latest


def _apply_upgrade(documents: Mapping[str, str], upgrade: UpgradeMap) -> dict[str, str] | None:
    """Return *documents* after one completed upgrade, or `None` when it does not follow them.

    Every document the upgrade deleted must be in *documents* with the digest the upgrade
    recorded as its before state, and no document it created may already be there.
    """
    if any(documents.get(path) != before for path, before in upgrade.deleted.items()):
        return None
    kept = {path: digest for path, digest in documents.items() if path not in upgrade.deleted}
    if kept.keys() & upgrade.created.keys():
        return None
    return kept | dict(upgrade.created)


def _require_complete_source(source: Product) -> None:
    """Refuse a source that a rechunk wrote, unless it holds a completeness record it still matches.

    A record still matches when the live documents equal its documents, or equal them
    after the completed upgrade runs of the source replaced its Zarr v2 documents. Each
    upgrade must delete documents that hold the digests the record chain holds, so an
    export edited before its upgrade does not match. An upgraded export is therefore a
    source once a snapshot with an inventory pins it.

    Raises:
        RechunkRefusedError: The source is a rechunk target without a completeness record,
            or its documents no longer match the record's digests.
    """
    from firecube.maintenance.zarr.upgrade import completed_upgrades

    manager, label = source.manager, source.label
    product_uri = source.identity.product_uri.to_str()
    if not manager._list_run_journals(label, prefix=RECHUNK_RUN_PREFIX):
        return
    records = manager._list_run_journals(label, prefix=COMPLETENESS_PREFIX)
    live = {
        document.path: document.digest
        for document in _zarr_documents(manager.enumerate_metadata_documents(label))
    }
    upgrades = completed_upgrades(manager, label)
    for record_id in records:
        record = _read_completeness(manager, label, record_id)
        if record is None:
            continue
        documents = dict(record["documents"])
        if documents == live:
            return
        for upgrade in upgrades:
            moved = _apply_upgrade(documents, upgrade)
            if moved is None:
                break
            documents = moved
            if documents == live:
                return
    raise RechunkRefusedError(
        Message(
            "The source {product_uri} was written by a rechunk that holds no completeness "
            "record matching its documents: the copy stopped before it verified, or its "
            "documents changed since. Run the rechunk that writes it again.",
            product_uri=product_uri,
        )
    )

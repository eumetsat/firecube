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

"""Hold a rechunk source to its current release, and admit only a complete source."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

from firecube.core.controlplane.types import CONTROL_DIRNAME
from firecube.core.errors import CommandName, Message, Param
from firecube.maintenance.zarr.rechunk.errors import RechunkRefusedError, RechunkVerificationError
from firecube.maintenance.zarr.rechunk.journal import (
    COMPLETENESS_PREFIX,
    RECHUNK_RUN_PREFIX,
    _read_completeness,
)
from firecube.maintenance.zarr.rechunk.source import _is_control, _zarr_documents

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.controlplane.types import Inventory
    from firecube.core.product.open import Product

_GUARANTEE_INVENTORY: Final = "inventory"
_GUARANTEE_VERSIONS: Final = "versions"
# Release retention kinds (release_retention.py) and the guarantee each gives.
_KIND_INVENTORY: Final = "inventory"
_KIND_ZIP: Final = "zip"
_KIND_VERSIONS: Final = "s3-versions"


@dataclass(frozen=True)
class _Guarantee:
    release: str
    snapshot: str
    kind: str
    inventory_id: str
    inventory: Inventory


def _product_objects(inventory: Inventory) -> dict[str, tuple[int, str | None, str | None]]:
    control = f"{CONTROL_DIRNAME}/"
    return {
        item.key: (item.size, item.digest, item.version_id)
        for item in inventory.objects
        if not item.key.startswith(control) and not item.delete_marker
    }


def _refuse_no_guarantee(product_uri: str, detail: str | Message) -> RechunkRefusedError:
    return RechunkRefusedError(
        Message(
            "The source {product_uri} cannot be read under a stated guarantee: {detail} A "
            "rechunk reads a source whose current release records a digest inventory or "
            "object versions: run {release} with {inventory} or {retain_versions} first.",
            product_uri=product_uri,
            detail=detail,
            release=CommandName(("release", "create"), "create_release_for_product"),
            inventory=Param("inventory"),
            retain_versions=Param("retain_versions"),
        )
    )


def _guarantee(source: Product) -> _Guarantee:
    """Return the source's current release and what it holds the source to; refuse otherwise.

    Raises:
        RechunkRefusedError: No current release, a release without an inventory or object
            versions, object versions on a driver that cannot read them, or live metadata
            that differs from the release's snapshot.
    """
    from firecube.core.filesystem.protocol import ObjectVersions

    manager, label = source.manager, source.label
    product_uri = source.identity.product_uri.to_str()
    release = manager.current_release(label)
    if release is None:
        raise _refuse_no_guarantee(product_uri, "it has no current release.")
    retention = release.retention or {}
    kind = retention.get("kind")
    inventory_id = retention.get("inventory")
    if kind not in (_KIND_INVENTORY, _KIND_ZIP, _KIND_VERSIONS) or not isinstance(
        inventory_id, str
    ):
        raise _refuse_no_guarantee(
            product_uri,
            Message(
                "its current release {version!r} records no inventory.", version=release.version
            ),
        )
    guarantee = _GUARANTEE_VERSIONS if kind == _KIND_VERSIONS else _GUARANTEE_INVENTORY
    if (
        guarantee == _GUARANTEE_VERSIONS
        and ObjectVersions not in source.session.fs().capabilities()
    ):
        raise _refuse_no_guarantee(
            product_uri,
            Message(
                "its current release {version!r} records object versions, and the storage "
                "driver {driver} cannot read an object by version.",
                version=release.version,
                driver=source.session.driver.driver,
            ),
        )
    inventory = manager.read_inventory(label, inventory_id)
    _require_release_documents(manager, label, release, product_uri)
    return _Guarantee(
        release=release.version,
        snapshot=release.snapshot,
        kind=guarantee,
        inventory_id=inventory_id,
        inventory=inventory,
    )


def _require_release_documents(
    manager: ChunkManager, label: str, release: StoredRelease, product_uri: str
) -> None:
    verification = manager.verify_release(label, release.version)
    if verification.matches:
        return
    listed = sorted((*verification.added, *verification.removed, *verification.changed))
    raise RechunkRefusedError(
        Message(
            "The metadata of {product_uri} changed since its current release {version!r}, "
            "first at {document}: {count} documents differ. Create a new release with "
            "{release} before the rechunk.",
            product_uri=product_uri,
            version=release.version,
            document=listed[0],
            count=len(listed),
            release=CommandName(("release", "create"), "create_release_for_product"),
        ),
        paths=tuple(listed),
    )


def _check_guarantee(source: Product, guarantee: _Guarantee) -> tuple[str, ...]:
    """Compare the live source with its release; return one sentence per difference.

    An inventory release hashes every object outside the control plane, each in
    bounded blocks. A version release lists the bucket's versions.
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
    details = [
        f"The source object {key!r} changed since release {guarantee.release!r}." for key in changed
    ]
    details += [
        f"The source object {key!r} is gone since release {guarantee.release!r}." for key in lost
    ]
    details += [
        f"The source object {key!r} was added since release {guarantee.release!r}." for key in added
    ]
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


def _require_complete_source(source: Product) -> None:
    """Refuse a source that a rechunk wrote, unless it holds a completeness record it still matches.

    Raises:
        RechunkRefusedError: The source is a rechunk target without a completeness record,
            or its documents no longer match the record's digests.
    """
    manager, label = source.manager, source.label
    product_uri = source.identity.product_uri.to_str()
    if not manager.list_run_journals(label, prefix=RECHUNK_RUN_PREFIX):
        return
    records = manager.list_run_journals(label, prefix=COMPLETENESS_PREFIX)
    live = {
        document.path: document.digest
        for document in _zarr_documents(manager.enumerate_metadata_documents(label))
    }
    for record_id in records:
        record = _read_completeness(manager, label, record_id)
        if record is not None and record["documents"] == live:
            return
    raise RechunkRefusedError(
        Message(
            "The source {product_uri} was written by a rechunk that holds no completeness "
            "record matching its documents: the copy stopped before it verified, or its "
            "documents changed since. Run the rechunk that writes it again.",
            product_uri=product_uri,
        )
    )

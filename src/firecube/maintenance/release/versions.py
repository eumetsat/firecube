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

"""Pin the object versions of a release, and verify them.

`take_version_inventory` records the version id of every object of an S3 product on
a versioned bucket instead of copying bytes. `preflight_version_inventory` makes its
refusals before the run writes. `verify_versions` checks the bucket settings and the
listed versions of a pinned release.
"""

from __future__ import annotations

import random
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast

from firecube.core.controlplane.inventories import excluded_from_inventory
from firecube.core.controlplane.types import (
    INVENTORY_KIND_S3_VERSIONS,
    Inventory,
    InventoryObject,
)
from firecube.core.errors import ManifestError, Message, Param
from firecube.core.filesystem.protocol import ObjectVersion, ObjectVersions
from firecube.core.filesystem.publication import is_publication_temp
from firecube.maintenance.release.errors import ReleaseRefusedError
from firecube.maintenance.release.verify import (
    KIND_VERSIONS,
    ObjectVerification,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.storage.session import StorageSession


def _versioned_filesystem(
    session: StorageSession, *, version: str, creating: bool = True
) -> ObjectVersions:
    """Return the session's filesystem when it reports `ObjectVersions`.

    Raises:
        ReleaseRefusedError: The driver does not report it: the product is not on s3 or
            the driver is not fsspec. The message names the pinning flag only when
            `creating`.
    """
    fs = session.fs()
    if ObjectVersions not in fs.capabilities():
        if creating:
            text = (
                "{retain_versions} needs an s3 product on the fsspec storage driver, and "
                "the driver {driver} on {product_uri} does not list object versions."
            )
        else:
            text = (
                "A pinned release needs an s3 product on the fsspec storage driver, and "
                "the driver {driver} on {product_uri} does not list object versions."
            )
        raise ReleaseRefusedError(
            Message(
                text,
                retain_versions=Param("retain_versions"),
                driver=session.driver.driver,
                product_uri=session.product.product_uri.to_str(),
            ),
            version=version,
        )
    return cast(ObjectVersions, fs)


def _rule_prefix(rule: Mapping[str, Any]) -> str:
    """Return the key prefix a lifecycle rule is limited to; "" when it covers the bucket.

    A filter by tag or size alone limits no prefix. The legacy top-level `Prefix`
    counts only when the rule has no `Filter`.
    """
    rule_filter = rule.get("Filter")
    if rule_filter is None:
        return str(rule.get("Prefix") or "")
    if "And" in rule_filter:
        return str(rule_filter["And"].get("Prefix") or "")
    return str(rule_filter.get("Prefix") or "")


def _expiring_noncurrent_rule(lifecycle: Mapping[str, Any], product_prefix: str) -> str | None:
    """Return the id of the first rule that expires noncurrent versions of the product.

    A rule counts when it is enabled, has `NoncurrentVersionExpiration` and its prefix
    overlaps `product_prefix`. A tag or size filter overlaps. A rule with no id gives "".
    """
    for rule in lifecycle.get("Rules", []):
        if rule.get("Status") != "Enabled" or "NoncurrentVersionExpiration" not in rule:
            continue
        prefix = _rule_prefix(rule)
        if product_prefix.startswith(prefix) or prefix.startswith(product_prefix):
            return str(rule.get("ID", ""))
    return None


def _product_prefix(product_path: str) -> str:
    """Return the key prefix of the product: its path with one trailing slash, or "" at the root."""
    stripped = product_path.strip("/")
    return f"{stripped}/" if stripped else ""


def _no_usable_id(entry: ObjectVersion) -> bool:
    return entry.version_id is None or entry.version_id in {"", "null"}


def _version_inventory(
    session: StorageSession, *, version: str, exclude_run: str | None = None
) -> Inventory:
    """List the versions below the product and return the inventory of its current objects.

    The listing is not atomic on any backend, so the inventory is coherent only
    while the operator keeps every writer of the product stopped. The release
    holds the exclusive maintenance claim, which excludes firecube's own writers
    and nothing else.

    A key counts when its entry with `is_latest` is an object. A key whose latest
    entry is a delete marker is recorded as a delete marker, not an object. A key
    with only older entries has no latest entry and is not listed: it was deleted
    at the cut. The keys `excluded_from_inventory` leaves out are not listed, the
    records of run `exclude_run` among them.

    Raises:
        ReleaseRefusedError: The driver reports no object versions, the bucket's
            versioning is not enabled, the store does not say which entry is
            latest, or a current object has no usable version id.
        ManifestError: A key cannot be recorded literally.
    """
    fs = _versioned_filesystem(session, version=version)
    product_root = session.product.product_uri
    state = fs.bucket_versioning(product_root)
    if state != "enabled":
        raise ReleaseRefusedError(
            Message(
                "The bucket of {product_uri} has versioning {state}. {retain_versions} needs "
                "it enabled: an object written without it has no version id to record.",
                product_uri=product_root.to_str(),
                state=state,
                retain_versions=Param("retain_versions"),
            ),
            version=version,
        )
    lifecycle = fs.lifecycle(product_root)
    if lifecycle is None:
        raise ReleaseRefusedError(
            Message(
                "The lifecycle of the bucket of {product_uri} cannot be read, so {retain_versions} "
                "cannot tell whether it expires the pinned versions. Grant "
                "s3:GetLifecycleConfiguration on the bucket, then run again.",
                product_uri=product_root.to_str(),
                retain_versions=Param("retain_versions"),
            ),
            version=version,
        )
    expiring = _expiring_noncurrent_rule(lifecycle, _product_prefix(product_root.path))
    if expiring is not None:
        raise ReleaseRefusedError(
            Message(
                "The lifecycle rule {rule_id!r} of the bucket of {product_uri} expires "
                "noncurrent versions, so the versions {retain_versions} pins would be deleted. "
                "Disable the rule or limit it to another prefix, then run again.",
                rule_id=expiring,
                product_uri=product_root.to_str(),
                retain_versions=Param("retain_versions"),
            ),
            version=version,
        )
    entries = fs.list_versions(product_root)
    if any(entry.is_latest is None for entry in entries):
        raise ReleaseRefusedError(
            Message(
                "The version listing of {product_uri} does not say which version of each "
                "key is current, so no inventory is taken.",
                product_uri=product_root.to_str(),
            ),
            version=version,
        )
    prefix = _product_prefix(product_root.path)
    latest: dict[str, ObjectVersion] = {}
    for entry in entries:
        if not entry.is_latest:
            continue
        if not entry.key.startswith(prefix):
            raise ManifestError(
                f"the version listing of {product_root.to_str()} returned {entry.key!r}, "
                "which is not an object of the product"
            )
        key = entry.key[len(prefix) :]
        if any(segment in {"", ".", ".."} for segment in key.split("/")):
            raise ManifestError(
                Message(
                    "The key {key!r} of {product_uri} has an empty, '.' or '..' segment, so it "
                    "cannot be recorded literally and no inventory is taken. Rename the object.",
                    key=entry.key,
                    product_uri=product_root.to_str(),
                )
            )
        if is_publication_temp(key):
            continue
        if key in latest:
            raise ReleaseRefusedError(
                Message(
                    "The version listing of {product_uri} marks two versions of {key!r} as "
                    "current, so no inventory is taken.",
                    product_uri=product_root.to_str(),
                    key=key,
                ),
                version=version,
            )
        if not excluded_from_inventory(product_root, key, exclude_run=exclude_run):
            latest[key] = entry
    unusable = sorted(
        key
        for key, entry in latest.items()
        if (_no_usable_id(entry) if not entry.is_delete_marker else not entry.version_id)
    )
    if unusable and latest[unusable[0]].is_delete_marker:
        raise ReleaseRefusedError(
            Message(
                "The version listing of {product_uri} returned a delete marker for {key!r} "
                "with no version id, so no inventory is taken. Run again; if the store keeps "
                "answering so, it is not reporting delete markers correctly.",
                product_uri=product_root.to_str(),
                key=unusable[0],
            ),
            version=version,
        )
    if unusable:
        raise ReleaseRefusedError(
            Message(
                "{count} current objects of {product_uri} have no usable version id, the "
                "first is {key!r}: they were written before versioning was enabled. Copy "
                "each over itself to give it one, then run again.",
                count=len(unusable),
                product_uri=product_root.to_str(),
                key=unusable[0],
            ),
            version=version,
        )
    objects = tuple(
        InventoryObject(
            key=key,
            size=0 if entry.is_delete_marker else entry.size or 0,
            version_id=entry.version_id,
            etag=entry.etag,
            delete_marker=entry.is_delete_marker,
        )
        for key, entry in sorted(latest.items())
    )
    return Inventory(
        kind=INVENTORY_KIND_S3_VERSIONS,
        objects=objects,
        bucket_versioning=state,
        lifecycle=lifecycle,
    )


def preflight_version_inventory(session: StorageSession, *, version: str) -> int:
    """Refuse a release whose product cannot pin object versions; write nothing.

    The release run lists the versions again under the claim, so this only moves the
    refusals ahead of the snapshot.

    Returns:
        The number of object versions the listing taken now would pin.

    Raises:
        ReleaseRefusedError: See `_version_inventory`.
        ManifestError: A key cannot be recorded literally.
    """
    inventory = _version_inventory(session, version=version)
    return sum(1 for item in inventory.objects if not item.delete_marker)


def take_version_inventory(
    session: StorageSession,
    manager: ChunkManager,
    product: str,
    *,
    version: str,
    report: Callable[[str], None],
    exclude_run: str | None = None,
) -> str:
    """Write the `s3-versions` inventory of the product's current objects; return its id.

    It lists the versions of the product and records the current objects and delete
    markers, leaving out the records of run `exclude_run`. It copies no bytes. The
    inventory is coherent only under the operator stop of every other writer.

    Raises:
        ReleaseRefusedError: See `_version_inventory`.
        ManifestError: A key cannot be recorded literally.
    """
    inventory = _version_inventory(session, version=version, exclude_run=exclude_run)
    inventory_id = manager.write_inventory(product, inventory)
    count = sum(1 for item in inventory.objects if not item.delete_marker)
    markers = len(inventory.objects) - count
    report(f"inventory {inventory_id} pins {count} object versions and {markers} delete markers")
    return inventory_id


def _lifecycle_changed(current: Mapping[str, Any] | None, product_prefix: str) -> bool:
    """Return whether the lifecycle now endangers the pinned versions.

    It does when the lifecycle cannot be read or a rule expires noncurrent versions of the product.
    """
    if current is None:
        return True
    return _expiring_noncurrent_rule(current, product_prefix) is not None


def verify_versions(
    session: StorageSession,
    manager: ChunkManager,
    release: StoredRelease,
    sample: int | None,
) -> ObjectVerification:
    """Check the bucket settings and the listed versions of a pinned release."""
    product = session.product.product_name
    inventory = manager.read_inventory(product, release.inventory)
    fs = _versioned_filesystem(session, version=release.version, creating=False)
    product_root = session.product.product_uri
    versioning = (
        "unchanged"
        if fs.bucket_versioning(product_root) == inventory.bucket_versioning
        else "changed"
    )
    lifecycle = (
        "changed"
        if _lifecycle_changed(fs.lifecycle(product_root), _product_prefix(product_root.path))
        else "unchanged"
    )
    listed = [item for item in inventory.objects if not item.delete_marker]
    if sample is None or sample >= len(listed):
        targets, checked = listed, "all"
    else:
        targets, checked = random.sample(listed, sample), "sample"
    lost: list[str] = []
    for item in targets:
        assert item.version_id is not None  # an s3-versions inventory entry always has one
        try:
            found = fs.head_version(product_root.join(item.key), item.version_id)
        except OSError:
            lost.append(item.key)
            continue
        if found is None or found.is_delete_marker or found.size != item.size:
            lost.append(item.key)
    return ObjectVerification(
        version=release.version,
        kind=KIND_VERSIONS,
        versioning=versioning,
        lifecycle=lifecycle,
        inventory="lost" if lost else "intact",
        lost=len(lost),
        lost_keys=tuple(sorted(lost)),
        checked=checked,
        checked_count=len(targets),
    )

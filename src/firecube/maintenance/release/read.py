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

"""List, read and verify the releases of a product, writing nothing."""

from __future__ import annotations

from typing import TYPE_CHECKING

from firecube.maintenance.release.errors import ReleaseCheck, ReleaseListing
from firecube.maintenance.release.records import to_release_record

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.core.zarr.migration import ReleaseRecord


def verify_release_for_product(
    product: Product, *, version: str | None = None, sample: int | None = None
) -> ReleaseCheck:
    """Check the artifact or the version pins of a release against the release's inventory.

    The call never reads the live cube's documents or chunks: it reads the release's
    records and its own artifact or pins. It writes nothing and takes no claim.

    Args:
        product: The open product, from `open_product`.
        version: The release to check; `None` names the current release.
        sample: Check this many randomly chosen object versions instead of all; applies
            to a release made with `--retain-versions` only.

    Raises:
        ValueError: `sample` is less than 1.
        ReleaseNotFoundError: No such release, or no current release.
        ReleaseRefusedError: The release pins object versions and the driver lists none.
        ManifestError: The release's inventory is missing.
        ControlPlaneCorruptionError: The release's record or inventory is malformed.
    """
    from firecube.maintenance.release.retention import verify_retention

    retention = verify_retention(product, version, sample=sample)
    return ReleaseCheck(version=retention.version, retention=retention)


def list_releases_for_product(product: Product) -> ReleaseListing:
    """Return every release of the product, oldest first, and the current version.

    The call writes nothing and takes no claim.

    Args:
        product: The open product, from `open_product`.
    """
    session = product.session
    manager = session.control_plane()
    label = session.product.product_name
    try:
        current = manager.current_release(label)
        return ReleaseListing(
            releases=tuple(to_release_record(item) for item in manager.list_releases(label)),
            current=None if current is None else current.version,
        )
    finally:
        manager.close()


def read_release_for_product(product: Product, *, version: str | None = None) -> ReleaseRecord:
    """Return release `version` of the product; `None` names the current release.

    Args:
        product: The open product, from `open_product`.
        version: The release to read; `None` names the current release.

    Raises:
        ReleaseNotFoundError: No such release, or no current release.
    """
    session = product.session
    manager = session.control_plane()
    try:
        return to_release_record(manager.read_release(session.product.product_name, version))
    finally:
        manager.close()

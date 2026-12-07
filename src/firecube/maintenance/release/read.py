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

"""Verify the releases of a product, writing nothing."""

from __future__ import annotations

from typing import TYPE_CHECKING

from firecube.maintenance.release.errors import ReleaseCheck

if TYPE_CHECKING:
    from firecube.core.product.open import Product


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
    from firecube.maintenance.release.verify import verify_objects

    objects = verify_objects(product, version, sample=sample)
    return ReleaseCheck(version=objects.version, objects=objects)

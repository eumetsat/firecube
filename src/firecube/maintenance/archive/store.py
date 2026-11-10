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

"""Copy a product's inventoried objects to a plain Zarr store and check the copy."""

from __future__ import annotations

from typing import TYPE_CHECKING

from firecube.core.errors import ManifestError
from firecube.maintenance.archive.errors import ArchiveConversionError, _error_text

if TYPE_CHECKING:
    from firecube.core.archive.store import StoreCopyResult
    from firecube.core.controlplane.types import Inventory
    from firecube.core.product.open import Product
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.uri import StorageUri


def copy_product_store(
    product: Product,
    inventory: Inventory,
    *,
    destination: StorageUri,
    driver: StorageDriverConfig | None = None,
) -> StoreCopyResult:
    """Copy the objects `inventory` lists from the product to an empty store at `destination`.

    The copy is verbatim and checked: every copied object is hashed and compared with
    the inventory. The call takes no claim, records no run and writes nothing to the
    product. A caller that needs a coherent cut takes the inventory under its own claim.

    Args:
        product: The open source product, from `open_product`.
        inventory: The digest inventory of the product to copy.
        destination: The root of the store to write, `file://` or `s3://`.
        driver: The storage driver settings of the destination; `None` uses the product's.

    Returns:
        The destination URI, the number of objects copied and their total size.

    Raises:
        ArchiveConversionError: The copy is refused before it writes, or it fails or
            differs from the inventory and its objects are removed. The message is the
            container's, its error the cause.
    """
    # Call-time imports, as for the converters: a test that replaces the container on its
    # module takes effect at the next call.
    from firecube.core.archive.store import copy_store
    from firecube.core.storage.transfer import session_for_uri

    target = session_for_uri(
        destination,
        driver if driver is not None else product.session.driver,
        format="zarr",
    )
    try:
        return copy_store(product.session, target, inventory)
    except (ValueError, FileExistsError, ManifestError, OSError) as exc:
        raise ArchiveConversionError(_error_text(exc), archive=destination.to_str()) from exc

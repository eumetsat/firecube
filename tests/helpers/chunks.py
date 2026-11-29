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
"""Stand-in for an open product whose manager is a fake."""

from firecube import Product
from firecube.core.product.identity import ProductIdentity
from firecube.core.product.open import Product as CoreProduct
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.session import StorageSession
from firecube.core.storage.uri import StorageUri


def bound(manager, label: str = "TEST_PRODUCT.zarr", uri=None, driver=None) -> Product:
    uri = StorageUri.parse(uri or f"file:///tmp/{label}")
    identity = ProductIdentity.from_uri(uri, "zarr", product_name=label)
    session = StorageSession(
        StorageBinding(identity=identity, driver=driver or StorageDriverConfig())
    )
    handle = CoreProduct(identity, session)
    handle._manager = manager
    return Product(handle, named=False)

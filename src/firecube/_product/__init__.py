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

"""The product handle whose methods are the ingest and maintenance commands.

Open a product with `open_product`, run a plugin into it with `ingest`, and act
through its families: `archive`, `release`, `snapshot` and `zarr`, with
`zarr.metadata` and `zarr.index`. An archive
is restored with `restore_archive`, which opens the target itself. `firecube.core`
does not import this package.
"""

from __future__ import annotations

from firecube._product.archive import ProductArchive, restore_archive
from firecube._product.product import Product, open_product
from firecube._product.release import ProductRelease
from firecube._product.snapshot import ProductSnapshot
from firecube._product.zarr import ProductZarr, ProductZarrIndex, ProductZarrMetadata

__all__ = [
    "Product",
    "ProductArchive",
    "ProductRelease",
    "ProductSnapshot",
    "ProductZarr",
    "ProductZarrIndex",
    "ProductZarrMetadata",
    "open_product",
    "restore_archive",
]

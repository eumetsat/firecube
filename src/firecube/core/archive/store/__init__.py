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

"""Verbatim store-to-store copies of a Zarr product, checked against a digest inventory.

`copy_store` copies the objects an inventory lists to an empty store, and
`copy_store_versions` the objects an `s3-versions` inventory pins, at their versions.
`check_store` compares a store with an inventory. The container is internal: the
archive engine calls it, and no archive format names it.
"""

from firecube.core.archive.store.check import StoreDifference, check_store, unexpected_keys
from firecube.core.archive.store.write import StoreCopyResult, copy_store, copy_store_versions

__all__ = [
    "StoreCopyResult",
    "StoreDifference",
    "check_store",
    "copy_store",
    "copy_store_versions",
    "unexpected_keys",
]

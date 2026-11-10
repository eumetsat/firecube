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

"""Zarr upgrade engine."""

from __future__ import annotations

from firecube.maintenance.zarr.upgrade.upgrade import (
    UpgradeMap,
    UpgradeResult,
    completed_upgrades,
    upgrade_product,
)

__all__ = [
    "UpgradeMap",
    "UpgradeResult",
    "completed_upgrades",
    "upgrade_product",
]

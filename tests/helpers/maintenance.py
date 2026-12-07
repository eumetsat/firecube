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

"""Hold a product's exclusive maintenance claim for a run id that is not the code under test."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING

from firecube.core.controlplane.types import MAINTENANCE_OP_SCRUB
from firecube.maintenance._run import MaintenanceRun

if TYPE_CHECKING:
    from firecube.core.controlplane.claims import ClaimHandle
    from firecube.core.controlplane.manager import ChunkManager


@contextmanager
def hold_exclusive_maintenance(
    manager: ChunkManager, product: str, run_id: str
) -> Iterator[ClaimHandle]:
    """Hold the exclusive maintenance claim of `product` for `run_id`, taken as a command takes it.

    The claim goes through the shared maintenance context: its admission refuses a product
    that holds another claim or an unfinished run, and the claim is verified alone once it is
    held. The block releases the claim on exit; the handle may be released earlier.

    Yields:
        The handle of the claim.

    Raises:
        ExclusiveMaintenanceRefusedError: Another claim or an unfinished run blocks the product.
    """
    run = MaintenanceRun(manager, product=product, op=MAINTENANCE_OP_SCRUB, run_id=run_id)
    # A real run takes a claim, so it upgrades a store of the old layout first.
    run.admit(upgrade=True)
    with run.claimed():
        yield run.handles[-1]

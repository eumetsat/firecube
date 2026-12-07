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

"""Run the writer threads of a rechunk, and stop them all at the first failure."""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

from firecube.core.errors import Message, ProductUnderMaintenanceError

if TYPE_CHECKING:
    from firecube.core.controlplane.claims import ClaimHandle
    from firecube.core.controlplane.manager import ChunkManager


class _Guard:
    """Stops every writer once a claim is lost, a writer fails, or the caller stops.

    `check` runs before each write: it reads both exclusive claims by name and refuses
    a run that no longer holds either.
    """

    def __init__(
        self,
        source: tuple[ChunkManager, str, ClaimHandle],
        target: tuple[ChunkManager, str, ClaimHandle],
        run_id: str,
    ) -> None:
        self._claims = (source, target)
        self._run_id = run_id
        self._lock = threading.Lock()
        self.stop = threading.Event()

    def check(self) -> None:
        if self.stop.is_set():
            raise _Stopped()
        with self._lock:
            for manager, label, handle in self._claims:
                if handle.lost:
                    self.stop.set()
                    raise ProductUnderMaintenanceError(
                        Message(
                            "Rechunk run {run_id} lost the exclusive maintenance claim "
                            "{claim_domain} of {product}; its writers stopped.",
                            run_id=self._run_id,
                            claim_domain=handle.info.domain,
                            product=label,
                        ),
                        product=label,
                        owner_id=None,
                        stale=None,
                    )
                try:
                    manager.require_exclusive_maintenance(product=label, owner_id=self._run_id)
                except Exception:
                    self.stop.set()
                    raise


class _Stopped(Exception):
    """A writer stopped because another one failed first."""


def _run_workers(guard: _Guard, busy: Sequence[Iterable[Callable[[], None]]]) -> None:
    """Run each busy worker's tasks in its own thread; stop all at the first failure.

    Each iterable yields the tasks of one worker only, lazily, so no two threads write
    one unit and no task exists before its worker reaches it.
    """

    def work(items: Iterable[Callable[[], None]]) -> None:
        try:
            for task in items:
                guard.check()
                task()
        except BaseException:
            guard.stop.set()
            raise

    if not busy:
        return
    if len(busy) == 1:
        work(busy[0])
        return
    errors: list[BaseException] = []
    with ThreadPoolExecutor(max_workers=len(busy), thread_name_prefix="rechunk") as pool:
        futures = [pool.submit(work, items) for items in busy]
        for future in futures:
            error = future.exception()
            if error is not None:
                errors.append(error)
    first = next((error for error in errors if not isinstance(error, _Stopped)), None)
    if first is not None:
        raise first
    if errors:
        raise errors[0]

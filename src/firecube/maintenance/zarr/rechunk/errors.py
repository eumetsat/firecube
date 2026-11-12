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

"""Errors and the result of a Zarr rechunk."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from firecube.core.errors import FirecubeError, Message
from firecube.core.zarr.layout import RechunkPlan

__all__ = [
    "RechunkRefusedError",
    "RechunkResult",
    "RechunkVerificationError",
]


class RechunkRefusedError(FirecubeError):
    """The source or the target refuses the rechunk; the refusal writes nothing to the source.

    Attributes:
        paths: The store-relative paths the refusal names.
    """

    def __init__(self, message: str, *, paths: tuple[str, ...] = ()) -> None:
        self.paths = paths
        super().__init__(message)


class RechunkVerificationError(RechunkRefusedError):
    """The target differs from the source, or the source left its pin; no record is written.

    Attributes:
        details: One sentence per difference, in path order.
    """

    def __init__(self, message: str, *, details: tuple[str, ...]) -> None:
        self.details = details
        super().__init__(message)


@dataclass(frozen=True)
class RechunkResult:
    """What `rechunk_product` did.

    Attributes:
        outcome: `"rechunked"`, `"already-complete"` when the target holds this copy and
            its completeness record, or `"dry-run"`.
        run_id: The run that wrote or completed the target, or `None` for a dry run.
        target_uri: The target product URI.
        product: The target's product label.
        source_release: The pinned release the copy reads, or an empty string when an
            inventoried snapshot pins the source.
        source_snapshot: The snapshot that pins the source.
        guarantee: `"inventory"` or `"versions"`: how the source is held to its pin.
        layout_digest: The resolved-layout digest of the target.
        plan: The copy plan.
        resumed_from: The interrupted or failed run whose journal the run carried on, or `None`.
        after_snapshot: The target snapshot taken after verification, or `None`.
        completeness_record: The store-relative path of the completeness record, or `None`.
    """

    outcome: Literal["rechunked", "already-complete", "dry-run"]
    run_id: str | None
    target_uri: str
    product: str
    source_release: str
    source_snapshot: str
    guarantee: str
    layout_digest: str
    plan: RechunkPlan
    resumed_from: str | None = None
    after_snapshot: str | None = None
    completeness_record: str | None = None


def _text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else str(exc)

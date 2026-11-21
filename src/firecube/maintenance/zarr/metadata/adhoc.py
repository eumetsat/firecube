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

"""Apply an ad-hoc Zarr metadata revision: a one-off change of attributes made by an operator."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Final

from firecube.core.zarr.migration import AttributePatch, StoreView, ZarrMetadataPlan
from firecube.maintenance.zarr.metadata.attributes import ALLOWABLE_CLASSES
from firecube.maintenance.zarr.metadata.errors import MigrationPlanError
from firecube.maintenance.zarr.metadata.installed import _options_digest
from firecube.maintenance.zarr.metadata.run import _apply_step
from firecube.maintenance.zarr.metadata.types import ZarrMetadataRevisionResult, _ignore_line

if TYPE_CHECKING:
    from firecube.core.product.open import Product

AD_HOC_DISTRIBUTION: Final = "firecube"
"""The distribution an ad-hoc revision records: it ships in no plugin."""

AD_HOC_VERSION: Final = "ad-hoc"
"""The version an ad-hoc revision records: it has no distribution version."""

_AD_HOC_ID_PREFIX: Final = "firecube:ad-hoc-"


class _AdHocRevision:
    """One attribute patch of one node, under an id generated for the call."""

    depends_on: tuple[str, ...] = ()
    descriptive_keys: Collection[str] = frozenset()

    def __init__(self, revision_id: str, patch: AttributePatch) -> None:
        self.id = revision_id
        self._patch = patch

    def plan(self, view: StoreView) -> ZarrMetadataPlan:
        """Return the patch, after checking that the node exists."""
        path = self._patch.node_path
        try:
            view.group(path)
        except KeyError:
            try:
                view.array(path)
            except KeyError:
                raise ValueError(f"the store has no node at {path or '/'!r}") from None
        return (self._patch,)


def _plugin_name(producer: Mapping[str, Any]) -> str:
    plugin = producer.get("plugin")
    name = plugin.get("name") if isinstance(plugin, Mapping) else None
    return name if isinstance(name, str) and name else "unknown"


def apply_ad_hoc_zarr_metadata_revision(
    product: Product,
    *,
    assignments: Mapping[str, Any],
    remove: Sequence[str] = (),
    node: str = "",
    note: str | None = None,
    allow: Collection[str] = (),
    dry_run: bool = False,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
) -> ZarrMetadataRevisionResult:
    """Set and remove attributes of one node as an ad-hoc Zarr metadata revision.

    The call gets a generated unique id that the caller never chooses, so it never
    matches an earlier run and never resumes one. After Ctrl-C the run is recorded
    failed and a new call may follow. After a hard kill, abandon the started run first.
    The run is recorded like any other metadata revision run, marked ad hoc, with
    distribution `AD_HOC_DISTRIBUTION` and version `AD_HOC_VERSION`.

    Args:
        product: The open product, from `open_product`.
        assignments: Attribute names and the JSON values to set.
        remove: Attribute names to remove.
        node: The node path; the root group when empty.
        note: Free text stored beside the record, or `None`.
        allow: Attribute classes the run may change beyond descriptive ones:
            `"interpretation"`, `"unknown"`, or both.
        dry_run: Report the plan and the classes, and write nothing: no claim.
        report: Receives progress and plan lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.

    Returns:
        The result of the run. Its `producer_plugin` names the plugin that produced the
        store, so the caller can warn that a rebuild from plugin code does not reproduce
        the change.

    Raises:
        ValueError: `allow` names a class other than interpretation and unknown.
        MigrationPlanError: The call sets and removes nothing, a name is both set and
            removed, JSON cannot encode a value, or the node does not exist.
        AttributeClassError: The plan changes an attribute its class refuses.
        MigrationRefusedError: A real run finds the store without a control plane.
        ExclusiveMaintenanceRefusedError: Another claim, or an unfinished or damaged run,
            blocks the run, also under a dry run.
        MetadataStateError: Planned documents hold a third state.
    """
    unknown = sorted(set(allow) - ALLOWABLE_CLASSES)
    if unknown:
        raise ValueError(f"allow takes 'interpretation' and 'unknown', not {unknown}")
    revision_id = f"{_AD_HOC_ID_PREFIX}{uuid.uuid4()}"
    if not assignments and not remove:
        raise MigrationPlanError(
            f"ad-hoc revision {revision_id!r} sets and removes nothing", step_id=revision_id
        )
    try:
        patch = AttributePatch(node, set=dict(assignments), remove=tuple(remove))
    except (TypeError, ValueError) as exc:
        raise MigrationPlanError(
            f"ad-hoc revision {revision_id!r} refuses its attributes: {exc}", step_id=revision_id
        ) from exc
    options_digest = _options_digest(
        revision_id, {"set": dict(assignments), "remove": list(remove), "node": patch.node_path}
    )
    producer = None
    if product.manager.has_control_plane(product.label):
        found = product.manager.latest_run_producer(product.label)
        producer = None if found is None else _plugin_name(found[1])
    result = _apply_step(
        product,
        step=_AdHocRevision(revision_id, patch),
        identity=(AD_HOC_DISTRIBUTION, AD_HOC_VERSION),
        options_digest=options_digest,
        allow=frozenset(allow),
        dry_run=dry_run,
        ad_hoc=True,
        note=note,
        report=report,
        warn=warn,
    )
    return replace(result, producer_plugin=producer)

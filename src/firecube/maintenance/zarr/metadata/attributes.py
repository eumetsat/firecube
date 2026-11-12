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

"""Classify the attributes a plan sets or removes, and refuse the classes a run may not change."""

from __future__ import annotations

from collections.abc import Callable, Collection, Sequence
from typing import Final

from firecube.core.errors import Message, Param
from firecube.core.zarr._reserved_attrs import RESERVED_ARRAY_ATTRS
from firecube.core.zarr._reserved_root_attrs import RESERVED_ROOT_ATTRS
from firecube.core.zarr.migration import AttributePatch, ZarrMetadataPlan
from firecube.maintenance.zarr.metadata.errors import AttributeClassError
from firecube.maintenance.zarr.metadata.types import AttributeVerdict

PHYSICAL: Final = "physical"


INTERPRETATION: Final = "interpretation"


DESCRIPTIVE: Final = "descriptive"


UNKNOWN: Final = "unknown"


ALLOWABLE_CLASSES: Final = frozenset({INTERPRETATION, UNKNOWN})
"""The attribute classes a caller may allow; a physical attribute is never allowed."""


PHYSICAL_ATTRIBUTE_PREFIX: Final = "firecube_"


INTERPRETATION_ATTRIBUTES: Final = frozenset(
    {
        "scale_factor",
        "add_offset",
        "units",
        "calendar",
        "grid_mapping",
        "crs",
        "missing_value",
        "valid_min",
        "valid_max",
        "valid_range",
    }
)
"""Attributes that change how a reader decodes values; a step changes them only when allowed."""


DESCRIPTIVE_ATTRIBUTES: Final = frozenset(
    {
        "title",
        "summary",
        "history",
        "institution",
        "source",
        "references",
        "comment",
        "license",
        "Conventions",
        "long_name",
        "standard_name",
        "description",
        "keywords",
        "creator_name",
        "creator_email",
        "creator_url",
        "publisher_name",
        "publisher_email",
        "publisher_url",
        "project",
        "acknowledgment",
        "product_version",
    }
)
"""Attributes that describe a store without changing how it decodes; a step changes them freely."""


def classify_attribute(key: str, *, descriptive_keys: Collection[str] = ()) -> str:
    """Return the class of an attribute name: physical, interpretation, descriptive or unknown.

    A reserved or `firecube_` name is physical whatever `descriptive_keys` says.
    """
    if key in RESERVED_ARRAY_ATTRS or key in RESERVED_ROOT_ATTRS:
        return PHYSICAL
    if key.startswith(PHYSICAL_ATTRIBUTE_PREFIX):
        return PHYSICAL
    if key in INTERPRETATION_ATTRIBUTES:
        return INTERPRETATION
    if key in DESCRIPTIVE_ATTRIBUTES or key in descriptive_keys:
        return DESCRIPTIVE
    return UNKNOWN


def _verdicts(
    plan: Sequence[AttributePatch], *, descriptive_keys: Collection[str], allow: Collection[str]
) -> tuple[AttributeVerdict, ...]:
    verdicts: dict[tuple[str, str], AttributeVerdict] = {}
    for patch in plan:
        for key in (*patch.set, *patch.remove):
            kind = classify_attribute(key, descriptive_keys=descriptive_keys)
            allowed = kind == DESCRIPTIVE or (kind != PHYSICAL and kind in allow)
            verdicts[(patch.node_path, key)] = AttributeVerdict(patch.node_path, key, kind, allowed)
    return tuple(verdicts[key] for key in sorted(verdicts))


def _refuse_classes(step_id: str, verdicts: Sequence[AttributeVerdict]) -> None:
    refused = tuple(verdict for verdict in verdicts if not verdict.allowed)
    if not refused:
        return
    listed = ", ".join(f"{v.node_path or '/'}:{v.key} ({v.attribute_class})" for v in refused)
    classes = sorted({v.attribute_class for v in refused} & ALLOWABLE_CLASSES)
    hint: str | Message = ""
    if classes:
        options = [Message("{allow}", allow=Param("allow", name)) for name in classes]
        hint = Message(" Pass {allow} to change them.", allow=Message.join(" and ", options))
    physical = (
        ""
        if PHYSICAL not in {v.attribute_class for v in refused}
        else (" A physical attribute is never changed by a Zarr metadata revision.")
    )
    raise AttributeClassError(
        Message(
            "Step {step_id} changes attributes it may not change: {listed}.{physical}{hint}",
            step_id=step_id,
            listed=listed,
            physical=physical,
            hint=hint,
        ),
        step_id=step_id,
        refused=refused,
    )


def _report_classes(
    report: Callable[[str], None],
    patches: ZarrMetadataPlan,
    verdicts: Sequence[AttributeVerdict],
) -> None:
    for patch in patches:
        node = patch.node_path or "/"
        for key in patch.set:
            report(f"set {node}:{key}")
        for key in patch.remove:
            report(f"remove {node}:{key}")
    for verdict in verdicts:
        state = "allowed" if verdict.allowed else "refused"
        report(
            f"class {verdict.node_path or '/'}:{verdict.key}: {verdict.attribute_class}, {state}"
        )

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

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar

from firecube.plugin_sdk import (
    AttributePatch,
    BaseIngestor,
    OutputPaths,
    PipelineBatch,
    PipelineResult,
    PipelineRunState,
    PluginConfig,
    PluginContext,
    RuntimeIngestContext,
    StoreView,
    ZarrMetadataPlan,
    register_ingestor,
)

PRODUCT_NAME = "cli_test_product"


@dataclass
class CliTestPluginConfig(PluginConfig):
    test_int: int = 0
    test_str: str = "default"
    test_bool: bool = False


@register_ingestor("cli_test_plugin")
class CliTestIngestor(BaseIngestor):
    PRODUCT_NAME: ClassVar[str] = PRODUCT_NAME
    plugin_config_class = CliTestPluginConfig

    def _process_batch(self, batch: PipelineBatch, ctx: PluginContext) -> PipelineResult:
        return PipelineResult(batch=batch, outputs=OutputPaths(primary=Path(ctx.target or "")))

    def _aggregate_metrics(
        self,
        ctx: RuntimeIngestContext,
        state: PipelineRunState,
    ) -> Mapping[str, Any]:
        return self.default_aggregate_metrics(ctx, state)


@register_ingestor("cli_test_versioned")
class CliTestVersionedIngestor(CliTestIngestor):
    """A plugin that names the root attribute holding the dataset version; the release tests find it by name."""

    VERSION_ATTRIBUTE: ClassVar[str | None] = "dataset_version"


class _FixtureStep:
    """Base of the Zarr metadata revisions that the metadata tests install under `firecube.zarr.metadata.revisions`."""

    id: str = ""
    depends_on: tuple[str, ...] = ()
    descriptive_keys: frozenset[str] = frozenset()

    def __init__(self, options: Mapping[str, Any]) -> None:
        self.options = options

    def plan(self, view: StoreView) -> ZarrMetadataPlan:
        raise NotImplementedError


REPLAN_FORBIDDEN = False  # a test sets it to prove that a resume replays the journal


class RetitleStep(_FixtureStep):
    """Set two root attributes and one attribute of the array `temp`."""

    id = "cli-test:retitle"

    def plan(self, view: StoreView) -> ZarrMetadataPlan:
        if REPLAN_FORBIDDEN:
            raise AssertionError("plan() was called again after the migration was interrupted")
        return (
            AttributePatch("", set={"title": "Retitled", "institution": "Fixture Institute"}),
            AttributePatch("temp", set={"long_name": "Air temperature"}),
        )


class SetAttrStep(_FixtureStep):
    """Set one attribute of one node, chosen by the options `node`, `key` and `value`."""

    id = "cli-test:set-attr"

    def plan(self, view: StoreView) -> ZarrMetadataPlan:
        node = str(self.options.get("node", ""))
        key = str(self.options.get("key", "title"))
        return (AttributePatch(node, set={key: str(self.options.get("value", "Titled"))}),)


class NeedsRetitleStep(_FixtureStep):
    """Set a root comment once `cli-test:retitle` has run."""

    id = "cli-test:needs-retitle"
    depends_on = ("cli-test:retitle",)

    def plan(self, view: StoreView) -> ZarrMetadataPlan:
        return (AttributePatch("", set={"comment": "after retitle"}),)

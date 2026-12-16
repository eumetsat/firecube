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

from dataclasses import dataclass
from typing import cast

import pytest

from firecube.core.config import get_plugin_defaults, load_config_file
from firecube.ingestor.runtime.configure import TierConfigurator
from firecube.ingestor.types.config import PluginConfig
from firecube.ingestor.types.context import IngestContext


@dataclass
class _PluginWithoutExtra(PluginConfig):
    plugin_flag: bool = False


@dataclass
class _PluginWithExtra(PluginConfig):
    plugin_flag: bool = False
    scratch_limit: str | None = None
    retries: int | None = None
    spool_size: str | None = None


@pytest.mark.unit
@pytest.mark.parametrize(
    ("plugin_name", "plugin_config_class"),
    [
        ("without_extra", _PluginWithoutExtra),
        ("with_extra", _PluginWithExtra),
    ],
)
def test_plugin_section_options_stay_in_the_plugin_tier(
    tmp_path, plugin_name: str, plugin_config_class: type[PluginConfig]
) -> None:
    plugin_lines = [f"[plugins.{plugin_name}]", "plugin_flag = true"]
    if plugin_name == "with_extra":
        plugin_lines.extend(
            [
                'spool_size = "100GiB"',
                'scratch_limit = "8GB"',
                "retries = 4",
            ]
        )

    config_path = tmp_path / "config.toml"
    config_path.write_text(
        "\n".join(
            [
                "[storage]",
                'type = "local"',
                "",
                *plugin_lines,
                "",
            ]
        ),
        encoding="utf-8",
    )

    cfg = load_config_file(config_path)
    options = get_plugin_defaults(cfg, plugin_name)
    ctx = IngestContext(source="input", options=options)

    configurator = TierConfigurator(
        template_config_class=None,
        plugin_config_class=plugin_config_class,
        plugin_name=plugin_name,
    )

    engine_config, template_config, plugin_config = configurator.configure(ctx)

    assert engine_config.pipeline_workers == 1
    assert template_config is None
    assert plugin_config is not None
    typed_base_plugin = cast(_PluginWithoutExtra | _PluginWithExtra, plugin_config)
    assert typed_base_plugin.plugin_flag is True

    if plugin_name == "with_extra":
        assert options["scratch_limit"] == "8GB"
        assert options["retries"] == 4
        assert options["spool_size"] == "100GiB"
        typed_plugin = cast(_PluginWithExtra, plugin_config)
        assert typed_plugin.scratch_limit == "8GB"
        assert typed_plugin.retries == 4
        assert typed_plugin.spool_size == "100GiB"
    else:
        assert "scratch_limit" not in options
        assert "retries" not in options
        assert "spool_size" not in options


@pytest.mark.unit
@pytest.mark.parametrize("override", [None, False, True])
def test_template_subclass_defaults_and_explicit_core_default_override(override):
    from firecube.plugin_sdk import ZarrTemplateConfig

    @dataclass
    class MeasurementLayout(ZarrTemplateConfig):
        zarr_compression: bool = False

    options = {} if override is None else {"zarr_compression": override}
    ctx = IngestContext(source="input", options=options)
    configurator = TierConfigurator(
        template_config_class=MeasurementLayout,
        plugin_config_class=None,
        plugin_name="measurement",
    )
    _, template, _ = configurator.configure(ctx)

    assert isinstance(template, MeasurementLayout)
    assert template.zarr_compression is (False if override is None else override)
    assert ctx.options == options
    if override is None:
        assert "zarr_compression" not in ctx.options

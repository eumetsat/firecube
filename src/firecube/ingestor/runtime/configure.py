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

"""Options-tier configuration and execution-mode selection.

This module is runtime-only and is responsible for splitting the flat
`ctx.options` dict into strict options tiers (the user-facing CLI option
hierarchy). These tiers are separate from the storage stack
(StorageConfig / StorageDriverConfig / StorageBinding / StorageSession),
which handles I/O wiring independently.

Options tiers:
  - EngineConfig (always present)
  - TemplateConfig (optional, per template)
  - PluginConfig (optional, per plugin)
"""

from __future__ import annotations

import logging
import os
import uuid
from collections.abc import Mapping
from enum import Enum, auto
from typing import Any

from firecube.core.controlplane import ChunkManager
from firecube.core.discovery import reject_legacy_input_patterns
from firecube.core.errors import Message, Param
from firecube.ingestor.config.engine import (
    SYSTEM_KEYS,
    EngineConfig,
    config_keys,
    is_experimental_option_key,
)
from firecube.ingestor.errors import (
    ConfigurationError,
    RemovedConfigKeyError,
    removed_options_error,
)
from firecube.ingestor.templates.config import TemplateConfig
from firecube.ingestor.types.config import PluginConfig
from firecube.ingestor.types.context import (
    ExecutionParams,
    IngestContext,
    PluginContext,
    RuntimeIngestContext,
)


class ExecutionMode(Enum):
    SEQUENTIAL = auto()
    PIPELINE = auto()


def _refuse_execution_keys(options: Mapping[str, object], *, plugin_name: str) -> None:
    """Refuse an option or plugin configuration key that names an `ExecutionParams` field.

    Raises:
        ConfigurationError: ``options`` holds a field of `ExecutionParams`, such as ``write_mode``.
    """
    refused = sorted(config_keys(ExecutionParams) & set(options))
    if not refused:
        return
    raise ConfigurationError(
        Message(
            "{key!r} is an execution parameter, not an option or a plugin configuration "
            "key. Pass {param} instead; an SDK caller sets IngestContext.execution.",
            key=refused[0],
            param=Param(refused[0]),
            plugin=plugin_name,
        )
    )


class TierConfigurator:
    """Splits a flat ``ctx.options`` dict into three strict options tiers.

    These are the user-facing CLI option tiers, not the storage stack
    (StorageConfig / StorageDriverConfig / StorageBinding). Storage I/O
    wiring is handled separately by the storage layer.

    Options tiers (in precedence order for key ownership):
        EngineConfig   — pipeline execution settings (workers, batch size,
                         workspace cleanup, …).  Always present.
        TemplateConfig — output-format settings (Zarr chunk shape, Parquet
                         partition config, …).  Present only if the ingestor
                         declares ``template_config_class``.
        PluginConfig   — plugin-specific domain options (e.g. ``msg_region``,
                         ``forecast_horizons``).  Present only if the ingestor
                         declares ``plugin_config_class``.

    Unknown keys (not owned by any tier) raise ``ValueError`` at configure
    time, enforcing the strict schema contract. An undeclared ``duckdb_`` key or
    ``parquet_partition_by`` raises ``ConfigurationError`` that names its removal. A field of
    `ExecutionParams`
    raises ``ConfigurationError``: the context carries those. The returned `EngineConfig` holds
    ``ctx.execution`` itself, so a deprecated read of a moved field forwards to it.

    ``configure()`` does not mutate ``ctx``.
    """

    def __init__(
        self,
        template_config_class: type[TemplateConfig] | None,
        plugin_config_class: type[PluginConfig] | None,
        *,
        plugin_name: str,
    ) -> None:
        self._template_config_class = template_config_class
        self._plugin_config_class = plugin_config_class
        self._plugin_name = plugin_name

    def configure(
        self, ctx: IngestContext
    ) -> tuple[EngineConfig, TemplateConfig | None, PluginConfig | None]:
        options = ctx.options or {}
        reject_legacy_input_patterns(options)

        if "output_name" in options:
            raise RemovedConfigKeyError("output_name")
        _refuse_execution_keys(options, plugin_name=self._plugin_name)

        engine_keys = config_keys(EngineConfig)
        template_keys = (
            config_keys(self._template_config_class) if self._template_config_class else set()
        )
        plugin_keys = config_keys(self._plugin_config_class) if self._plugin_config_class else set()

        known = engine_keys | template_keys | plugin_keys | set(SYSTEM_KEYS)
        unknown = {
            key for key in options if key not in known and not is_experimental_option_key(key)
        }
        removed_error = removed_options_error(unknown, plugin_name=self._plugin_name)
        if removed_error is not None:
            raise removed_error
        if unknown:
            raise ValueError(
                Message(
                    "Unknown configuration options for {plugin}: {unknown}. "
                    "Use {show_options} to see valid keys. "
                    "Experimental options must use the x_ prefix (e.g. x_foo=...).",
                    plugin=self._plugin_name,
                    unknown=", ".join(sorted(unknown)),
                    show_options=Param("show_options"),
                )
            )

        engine_opts = {k: options[k] for k in engine_keys if k in options}
        template_opts = {k: options[k] for k in template_keys if k in options}
        plugin_opts = {k: options[k] for k in plugin_keys if k in options}

        engine_config = EngineConfig.from_options(engine_opts)
        engine_config._execution = ctx.execution
        template_config = (
            self._template_config_class.from_options(template_opts)
            if self._template_config_class
            else None
        )
        plugin_config = (
            self._plugin_config_class.from_options(plugin_opts)
            if self._plugin_config_class
            else None
        )

        return engine_config, template_config, plugin_config


def configure_ingestor(
    ingestor: Any,
    *,
    target: str,
    options: Mapping[str, object],
    run_id: str,
    source: str = "",
    sources: tuple[str, ...] = (),
    storage: Any = None,
    input_filters: list[str] | None = None,
    stac_search: dict[str, Any] | None = None,
    execution: ExecutionParams | None = None,
) -> PluginContext:
    """Configure an ingestor without the CLI and return its plugin context.

    Run this before ``preallocate_product`` or ``plan_slots``. It splits
    ``options`` into tiers, assigns the three configs to ``ingestor``, and returns the context.

    Args:
        ingestor: Ingestor instance. It receives ``engine_config``,
            ``template_config`` and ``plugin_config``.
        target: Product URI the operation writes to.
        options: Already-typed option values, keyed by option name. The mapping is not mutated.
        run_id: Run identifier recorded in the context.
        source: Source URI of an operation with one source. Empty when the operation
            reads no source.
        sources: Every source of the operation, in order; takes precedence over
            ``source`` when given.
        storage: Storage context passed through unchanged; ``None`` leaves storage unbound.
        input_filters: Input filter patterns added to ``options`` when given.
        stac_search: STAC item search filter added to ``options`` when given.
        execution: The context's `ExecutionParams`; ``None`` gives the defaults.

    Returns:
        The plugin context built for the configured ingestor.

    Raises:
        ValueError: If ``options`` holds a key no tier owns.
        RemovedConfigKeyError: If ``options`` holds the removed ``output_name`` key.
        ConfigurationError: If ``options`` holds a field of `ExecutionParams`.
    """
    resolved_options = dict(options)
    if input_filters is not None:
        resolved_options["input_filters"] = input_filters
    if stac_search is not None:
        resolved_options["stac_search"] = stac_search
    ingest_ctx = IngestContext(
        source=source,
        sources=tuple(sources),
        target=target,
        in_memory=True,
        output_format=getattr(ingestor, "output_format", "zarr"),
        options=resolved_options,
        storage=storage,
        run_id=run_id,
        execution=execution if execution is not None else ExecutionParams(),
    )
    runtime_ctx = RuntimeIngestContext.from_ingest_context(
        ingest_ctx,
        run_id=run_id,
        temp_root=None,
        materializer=None,
    )
    configurator = TierConfigurator(
        getattr(ingestor, "template_config_class", None),
        getattr(ingestor, "plugin_config_class", None),
        plugin_name=ingestor.name,
    )
    ingestor.engine_config, ingestor.template_config, ingestor.plugin_config = (
        configurator.configure(runtime_ctx)
    )
    return PluginContext(runtime_ctx)


def determine_execution_mode(engine_config: EngineConfig) -> ExecutionMode:
    """Select the execution mode from ``pipeline_workers`` alone.

    ``pipeline_workers >= 2`` selects parallel pipeline execution; 1 runs
    batches sequentially. ``EngineConfig`` rejects values below 1 at
    construction, so no other state exists.
    """
    if engine_config.pipeline_workers >= 2:
        return ExecutionMode.PIPELINE
    return ExecutionMode.SEQUENTIAL


def ensure_run_id(*, ctx: IngestContext, plugin_name: str) -> str:
    """Resolve run_id from context/options or generate a new one (pure)."""
    if ctx.run_id:
        return ctx.run_id

    existing = ctx.option("run_id") or ctx.option("manifest_run_id")
    if existing:
        return str(existing)

    hostname = os.getenv("HOSTNAME", "host")
    return f"{plugin_name}-{hostname}-{uuid.uuid4().hex}"


def _validate_storage_driver(storage_driver: Any, *, storage_type: str) -> None:
    driver = getattr(storage_driver, "driver", "fsspec")
    if driver == "obstore":
        from firecube.core.filesystem._obstore_compat import require_obstore

        require_obstore()
        if storage_type not in ("local", "s3"):
            raise ValueError(
                Message(
                    "Storage driver 'obstore' supports 'local' and 's3' storage types, "
                    "got '{storage_type}'. Use {driver} instead.",
                    storage_type=storage_type,
                    driver=Param("storage_driver", "fsspec"),
                )
            )
        log = logging.getLogger(__name__)
        log.info("Using obstore storage driver for all I/O (experimental)")


def _storage_type_for_product_uri(product_uri: Any) -> str:
    if product_uri.is_remote():
        return "s3"
    return "local"


def ensure_chunk_manager_config(chunk_manager: ChunkManager, ctx: IngestContext) -> None:
    """Configure ChunkManager from the ingestion context."""
    if ctx.storage is not None and ctx.storage.output is not None:
        product_uri = ctx.storage.output.product.product_uri
        storage_type = _storage_type_for_product_uri(product_uri)
        _validate_storage_driver(ctx.storage.output.driver, storage_type=storage_type)

    if not getattr(chunk_manager, "base_uri", None):
        raise RuntimeError(
            "ChunkManager requires an output base URI. Provide a target or storage configuration."
        )

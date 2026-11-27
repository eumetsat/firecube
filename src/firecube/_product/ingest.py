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

"""Run a plugin into an open product, as the method `Product.ingest`.

The checks the `ingest` command makes before a run live here, so the command and a
library caller share them. The command keeps the configuration file, the parsing of
option strings, the slot window from the environment and observability.
"""

from __future__ import annotations

import inspect
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from firecube._product._plugin import PluginRef, build_plugin, resolve_plugin, source_tuple
from firecube._product.zarr import _require_write_mode
from firecube.core.controlplane.product_label import recorded_product_label
from firecube.core.errors import ConfigurationError, MissingProductNameError
from firecube.core.filesystem import StorageFilesystemFull
from firecube.core.storage.session import storage_config_from_binding
from firecube.core.uris import is_remote_target, local_path_from_target
from firecube.ingestor.config.engine import config_keys
from firecube.ingestor.runtime.base import BaseIngestor
from firecube.ingestor.runtime.configure import ensure_run_id
from firecube.ingestor.types.context import (
    ExecutionParams,
    IngestContext,
    IngestResult,
    StorageContext,
)

if TYPE_CHECKING:
    from firecube._product.product import Product


class _IngestMethod:
    """The `ingest` method of `Product`, defined here so a static reader sees its docstring."""

    __slots__ = ()

    def ingest(
        self,
        plugin: PluginRef,
        *,
        sources: str | Sequence[str],
        write_mode: str,
        options: Mapping[str, object] | None = None,
        input_filters: list[str] | None = None,
        stac_search: dict[str, Any] | None = None,
        resume_existing: bool = False,
        force_reingest: bool = False,
        upload_workers: int = 4,
        workspace: str | None = None,
        cleanup_workspace: bool = False,
        in_memory: bool = False,
        slot_window: tuple[int, int] | None = None,
        slot_group: str | None = None,
        slot_size: int | None = None,
        suppress_static_emission_for_non_owner: bool = False,
        static_owner_slot_start: int | None = None,
        dry_run: bool = False,
    ) -> IngestResult:
        """Run `plugin` into the product as one recorded run, and return its result.

        The call builds one instance of the plugin and runs it with the keywords and
        `options`. Every refusal of the call itself comes before the instance exists.

        A store that records no label takes the plugin's `PRODUCT_NAME` when the handle
        was opened without a name. The handle is rebound to that label.

        Call it on the main thread. The engine records the run start there and raises
        `ManifestError` on any other thread.

        The run leaves its workspace directory in place. Set `cleanup_workspace` to
        remove it when the run ends.

        GenericZarr appends share one resume cache per process, keyed by store URI,
        group and time dimension. A run updates its entries and never clears the cache.

        Args:
            plugin: The plugin class or its registered name, never an instance.
            sources: One source URI or several, in order: `file://`, `s3://` or
                `stac://`, or a local path. Pass `()` to a plugin that finds its own.
            write_mode: `"direct"` writes the target in place; `"staged"` writes a
                workspace copy, then publishes it. Required.
            options: Typed plugin and engine options, keyed by option name.
            input_filters: Input-file filters. Positive globs add to the built-in
                formats; `!` globs exclude. `[]` restores the built-in selection.
            stac_search: The STAC item search of every `stac://` source.
            resume_existing: Continue a compatible incomplete or overlapping run. The
                engine decides what a repeated time step does.
            force_reingest: Re-process time steps that earlier runs wrote, and record
                the replacement.
            upload_workers: Upload workers of a staged run; at least 1.
            workspace: The workspace directory. `None` creates a temporary one.
            cleanup_workspace: Remove the workspace directory when the run ends.
            in_memory: Run the plugin's DuckDB in memory.
            slot_window: One `(slot_start, slot_end)` range that the plan of
                `zarr.slots` yields; half-open.
            slot_group: The group this run owns; pass the name of the plan the window
                came from.
            slot_size: The slot size the window was planned with; the run records it.
            suppress_static_emission_for_non_owner: Skip static arrays unless the
                window starts at `static_owner_slot_start`.
            static_owner_slot_start: The start of the window that writes static arrays,
                from the plan's `static_owner`.
            dry_run: Plan the run and report what would block it; write nothing.

        Returns:
            The run's result. Its `run_id` names the run record under
            `.firecube/runs/`. A plugin that overrides `run` returns its own result.

        Raises:
            TypeError: `plugin` is an instance, not a class or a name.
            ValueError: `plugin` names no registered plugin, `write_mode` is unknown,
                `upload_workers` is not an integer of at least 1, a source is empty,
                `options` holds a key that a parameter sets, or the slot window is
                invalid.
            FileNotFoundError: A local source does not exist.
            ConfigurationError: `dry_run` is set and the plugin overrides `run`, or the
                options or the plugin's declarations are unusable.
            MissingProductNameError: The store records no label, the handle has no name
                and the plugin declares no `PRODUCT_NAME`.
            ManifestError: The run starts on a thread other than the main thread.
            ResumeConflictError: The run would write time steps a finished run wrote,
                and neither `resume_existing` nor `force_reingest` is set.
        """
        product = cast("Product", self)
        _require_write_mode(write_mode)
        plugin_name, plugin_cls = resolve_plugin(plugin)
        if (
            isinstance(upload_workers, bool)
            or not isinstance(upload_workers, int)
            or upload_workers < 1
        ):
            raise ValueError(
                f"upload_workers must be an integer of at least 1, not {upload_workers!r}"
            )
        # Only the engine's own run() plans; another one would write.
        if dry_run and getattr(plugin_cls, "run", None) is not BaseIngestor.run:
            raise ConfigurationError(
                f"dry_run needs a plugin that keeps the engine's run(); '{plugin_name}' "
                "overrides it."
            )
        given = dict(options or {})
        reserved = sorted(_RESERVED_OPTIONS.keys() & given.keys())
        if reserved:
            raise ValueError(
                "options must not hold keys that ingest sets itself: "
                + "; ".join(f"{key!r} (pass {_RESERVED_OPTIONS[key]}=)" for key in reserved)
                + "."
            )
        source_values = source_tuple(sources)
        _require_local_sources(source_values)
        slot_start, slot_end = slot_window if slot_window is not None else (None, None)
        execution = ExecutionParams(
            write_mode=write_mode,
            slot_start=slot_start,
            slot_end=slot_end,
            slot_size=slot_size,
            slot_group=slot_group,
            suppress_static_emission_for_non_owner=suppress_static_emission_for_non_owner,
            static_owner_slot_start=static_owner_slot_start,
            dry_run=dry_run,
        )
        label = _run_label(product, plugin_cls, plugin_name)
        if label != product.label:
            product._bind_label(label)

        run_options: dict[str, Any] = {
            **given,
            "resume_existing": resume_existing,
            "force_reingest": force_reingest,
            "upload_workers": upload_workers,
            "cleanup_workspace": cleanup_workspace,
        }
        if workspace is not None:
            run_options["workspace"] = workspace
        if input_filters is not None:
            run_options["input_filters"] = input_filters
        if stac_search is not None:
            run_options["stac_search"] = stac_search
        run_options.setdefault(
            "storage", {"type": storage_config_from_binding(product.session.binding).storage_type}
        )

        ingestor = build_plugin(product, plugin_cls, with_control_plane=False)
        ctx = IngestContext(
            sources=source_values,
            target=product.identity.product_uri.to_str(),
            in_memory=in_memory,
            output_format=product.identity.format,
            options=run_options,
            storage=StorageContext(output=product.session),
            execution=execution,
        )
        ctx.run_id = ensure_run_id(ctx=ctx, plugin_name=plugin_name)
        return ingestor.run(ctx)


#: Each key that `options` must not hold, mapped to the `ingest` parameter that sets it.
#: The keys are the parameters of `ingest`, the fields of `ExecutionParams` and the
#: command's spelling of the sources.
_RESERVED_OPTIONS: dict[str, str] = {
    **{name: name for name in config_keys(ExecutionParams)},
    **{
        name: name
        for name in inspect.signature(_IngestMethod.ingest).parameters
        if name not in ("self", "plugin", "options")
    },
    "slot_start": "slot_window",
    "slot_end": "slot_window",
    "input_data": "sources",
}


def _require_local_sources(sources: Sequence[str]) -> None:
    """Refuse an empty source, and a local source that does not exist.

    Raises:
        ValueError: A source is an empty string.
        FileNotFoundError: A `file://` source or a local path does not exist.
    """
    for value in sources:
        if not value:
            raise ValueError("A source must not be empty.")
        if not is_remote_target(value) and not local_path_from_target(value).exists():
            raise FileNotFoundError(f"Input data not found: {value}")


def _run_label(product: Product, plugin_cls: type[Any], plugin_name: str) -> str:
    """Return the label the run writes under: the handle's, or `PRODUCT_NAME` in place of its URI.

    A handle opened without a name on a store that records no label carries its URI
    as the label. Only then does the plugin's `PRODUCT_NAME` replace it. A given name
    stays, even when it equals the URI.

    Raises:
        MissingProductNameError: The plugin declares no `PRODUCT_NAME` for that case.
        ManifestError: The store's label record cannot be read.
    """
    uri = product.identity.product_uri
    if product._named or product.label != uri.to_str():
        return product.label
    fs = cast(StorageFilesystemFull, product.session.fs())
    if recorded_product_label(fs, uri) is not None:
        return product.label
    name = getattr(plugin_cls, "PRODUCT_NAME", None)
    if not isinstance(name, str) or not name:
        raise MissingProductNameError(plugin_name)
    return name

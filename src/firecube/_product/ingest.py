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

"""Run a plugin into an open product: the body of the method `Product.ingest`.

The checks the `ingest` command makes before a run live here, so the command and a
library caller share them. The command keeps the configuration file, the parsing of
option strings, the slot window from the environment and observability.
"""

from __future__ import annotations

import functools
import inspect
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from firecube._product._plugin import build_plugin, resolve_plugin, source_tuple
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
    from firecube.core.product.open import Product as Handle
    from firecube.ingestor.contracts.interfaces import Ingestor


def run_ingest(
    product: Product,
    plugin: type[Ingestor] | str,
    *,
    sources: str | Sequence[str],
    write_mode: str,
    options: Mapping[str, object] | None,
    input_filters: list[str] | None,
    stac_search: dict[str, Any] | None,
    resume_existing: bool,
    force_reingest: bool,
    upload_workers: int,
    workspace: str | None,
    cleanup_workspace: bool,
    in_memory: bool,
    slot_window: tuple[int, int] | None,
    slot_group: str | None,
    slot_size: int | None,
    suppress_static_emission_for_non_owner: bool,
    static_owner_slot_start: int | None,
    dry_run: bool,
) -> IngestResult:
    """Run `plugin` into `product` as `Product.ingest` documents it; refuse a closed product first.

    Raises:
        RuntimeError: The block of `open_product` has ended.
    """
    handle = product._core_handle()
    _require_write_mode(write_mode)
    plugin_name, plugin_cls = resolve_plugin(plugin)
    # Only the engine's own run() plans; another one would write.
    if dry_run and getattr(plugin_cls, "run", None) is not BaseIngestor.run:
        raise DryRunPluginError(
            f"dry_run needs a plugin that keeps the engine's run(); '{plugin_name}' overrides it."
        )
    source_values = source_tuple(sources)
    _require_local_sources(source_values)
    if (
        isinstance(upload_workers, bool)
        or not isinstance(upload_workers, int)
        or upload_workers < 1
    ):
        raise UploadWorkersError(
            f"upload_workers must be an integer of at least 1, not {upload_workers!r}"
        )
    given = dict(options or {})
    reserved_options = _reserved_options()
    reserved = sorted(reserved_options.keys() & given.keys())
    if reserved:
        raise ReservedOptionError(
            "options must not hold keys that ingest sets itself: "
            + "; ".join(_describe_reserved(key, reserved_options[key]) for key in reserved)
            + "."
        )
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
    label = _run_label(handle, product._named, plugin_cls, plugin_name)
    if label != handle.label:
        # The rebind replaces the session and identity of this same handle.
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
        "storage", {"type": storage_config_from_binding(handle.session.binding).storage_type}
    )

    ingestor = build_plugin(handle, plugin_cls, with_control_plane=False)
    ctx = IngestContext(
        sources=source_values,
        target=handle.identity.product_uri.to_str(),
        in_memory=in_memory,
        output_format=handle.identity.format,
        options=run_options,
        storage=StorageContext(output=handle.session),
        execution=execution,
    )
    ctx.run_id = ensure_run_id(ctx=ctx, plugin_name=plugin_name)
    return ingestor.run(ctx)


class DryRunPluginError(ConfigurationError):
    """The plugin overrides `run()`, so a dry run would write."""

    ingest_rule = "dry_run"


class SourceNotFoundError(FileNotFoundError):
    """A local source does not exist."""

    ingest_rule = "source"


class UploadWorkersError(ValueError):
    """`upload_workers` is not an integer of at least 1."""

    ingest_rule = "upload_workers"


class ReservedOptionError(ValueError):
    """`options` holds a key that `ingest` sets itself."""

    ingest_rule = "reserved_options"


def _describe_reserved(key: str, parameter: str | None) -> str:
    """Name a reserved key and the parameter that sets it."""
    if parameter is None:
        return f"{key!r} (the engine assigns it)"
    return f"{key!r} (pass {parameter}=)"


@functools.cache
def _reserved_options() -> dict[str, str | None]:
    """Map each key that `options` must not hold to the `ingest` parameter that sets it.

    The keys are the parameters of `Product.ingest`, the fields of `ExecutionParams`, the
    command's spelling of the sources and `run_id`, which the engine assigns. The map is built
    on first use, because `Product` imports this module.
    """
    from firecube._product.product import Product

    return {
        "run_id": None,
        **{name: name for name in config_keys(ExecutionParams)},
        **{
            name: name
            for name in inspect.signature(Product.ingest).parameters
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
        SourceNotFoundError: A `file://` source or a local path does not exist.
    """
    for value in sources:
        if not value:
            raise ValueError("A source must not be empty.")
        if not is_remote_target(value) and not local_path_from_target(value).exists():
            raise SourceNotFoundError(f"Input data not found: {value}")


def _run_label(handle: Handle, named: bool, plugin_cls: type[Any], plugin_name: str) -> str:
    """Return the label the run writes under: the handle's, or `PRODUCT_NAME` in place of its URI.

    A handle opened without a name on a store that records no label carries its URI
    as the label. Only then does the plugin's `PRODUCT_NAME` replace it. A given name
    stays, even when it equals the URI.

    Raises:
        MissingProductNameError: The plugin declares no `PRODUCT_NAME` for that case.
        ManifestError: The store's label record cannot be read.
    """
    uri = handle.identity.product_uri
    if named or handle.label != uri.to_str():
        return handle.label
    fs = cast(StorageFilesystemFull, handle.session.fs())
    if recorded_product_label(fs, uri) is not None:
        return handle.label
    name = getattr(plugin_cls, "PRODUCT_NAME", None)
    if not isinstance(name, str) or not name:
        raise MissingProductNameError(plugin_name)
    return name

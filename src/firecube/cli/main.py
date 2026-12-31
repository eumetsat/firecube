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

"""Unified Click-based CLI entrypoint for Firecube."""

# pyright: reportMissingImports=false, reportFunctionMemberAccess=false, reportCallIssue=false

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import click

from firecube import StorageDriverConfig, open_product
from firecube.cli._command_schemas import IngestCommandConfig, resolve_product_name
from firecube.cli._ctx import get_storage_config
from firecube.cli._errors import enable_debug, render, sigterm_interrupts
from firecube.cli._exit_codes import ExitCode
from firecube.cli._formatter import (
    COMMAND_GROUPS,
    OPTION_GROUPS,
    FirecubeGroup,
    install_option_groups_patch,
)
from firecube.cli._groups import register_groups
from firecube.cli._input_filters import input_filters_option, resolve_input_filters
from firecube.cli._input_sources import admit_sources, input_data_option, stac_search_option
from firecube.cli._observability import start_observability
from firecube.cli._rename_hints import install_rename_hints
from firecube.cli._resolve import resolve_slot_window
from firecube.cli._shared_options import (
    dry_run_flag,
    storage_driver_option,
    storage_type_option,
    write_mode_option,
)
from firecube.cli._stale_image import warn_if_consolidated_image_is_stale
from firecube.cli._typed_options import (
    _TYPED_FLAG_OWNED_KEYS,
    TypedOptionsParam,
    coerce_options_for_plugin,
)
from firecube.cli._uri_policy import (
    apply_smart_default,
    parse_and_validate_source_uri,
    parse_and_validate_uri,
)
from firecube.core.config import get_plugin_defaults, load_config_file
from firecube.core.errors import ConfigurationError
from firecube.core.observability import set_current_span_attribute, span
from firecube.ingestor.registry.loader import discover_ingestors
from firecube.ingestor.runtime.configure import TierConfigurator
from firecube.plugin_sdk import IngestContext

log = logging.getLogger("firecube.cli")

# Engine settings that `Product.ingest` takes as keywords; the plugin configuration may set them.
_RUN_SETTING_KEYS = (
    "input_filters",
    "stac_search",
    "resume_existing",
    "force_reingest",
    "workspace",
    "cleanup_workspace",
)


def _map_ingest_rule(
    exc: Exception, plugin: str, ingestor_cls: type, options: Mapping[str, object]
) -> None:
    """Raise the command's own error for a rule `Product.ingest` refused; return for any other error.

    A reserved option key keeps the engine's option-validation text, so the configurator
    renders it. The engine refused these keys before `Product.ingest` existed.

    Raises:
        click.UsageError: The dry run needs the engine's `run()`, or an option key is reserved.
        click.BadParameter: `upload_workers` is below 1.
        click.ClickException: A local source does not exist.
        ConfigurationError: `options` holds a removed key or an execution parameter.
        ValueError: `options` holds a key no configuration tier owns.
    """
    rule = getattr(exc, "ingest_rule", None)
    if rule == "dry_run":
        raise click.UsageError(
            f"--dry-run needs a BaseIngestor plugin that keeps run(): {plugin}"
        ) from exc
    if rule == "source":
        raise click.ClickException(str(exc)) from exc
    if rule == "upload_workers":
        raise click.BadParameter("upload_workers must be at least 1.") from exc
    if rule == "reserved_options":
        configurator = TierConfigurator(
            getattr(ingestor_cls, "template_config_class", None),
            getattr(ingestor_cls, "plugin_config_class", None),
            plugin_name=str(getattr(ingestor_cls, "name", ingestor_cls.__name__.lower())),
        )
        configurator.configure(IngestContext(options=dict(options)))
        raise click.UsageError(str(exc)) from exc


install_option_groups_patch()
install_rename_hints()

CONTEXT_SETTINGS = {
    "help_option_names": ["-h", "--help"],
}

COMMAND_GROUPS["firecube"] = [
    {
        "name": "Core",
        "commands": ["ingest", "archive"],
    },
    {
        "name": "Inspect",
        "commands": ["zarr", "parquet", "chunks", "catalog"],
    },
    {
        "name": "Maintenance",
        "commands": ["adopt", "snapshot", "release"],
    },
    {
        "name": "Tools",
        "commands": ["plugins", "advise", "completion"],
    },
]

OPTION_GROUPS.update(
    {
        "firecube ingest": [
            {
                "name": "Input",
                "options": [
                    "--input-data",
                    "--input-filters",
                    "--target",
                    "--product-name",
                ],
            },
            {
                "name": "Execution",
                "options": [
                    "--write-mode",
                    "--storage-type",
                    "--storage-driver",
                    "--storage-anonymous",
                    "--in-memory",
                    "--slot-start",
                    "--slot-end",
                    "--slot-size",
                    "--dry-run",
                ],
            },
            {
                "name": "Advanced",
                "options": ["--option", "--show-options"],
            },
        ],
        "firecube archive create": [
            {
                "name": "Required",
                "options": ["--target", "--archive"],
            },
            {
                "name": "Formats",
                "options": ["--archive-format"],
            },
            {
                "name": "Filtering",
                "options": ["--start-date", "--end-date", "--group", "--variables"],
            },
            {
                "name": "Encoding",
                "options": ["--compression"],
            },
            {
                "name": "Behavior",
                "options": ["--overwrite", "--allow-nan", "--allow-inf"],
            },
            {
                "name": "Storage",
                "options": ["--storage-type", "--storage-driver", "--storage-anonymous"],
            },
        ],
        "firecube archive restore": [
            {
                "name": "Required",
                "options": ["--archive", "--target"],
            },
            {
                "name": "Behavior",
                "options": ["--overwrite", "--product-name"],
            },
            {
                "name": "Storage",
                "options": ["--storage-type", "--storage-driver", "--storage-anonymous"],
            },
        ],
        "firecube chunks list": [
            {
                "name": "Filtering",
                "options": [
                    "--target",
                    "--all-products",
                    "--start-date",
                    "--end-date",
                    "--time-range",
                    "--include-span",
                    "--type",
                    "--pattern",
                    "--meta",
                ],
            },
            {
                "name": "Output",
                "options": ["--format", "--limit"],
            },
            {
                "name": "Advanced",
                "options": ["--workspace"],
            },
        ],
        "firecube chunks delete": [
            {
                "name": "Scope",
                "options": ["--target", "--all-products"],
            },
            {
                "name": "Filters",
                "options": [
                    "--pattern",
                    "--type",
                    "--meta",
                    "--start-date",
                    "--end-date",
                    "--range",
                    "--time-range",
                ],
            },
            {
                "name": "Mode",
                "options": ["--manifest-only", "--storage-only", "--include-metadata"],
            },
            {
                "name": "Safety",
                "options": ["--dry-run", "--yes-i-really-mean-it"],
            },
            {
                "name": "Context",
                "options": ["--workspace"],
            },
        ],
        "firecube chunks delete-span": [
            {
                "name": "Required",
                "options": ["--target"],
            },
            {
                "name": "Filtering",
                "options": ["--run-id", "--batch-id", "--group", "--meta", "--include-replaced"],
            },
            {
                "name": "Safety",
                "options": ["--dry-run", "--force", "--yes-i-really-mean-it"],
            },
            {
                "name": "Advanced",
                "options": ["--workspace"],
            },
        ],
        "firecube chunks runs list": [
            {
                "name": "Required",
                "options": ["--target"],
            },
            {
                "name": "Output",
                "options": ["--status", "--format", "--workspace"],
            },
        ],
        "firecube chunks runs abandon": [
            {
                "name": "Required",
                "options": ["--target", "--run-id", "--reason"],
            },
            {
                "name": "Safety",
                "options": ["--dry-run", "--yes-i-really-mean-it"],
            },
            {
                "name": "Advanced",
                "options": ["--workspace"],
            },
        ],
        "firecube chunks claims clear": [
            {
                "name": "Scope",
                "options": ["--domain", "--all-stale"],
            },
            {
                "name": "Required",
                "options": ["--target"],
            },
            {
                "name": "Safety",
                "options": ["--dry-run", "--yes-i-really-mean-it"],
            },
            {
                "name": "Advanced",
                "options": ["--workspace", "--force"],
            },
        ],
        "firecube catalog intake": [
            {
                "name": "Required",
                "options": ["--target", "--output", "--collection-id"],
            },
            {
                "name": "Optional",
                "options": [
                    "--include-storage-options",
                    "--no-storage-options",
                    "--storage-type",
                    "--storage-driver",
                    "--storage-anonymous",
                ],
            },
        ],
        "firecube zarr validate": [
            {
                "name": "Required",
                "options": ["--target", "--group"],
            },
            {
                "name": "Validation",
                "options": [
                    "--timeout",
                    "--max-chunks",
                    "--on-timeout",
                    "--storage-type",
                    "--storage-driver",
                    "--storage-anonymous",
                ],
            },
        ],
        "firecube zarr slots": [
            {
                "name": "Required",
                "options": ["--target", "--write-mode"],
            },
            {
                "name": "Input",
                "options": ["--input-data", "--input-filters", "--product-name"],
            },
            {
                "name": "Storage",
                "options": ["--storage-type", "--storage-driver", "--storage-anonymous"],
            },
            {
                "name": "Planning",
                "options": ["--slot-size", "--no-resume", "--format", "--yes-i-really-mean-it"],
            },
        ],
        "firecube zarr multires": [
            {
                "name": "Required",
                "options": [
                    "--target",
                    "--storage-type",
                    "--storage-driver",
                    "--storage-anonymous",
                ],
            },
            {
                "name": "Levels",
                "options": ["--resolutions"],
            },
        ],
        "firecube zarr preallocate": [
            {
                "name": "Required",
                "options": ["--target", "--write-mode"],
            },
            {
                "name": "Input",
                "options": ["--input-data", "--input-filters", "--product-name"],
            },
            {
                "name": "Storage",
                "options": ["--storage-type", "--storage-driver", "--storage-anonymous"],
            },
            {
                "name": "Advanced",
                "options": ["--option"],
            },
        ],
        "firecube parquet validate": [
            {
                "name": "Required",
                "options": ["--target"],
            },
            {
                "name": "Options",
                "options": ["--storage-type", "--storage-driver", "--storage-anonymous"],
            },
        ],
        "firecube parquet consolidate": [
            {
                "name": "Required",
                "options": ["--target", "--output"],
            },
            {
                "name": "Options",
                "options": [
                    "--codec",
                    "--storage-type",
                    "--storage-driver",
                    "--storage-anonymous",
                ],
            },
        ],
        "firecube plugins list": [
            {
                "name": "Options",
                "options": ["--format"],
            },
        ],
        "firecube plugins describe": [
            {
                "name": "Options",
                "options": ["--format"],
            },
        ],
        "firecube plugins explain": [
            {
                "name": "Options",
                "options": ["--format"],
            },
        ],
        "firecube plugins install": [
            {
                "name": "Options",
                "options": ["--editable"],
            },
        ],
        "firecube advise batch-size": [
            {
                "name": "Required",
                "options": ["--target", "--group"],
            },
            {
                "name": "Options",
                "options": ["--storage-type", "--storage-driver", "--storage-anonymous"],
            },
        ],
        "firecube advise compliance": [
            {
                "name": "Required",
                "options": ["--profile", "--target", "--group"],
            },
            {
                "name": "Options",
                "options": [
                    "--format",
                    "--strict",
                    "--storage-type",
                    "--storage-driver",
                    "--storage-anonymous",
                ],
            },
        ],
        "firecube archive info": [
            {
                "name": "Required",
                "options": ["--archive"],
            },
            {
                "name": "Options",
                "options": ["--format"],
            },
        ],
        "firecube archive validate": [
            {
                "name": "Required",
                "options": ["--archive"],
            },
            {
                "name": "Checks",
                "options": ["--quick"],
            },
        ],
        "firecube archive list": [
            {
                "name": "Required",
                "options": ["--archive"],
            },
        ],
        "firecube chunks claims list": [
            {
                "name": "Filtering",
                "options": ["--target"],
            },
            {
                "name": "Output",
                "options": ["--format"],
            },
            {
                "name": "Advanced",
                "options": ["--workspace"],
            },
        ],
        "firecube chunks compact rebuild": [
            {
                "name": "Required",
                "options": ["--target"],
            },
            {
                "name": "Safety",
                "options": ["--dry-run"],
            },
            {
                "name": "Output",
                "options": ["--format"],
            },
            {
                "name": "Advanced",
                "options": ["--workspace"],
            },
        ],
        "firecube chunks compact status": [
            {
                "name": "Required",
                "options": ["--target"],
            },
            {
                "name": "Output",
                "options": ["--format"],
            },
            {
                "name": "Advanced",
                "options": ["--workspace"],
            },
        ],
    }
)


@click.group(cls=FirecubeGroup, context_settings=CONTEXT_SETTINGS)
@click.version_option(package_name="firecube", message="Firecube %(version)s")
@click.option(
    "--config-file",
    type=click.Path(path_type=Path),
    help="Firecube TOML config file (default: ~/.config/firecube/config.toml)",
)
@click.option(
    "--debug", is_flag=True, help="Print the traceback of an error; sets FIRECUBE_DEBUG=1."
)
@click.pass_context
def cli(ctx: click.Context, config_file: Path | None, debug: bool) -> None:
    """A plugin-driven batch ingestion engine for building and maintaining operational analysis-ready data cubes

    Firecube handles the operational work of building and maintaining cubes,
    so you can focus on the data. Writes Zarr and Parquet stores with
    built-in resume safety, idempotent chunk tracking, and multi-resolution
    support. Run firecube ingest to start a job, or explore subcommands for
    storage management and diagnostics.
    """
    ctx.ensure_object(dict)
    if debug:
        enable_debug(ctx)
    if config_file is not None:
        ctx.obj["config_file"] = config_file
    # Each group initialises observability itself; adopt is a top-level command, so it starts here.
    if ctx.invoked_subcommand == "adopt":
        start_observability(ctx, "firecube-adopt")


@cli.command(
    epilog="""\b
Examples:
  # list available options for a plugin
  firecube ingest <plugin> --show-options
  # run ingestion from a local source to a local target
  firecube ingest <plugin> \\
    --input-data file:///data/raw \\
    --target file:///data/products/MY_PRODUCT.zarr \\
    --product-name <name> \\
    --write-mode direct
  # run with staged write mode (write locally then upload)
  firecube ingest <plugin> \\
    --input-data file:///data/raw \\
    --target s3://bucket/MY_PRODUCT.zarr \\
    --product-name <name> \\
    --write-mode staged
  # show what a run would do, and write nothing
  firecube ingest <plugin> \\
    --input-data file:///data/raw \\
    --target file:///data/products/MY_PRODUCT.zarr \\
    --write-mode direct \\
    --dry-run
  # pass plugin-specific options
  firecube ingest <plugin> \\
    --input-data file:///data/raw \\
    --target file:///data/products/MY_PRODUCT.zarr \\
    --write-mode direct \\
    --option horizon=LST \\
    --option no_progress=true
See also: firecube plugins list, firecube chunks list, firecube advise batch-size
""",
)
@click.argument("plugin")
@input_data_option()
@input_filters_option
@stac_search_option
@click.option(
    "-t",
    "--target",
    type=str,
    required=False,
    help=("Target product URI required (file:///abs/path or s3://bucket/key); -t short available."),
)
@click.option(
    "--product-name",
    "product_name",
    default=None,
    help=(
        "Logical product name. Overrides the per-plugin config default_product_name "
        "and the plugin class PRODUCT_NAME. The store refuses a name that differs "
        "from the one it records."
    ),
)
@storage_type_option(
    required=False,
    extra_help=(
        "Inferred from URI scheme when omitted (file://→local, s3://→s3). "
        "Explicit value overrides inference and is rejected on mismatch."
    ),
)
@storage_driver_option(
    required=False,
    extra_help=("Defaults to fsspec; overridable via FIRECUBE_STORAGE_DRIVER or [storage].driver."),
)
@write_mode_option(required=False, extra_help="Required. No local-target inference.")
@click.option(
    "--slot-start",
    "slot_start",
    type=int,
    default=None,
    help="Parallel ingestion: first slot index (inclusive).",
)
@click.option(
    "--slot-end",
    "slot_end",
    type=int,
    default=None,
    help="Parallel ingestion: last slot index (exclusive).",
)
@click.option(
    "--slot-size",
    "slot_size",
    type=int,
    default=None,
    help="Slot size for orchestrated parallel ingestion range derivation.",
)
@click.option(
    "--slot-group",
    default=None,
    help=(
        "Group name this worker owns when running multi-group parallel "
        "ingestion. Only workers with matching group are scheduled writes for "
        "that group. Defaults to None (all groups — single-group or "
        "non-parallel mode)."
    ),
)
@click.option(
    "--suppress-static-emission-for-non-owner",
    "suppress_static_emission_for_non_owner",
    is_flag=True,
    help=(
        "skip writes of static (non-time-indexed) arrays on this worker unless its "
        "--slot-start equals --static-owner-slot-start; pass to every fan-out worker "
        "so exactly one of them writes shared arrays such as latitude and longitude"
    ),
)
@click.option(
    "--static-owner-slot-start",
    "static_owner_slot_start",
    type=int,
    default=None,
    help=(
        "slot-start of the worker that writes static arrays; take the value from the "
        "static_owner field in the 'firecube zarr slots --format json' plan and pass "
        "the same value to every worker together with "
        "--suppress-static-emission-for-non-owner"
    ),
)
@click.option("--in-memory", is_flag=True, help="use in-memory DuckDB")
@dry_run_flag
@click.option(
    "--option",
    "extra_options",
    multiple=True,
    type=TypedOptionsParam(),
    help="Plugin/engine option in key=value form.",
)
@click.option(
    "--show-options",
    is_flag=True,
    help="show available options for the specified plugin and exit",
)
@click.pass_context
def ingest(
    ctx: click.Context,
    plugin: str,
    input_data: tuple[str, ...],
    input_filters: list[str] | None,
    stac_search: dict[str, Any] | None,
    target: str | None,
    product_name: str | None,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    write_mode: str | None,
    slot_start: int | None,
    slot_end: int | None,
    slot_size: int | None,
    slot_group: str | None,
    suppress_static_emission_for_non_owner: bool,
    static_owner_slot_start: int | None,
    in_memory: bool,
    dry_run: bool,
    extra_options,
    show_options: bool,
) -> None:
    """run an ingestion job for a plugin

    The plugin handles source reading; firecube manages write strategy (staged
    or direct), pipeline parallelism, and chunk tracking. Use --option to pass
    plugin-specific overrides, or --show-options to list available options for
    a plugin. --dry-run prints the plan and writes nothing; it exits 1 when a
    check would block the run.
    """
    extra_options = coerce_options_for_plugin(plugin, extra_options)
    ingest_cfg: IngestCommandConfig | None = None
    if not show_options:
        storage_type_resolved: str | None = storage_type
        if target is not None:
            target_uri = parse_and_validate_uri(target, param_hint="--target")
            storage_type_resolved = apply_smart_default(target_uri, storage_type)
        # storage_driver flows through unresolved; build_storage_config handles
        # env > config > default precedence downstream.

        ingest_cfg = IngestCommandConfig(
            plugin=plugin,
            input_data=input_data,
            target=target or "",
            write_mode=write_mode,
            storage_type=storage_type_resolved,
            storage_driver=storage_driver,
            product_name=product_name,
            in_memory=in_memory,
            options=dict(extra_options),
        )

    if not show_options and target is None:
        raise click.ClickException("Missing option '--target'.")

    plugins = discover_ingestors()
    if plugin not in plugins:
        raise click.ClickException(f"Unknown plugin: {plugin}")

    ingestor_cls = plugins[plugin]

    if show_options:
        _print_plugin_options(plugin, ingestor_cls)
        return
    explicit_config = ctx.obj.get("config_file")
    cfg = load_config_file(explicit_config, strict=explicit_config is not None)
    options = get_plugin_defaults(cfg, plugin)
    options.pop("default_product_name", None)
    resolved_filters = resolve_input_filters(ctx, plugin, input_filters, defaults=options)
    if resolved_filters is not None:
        options["input_filters"] = resolved_filters
    admitted, stac_search = admit_sources(
        ctx, plugin, input_data, stac_search, command="firecube ingest", defaults=options
    )
    if stac_search is not None:
        options["stac_search"] = stac_search
    sources = list(admitted)
    for value in sources:
        parse_and_validate_source_uri(value, param_hint="--input-data")

    start_observability(ctx, f"firecube-ingestor-{plugin}")
    with span(
        "firecube.cli.ingest",
        attributes={
            "firecube.plugin": plugin,
            "firecube.write_mode": str(write_mode or ""),
        },
    ):
        assert ingest_cfg is not None
        resolved_slot_start, resolved_slot_end, resolved_slot_group = resolve_slot_window(
            slot_start, slot_end, slot_size, slot_group, env=os.environ
        )
        set_current_span_attribute("firecube.write_mode", str(ingest_cfg.write_mode))
        resolved_product_name = resolve_product_name(
            ctx, plugin, ingestor_cls, ingest_cfg.product_name
        )

        storage_overrides: dict[str, object | None] = {
            "storage_type": str(ingest_cfg.storage_type)
            if ingest_cfg.storage_type is not None
            else None,
            "storage_driver": str(ingest_cfg.storage_driver)
            if ingest_cfg.storage_driver is not None
            else None,
            "anonymous": storage_anonymous,
        }
        storage_config = get_storage_config(ctx, overrides=storage_overrides, cache=False)
        try:
            # The plugin class declares the format; BaseIngestor declares "zarr".
            product = ctx.with_resource(
                open_product(
                    parse_and_validate_uri(ingest_cfg.target, param_hint="--target"),
                    format=str(getattr(ingestor_cls, "output_format", "zarr")),
                    driver=StorageDriverConfig.from_storage_config(storage_config),
                    product_name=resolved_product_name,
                    require_label=False,
                )
            )
        except ValueError as exc:
            raise click.UsageError(render(exc)) from exc

        for key, coerced_value in extra_options:
            options[key] = coerced_value
        try:
            upload_workers = int(options.get("upload_workers", 4))
        except (TypeError, ValueError) as exc:
            raise click.BadParameter("upload_workers must be an integer >= 1.") from exc
        given_options = dict(options)
        options.pop("upload_workers", None)
        run_settings: dict[str, Any] = {
            key: options.pop(key) for key in _RUN_SETTING_KEYS if key in options
        }

        plugin_target = product.identity.product_uri.to_str()
        log.debug(
            "Ingest target wiring (target=%s plugin_target=%s product_name=%s write_mode=%s storage_type=%s)",
            ingest_cfg.target,
            plugin_target,
            product.label,
            ingest_cfg.write_mode,
            storage_config.storage_type,
        )
        try:
            with sigterm_interrupts():
                result = product.ingest(
                    plugin,
                    sources=sources,
                    write_mode=str(ingest_cfg.write_mode),
                    options=options,
                    upload_workers=upload_workers,
                    in_memory=ingest_cfg.in_memory,
                    slot_window=None
                    if resolved_slot_start is None or resolved_slot_end is None
                    else (resolved_slot_start, resolved_slot_end),
                    slot_group=resolved_slot_group,
                    slot_size=slot_size,
                    suppress_static_emission_for_non_owner=suppress_static_emission_for_non_owner,
                    static_owner_slot_start=static_owner_slot_start,
                    dry_run=dry_run,
                    **run_settings,
                )
        except (ConfigurationError, ValueError, FileNotFoundError) as exc:
            _map_ingest_rule(exc, plugin, ingestor_cls, given_options)
            raise
        warn_if_consolidated_image_is_stale(result, plugin_target)

        if result.manifest:
            click.echo(json.dumps(result.manifest, indent=2))
            if dry_run and result.manifest["plan"]["blocked"]:
                raise click.exceptions.Exit(ExitCode.CHECK_FAILED)
        else:
            click.echo(
                json.dumps(
                    {
                        "output_path": result.outputs.primary,
                        "output_format": result.output_format,
                    },
                    indent=2,
                )
            )


register_groups(cli)


def _print_plugin_options(plugin_name: str, ingestor_cls: type) -> None:
    """Introspect and print available options for a plugin using tiered config."""
    click.echo(f"Available options for plugin '{plugin_name}':\n")

    if not hasattr(ingestor_cls, "describe_options"):
        click.echo("  (Plugin does not support option introspection)")
        return

    # Helper method on BaseIngestor returning dict[Tier, list[str]]
    tiers = ingestor_cls.describe_options()

    for tier, keys in tiers.items():
        if not keys:
            continue

        click.echo(f"[{tier}]")
        for key in keys:
            owning_flag = _TYPED_FLAG_OWNED_KEYS.get(key)
            if owning_flag is not None:
                click.echo(f"  {owning_flag}")
            else:
                click.echo(f"  --option {key}")
        click.echo("")


if __name__ == "__main__":
    cli()

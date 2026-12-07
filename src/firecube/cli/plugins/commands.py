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

"""Plugin inspection commands for the Firecube CLI."""

from __future__ import annotations

import contextlib
import csv
import importlib
import json
import sys
from pathlib import Path

import click

from firecube.cli._errors import render
from firecube.cli._observability import start_observability
from firecube.core.errors import FirecubeError
from firecube.ingestor.registry.metadata import (
    get_plugin_descriptor,
    list_plugins,
)

from .introspect import describe_plugin, explain_plugin
from .mgmt import install_plugin, uninstall_plugin
from .registry import get_plugin_cli_command, list_plugin_cli_names


def _load_plugin_cli(plugin: str) -> click.Command:
    """Load a plugin-provided click command exposed under `firecube plugins <plugin> ...`."""

    # Priority 1: Entry Point (v1 Contract)
    cmd = get_plugin_cli_command(plugin)
    if cmd:
        if not isinstance(cmd, click.Command):
            raise click.ClickException(
                f"Plugin '{plugin}' CLI entry point is not a valid Click Command or Group."
            )
        cmd.name = plugin
        return cmd

    # Priority 2: Legacy Convention & Graceful Failure
    try:
        descriptor = get_plugin_descriptor(plugin)
    except KeyError as exc:
        # Graceful failure for missing plugins
        hint = (
            f"Plugin '{plugin}' not found. To install it, try:\n  uv pip install firecube-"
            f"{plugin.replace('_', '-')}"
        )
        raise click.UsageError(hint) from exc

    module_root = descriptor.module.split(".", 1)[0]
    cli_module = f"{module_root}.plugin_cli"
    # Convention: plugin can provide `<root>.plugin_cli:cli` (click.Command / click.Group).
    try:
        mod = importlib.import_module(cli_module)
    except ModuleNotFoundError as exc:
        # Only the plugin's own absent `plugin_cli` means an ingestor-only plugin; a missing
        # module that `plugin_cli` itself imports reaches the CLI error boundary.
        if exc.name != cli_module:
            raise
        raise click.ClickException(
            f"Plugin '{plugin}' does not expose CLI commands via 'firecube.plugin_cli' entry point "
            f"or '{module_root}.plugin_cli:cli' convention."
        ) from exc

    cmd = getattr(mod, "cli", None)
    if not isinstance(cmd, click.Command):
        raise click.ClickException(
            f"Plugin '{plugin}' has '{module_root}.plugin_cli', but it does not define a click command named 'cli'."
        )

    # Ensure usage/help shows the plugin identifier (not the underlying function name).
    cmd.name = plugin
    return cmd


class PluginsGroup(click.Group):
    """`firecube plugins ...` with dynamic subcommands for installed plugins."""

    def list_commands(self, ctx: click.Context) -> list[str]:
        commands = set(super().list_commands(ctx))
        with contextlib.suppress(Exception):
            commands.update(list_plugin_cli_names())
        return sorted(commands)

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        cmd = super().get_command(ctx, cmd_name)
        if cmd is not None:
            return cmd

        # Fall back to plugin-specific subcommands.
        # Propagate exceptions (like UsageError from missing plugin) to let Click handle them.
        return _load_plugin_cli(cmd_name)


@click.group(context_settings={"help_option_names": ["-h", "--help"]}, cls=PluginsGroup)
@click.pass_context
def plugins(ctx: click.Context) -> None:
    """inspect installed ingestion plugins

    Plugins are discovered via Python entry points (firecube.plugins); use
    plugins list to see what is installed and plugins describe to explore
    a plugin's options.
    """

    start_observability(ctx, "firecube-plugins")


def _echo_json(data: object) -> None:
    click.echo(json.dumps(data, indent=2))


_LIST_COLUMNS: tuple[str, ...] = ("name", "module", "description")


def _plugin_row(name: str) -> dict[str, str]:
    """Return the name, module and first description line of one plugin.

    A descriptor failure propagates to the root error boundary, as it does for describe.
    """

    descriptor = get_plugin_descriptor(name)
    lines = (descriptor.description or "").splitlines()
    return {
        "name": name,
        "module": descriptor.module,
        "description": lines[0].strip() if lines else "",
    }


@plugins.command(
    "list",
    epilog="""\b
Examples:
  # list all available plugins in table format
  firecube plugins list

\b
  # list as JSON for scripting
  firecube plugins list -f json

See also: firecube plugins describe, firecube ingest
""",
)
@click.option(
    "-f", "--format", "output_format", type=click.Choice(["table", "json", "csv"]), default="table"
)
def list_plugins_cmd(output_format: str) -> None:
    """list all registered plugins

    Lists all registered ingestion plugins discovered via entry points. Shows
    plugin name, module path, and a short description for each installed
    plugin. Use -f to control output format.
    """

    rows = [_plugin_row(name) for name in list_plugins()]
    if output_format == "json":
        _echo_json(rows)
        return
    if output_format == "csv":
        writer = csv.DictWriter(sys.stdout, fieldnames=_LIST_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
        return
    if not rows:
        click.echo("No plugins registered.")
        return
    widths = {col: max(len(col), *(len(row[col]) for row in rows)) for col in _LIST_COLUMNS}
    for line in [dict(zip(_LIST_COLUMNS, _LIST_COLUMNS, strict=True)), *rows]:
        click.echo("  ".join(line[col].ljust(widths[col]) for col in _LIST_COLUMNS).rstrip())


# describe and explain are now in plugin_introspect


@plugins.command(
    "create",
    epilog="""\b
Examples:
  # create a new plugin with interactive prompts
  firecube plugins create my-plugin

\b
  # create non-interactively with explicit options
  firecube plugins create my-plugin --target-dir /src --author "Jane Doe" --template zarr --non-interactive

See also: firecube plugins install, firecube plugins describe
""",
)
@click.argument("name")
@click.option(
    "--target-dir",
    type=click.Path(path_type=Path),
    default=Path.cwd(),
    help="target directory (default: current directory)",
)
@click.option("--author", help="author name")
@click.option("--email", help="author email")
@click.option(
    "--license",
    help=(
        "SPDX license identifier or expression (e.g. MIT, Apache-2.0, GPL-3.0-or-later); "
        "other values are recorded as LicenseRef-<value>"
    ),
)
@click.option(
    "--template",
    type=click.Choice(["zarr", "parquet", "base"]),
    help="ingestor template to use (default: zarr)",
)
@click.option(
    "--write-strategy",
    type=click.Choice(["xarray", "zarr-python"]),
    help="Zarr write strategy: 'xarray' (default, append-based) or 'zarr-python' (direct region writes)",
)
@click.option("--non-interactive", is_flag=True, help="do not ask interactive questions")
def create_plugin(
    name: str,
    target_dir: Path,
    author: str | None,
    email: str | None,
    license: str | None,
    template: str | None,
    write_strategy: str | None,
    non_interactive: bool,
) -> None:
    """create a new plugin project structure"""

    from firecube.ingestor.devtools.scaffolding import (
        create_plugin_structure,
        validate_plugin_name,
    )

    def _plugin_name(value: str) -> str:
        try:
            return validate_plugin_name(value)
        except ValueError as exc:
            raise click.BadParameter(render(exc), param_hint="NAME") from exc

    # Interactive Wizard
    if not non_interactive:
        click.echo("Creating a new Firecube plugin.")
        name = click.prompt("Plugin Name", default=name, value_proc=_plugin_name)

        if not author:
            author = click.prompt("Author Name", default="Firecube Developer")
        if not email:
            email = click.prompt("Author Email", default="dev@example.com")
        if not license:
            license = click.prompt("License", default="MIT")
        if not template:
            template = click.prompt(
                "Template",
                default="zarr",
                type=click.Choice(["zarr", "parquet", "base"]),
            )
        if template == "zarr" and not write_strategy:
            write_strategy = click.prompt(
                "Zarr write strategy",
                default="xarray",
                type=click.Choice(["xarray", "zarr-python"]),
            )

    name = _plugin_name(name)
    if write_strategy and template in ("parquet", "base"):
        raise click.UsageError(
            f"--write-strategy applies only to --template zarr, not --template {template}."
        )

    # Apply defaults for non-interactive mode if flags weren't provided
    author = author or "Firecube Developer"
    email = email or "dev@example.com"
    license = license or "MIT"
    template = template or "zarr"

    # Resolve zarr template variant based on write strategy
    resolved_template = template
    if template == "zarr" and write_strategy == "zarr-python":
        resolved_template = "direct_zarr"

    try:
        project_path = create_plugin_structure(
            name,
            target_dir,
            author_name=author,
            author_email=email,
            license=license,
            template_type=resolved_template,
        )
    except FirecubeError:
        raise
    except (ValueError, FileExistsError) as exc:
        raise click.ClickException(render(exc)) from exc

    ingestor_file = next((project_path / "src").glob("*/ingestor.py"))
    click.echo(f"✨ Created plugin project: {project_path}")
    click.echo("\nNext steps:")
    click.echo(f"  cd {project_path}")
    click.echo("  uv sync")
    click.echo(f"  # implement the generated hook in {ingestor_file.relative_to(project_path)}")
    click.echo("  # then follow README.md to test, install, and run an ingestion")
    click.echo("\nTo install into an existing Firecube environment instead:")
    click.echo(f"  firecube plugins install --editable {project_path}")


plugins.add_command(install_plugin)
plugins.add_command(uninstall_plugin)
plugins.add_command(describe_plugin)
plugins.add_command(explain_plugin)

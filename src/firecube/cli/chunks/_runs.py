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

import json
import re
import sys
from collections.abc import Sequence
from pathlib import Path

import click

from firecube.cli._shared_options import dry_run_flag, format_option, target_uri_option, yes_flag
from firecube.core.controlplane.types import RunInfo
from firecube.core.errors import ConfigurationError, ProductLabelMissingError

from ._manager import target_product


@click.group("runs")
def runs_group() -> None:
    """manage ingestion run records

    inspect and manage tracked chunk runs."""


_GROUP_UNSAFE = re.compile(r"[\s%:,\[\]()]")


def _scope_cell(run: RunInfo) -> str:
    """Return the scope of a run as one token: ``[s,e)``, ``group``, ``group:[s,e)`` or ``-``.

    The group is percent-encoded for whitespace and ``% : , [ ] ( )``. A group named ``-`` is
    written ``%2D`` so it never reads as the empty scope. An empty group is written ``%00``,
    which no encoded group produces because every ``%`` of a group becomes ``%25``.
    """
    group = run.slot_group
    if group is not None:
        group = _GROUP_UNSAFE.sub(lambda m: "".join(f"%{b:02X}" for b in m[0].encode()), group)
        if group == "":
            group = "%00"
        elif group == "-":
            group = "%2D"
    span = f"[{run.slot_range[0]},{run.slot_range[1]})" if run.slot_range is not None else None
    if group is None:
        return span or "-"
    return group if span is None else f"{group}:{span}"


def _echo_claims(
    *, released: Sequence[str], skipped: Sequence[str], indent: str = "", dry_run: bool = False
) -> None:
    release, leave = ("Would release", "Would leave") if dry_run else ("Released", "Left")
    for domain in released:
        click.echo(f"{indent}{release} claim {domain}")
    for domain in skipped:
        click.echo(f"{indent}{leave} claim {domain}")


def _projection_leave_text(run: RunInfo) -> str | None:
    """Say how abandoning a damaged run with event segments changes the projection; else None."""
    if not run.is_damaged or run.parts == 0:
        return None
    return (
        f"Run '{run.run_id}' is damaged ({run.error}). It has "
        f"{run.parts} event segment(s). Abandoning it makes its spans leave the projection."
    )


def _require_confirmation_naming_projection(run: RunInfo) -> None:
    """Refuse an unconfirmed abandon of a damaged run that has event segments.

    Raises:
        click.UsageError: The run is damaged and has segments, so its spans leave the
            projection when it is abandoned. The message names the reason.
    """
    text = _projection_leave_text(run)
    if text is not None:
        raise click.UsageError(f"{text} Re-run with --yes-i-really-mean-it to abandon it.")


def _echo_skipped_damaged(run_ids: Sequence[str], *, dry_run: bool, indent: str = "") -> None:
    """List the runs a sweep skips because their record is damaged."""
    if not run_ids:
        return
    verb = "Would skip" if dry_run else "Skipped"
    click.echo(f"{indent}{verb} damaged (abandon each by --run-id):")
    for run_id in run_ids:
        click.echo(f"{indent}  - {run_id} (damaged)")


def _echo_abandon_sweep_result(
    *,
    product_name: str,
    previewed: Sequence[str],
    abandoned: Sequence[str],
    skipped_fresh: Sequence[str],
    skipped_already_terminal: Sequence[str],
    skipped_damaged: Sequence[str],
    released_claims: Sequence[str],
    skipped_claims: Sequence[str],
    dry_run: bool,
) -> None:
    """Print a sweep result; claim and damaged-run lines print whenever the result has them."""
    if not previewed:
        click.echo("No stale runs found.")
        _echo_claims(released=released_claims, skipped=skipped_claims, dry_run=dry_run)
        _echo_skipped_damaged(skipped_damaged, dry_run=dry_run)
        return

    if dry_run:
        click.echo(f"[dry-run] Would abandon stale runs for {product_name}:")
        for run_id in previewed:
            click.echo(f"  - {run_id}")
        _echo_claims(released=released_claims, skipped=skipped_claims, indent="  ", dry_run=True)
        _echo_skipped_damaged(skipped_damaged, dry_run=True, indent="  ")
        return

    click.echo(f"Abandoned stale runs for {product_name}:")
    if abandoned:
        click.echo("  Abandoned:")
        for run_id in abandoned:
            click.echo(f"    - {run_id}")
    _echo_claims(released=released_claims, skipped=skipped_claims, indent="  ")
    if skipped_fresh:
        click.echo("  Skipped fresh:")
        for run_id in skipped_fresh:
            click.echo(f"    - {run_id}")
    if skipped_already_terminal:
        click.echo("  Skipped already terminal:")
        for run_id in skipped_already_terminal:
            click.echo(f"    - {run_id}")
    _echo_skipped_damaged(skipped_damaged, dry_run=False, indent="  ")


@runs_group.command(
    "list",
    epilog="""\b
Examples:
  # list all runs for a product
  firecube chunks runs list --target file:///data/products/MY_PRODUCT.zarr

\b
  # filter by status
  firecube chunks runs list --target file:///data/products/MY_PRODUCT.zarr --status started

\b
  # output as JSON
  firecube chunks runs list --target file:///data/products/MY_PRODUCT.zarr -f json

See also: firecube chunks runs abandon, firecube chunks list
""",
)
@target_uri_option("inspect")
@click.option(
    "--status",
    default=None,
    help="filter runs by status (started, complete, failed, abandoned, damaged)",
)
@click.option("--workspace", type=click.Path(path_type=Path), help="workspace directory override")
@format_option(("table", "json"))
@click.pass_context
def list_cmd(
    ctx: click.Context,
    target: str,
    status: str | None,
    workspace: Path | None,
    output_format: str,
) -> None:
    """list tracked ingestion runs

    list tracked ingestion runs for a product from the .firecube/ control
    plane. shows run status (started, complete, failed, abandoned, damaged),
    timestamps, and span counts. a damaged run shows why its record is unreadable.
    use to identify stuck or failed runs before abandoning"""
    product = target_product(ctx, target)
    product_name = product.label
    runs = product.records.list_runs(status=status, order="listing")

    if output_format == "json":
        click.echo(
            json.dumps(
                [
                    {
                        "product": run.product,
                        "run_id": run.run_id,
                        "status": run.status,
                        "started_at": run.started_at,
                        "updated_at": run.updated_at,
                        "completed_at": run.completed_at,
                        "slot_range": (
                            list(run.slot_range) if run.slot_range is not None else None
                        ),
                        "slot_group": run.slot_group,
                        "events": run.events,
                        "parts": run.parts,
                        "stale": run.stale,
                        "error": run.error,
                        "timestamps_skipped": run.timestamps_skipped,
                    }
                    for run in runs
                ],
                indent=2,
            )
        )
        return

    if not runs:
        click.echo(f"No runs found for {product_name}.")
        return

    show_skipped = any(run.timestamps_skipped > 0 for run in runs)
    show_scope = any(run.slot_range is not None or run.slot_group is not None for run in runs)
    header = f"{'Run ID':<36} {'Status':<10} {'State':<8} {'Parts':<5} {'Events':<6}"
    if show_skipped:
        header = f"{header} {'Skipped':<7}"
    if show_scope:
        header = f"{header} Scope"
    click.echo(header)
    click.echo("-" * (87 if show_skipped else 80) + "-" * (6 if show_scope else 0))

    # The ledger keeps a finished run finished when its run.json is damaged. Only the damaged
    # filter reads every run.json, so only its rows of such runs carry the damage.
    every_row_damaged = status == "damaged"
    for run in runs:
        # A damaged run's age cannot be trusted, so it is neither stale nor active.
        state = "-" if run.is_damaged else "stale" if run.stale else "active"
        row = f"{run.run_id:<36} {run.status:<10} {state:<8} {run.parts:<5} {run.events:<6}"
        if show_skipped:
            row = f"{row} {run.timestamps_skipped:<7}"
        if show_scope:
            row = f"{row} {_scope_cell(run)}"
        click.echo(row)
        if run.is_damaged or every_row_damaged:
            click.echo(f"  damaged: {run.error}")


@runs_group.command(
    "abandon",
    epilog="""\b
Examples:
  # preview what would be abandoned
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --run-id <run-id> --reason "crashed" --dry-run

\b
  # abandon a stuck run in non-interactive context
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --run-id <run-id> --reason "process crashed" \\
      --yes-i-really-mean-it

\b
  # preview every stale non-terminal run (bulk mode never prompts)
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --all-stale --reason "cluster crash"

\b
  # abandon every stale non-terminal run
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --all-stale --reason "cluster crash" \\
      --yes-i-really-mean-it

See also: firecube chunks runs list, firecube chunks list
""",
)
@target_uri_option("inspect")
@click.option(
    "--run-id",
    default=None,
    help="run identifier (mutually exclusive with --all-stale)",
)
@click.option(
    "--all-stale",
    is_flag=True,
    default=False,
    help=(
        "preview all stale non-terminal runs for the product; abandon them only with "
        "--yes-i-really-mean-it (mutually exclusive with --run-id)"
    ),
)
@click.option("--reason", required=True, help="operator reason for abandonment")
@click.option("--workspace", type=click.Path(path_type=Path), help="workspace directory override")
@dry_run_flag
@yes_flag
@click.pass_context
def abandon_cmd(
    ctx: click.Context,
    target: str,
    run_id: str | None,
    all_stale: bool,
    reason: str,
    workspace: Path | None,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """mark a stuck run as abandoned

    mark a non-terminal ingestion run as abandoned to unblock resume. a run
    stuck in 'started' state blocks future ingestion for that product. use this
    after confirming the original process is no longer active.

    abandoning also releases the run's write claims and prints each one; a
    claim whose owner is ambiguous stays and prints as 'Left claim'. a run that
    is already terminal keeps its status and still has its claims released.
    when the claims cannot be listed, the abandon is still recorded and the
    command exits 1; run it again to release them. a committed --all-stale
    sweep releases a claim only when it is stale, for the runs it abandons and
    runs already terminal; a fresh claim prints as 'Left claim'.

    a damaged run that has event segments needs --yes-i-really-mean-it even in
    a terminal, because its spans leave the projection. --all-stale skips damaged
    runs and lists them; abandon each one by --run-id.

    --all-stale never prompts. without --yes-i-really-mean-it it lists stale
    runs and the claims it would release as a dry run; with the flag it
    abandons them. single-run operations
    prompt in a terminal and require the flag in non-TTY contexts."""
    if (run_id is not None) == all_stale:
        raise click.UsageError("Provide exactly one of --run-id or --all-stale.")

    if all_stale:
        product = target_product(ctx, target)
        product_name = product.label
        effective_dry_run = dry_run or not yes_i_really_mean_it
        sweep = product.chunks.runs.abandon_stale(reason=reason, dry_run=effective_dry_run)
        _echo_abandon_sweep_result(
            product_name=product_name,
            previewed=sweep.previewed,
            abandoned=sweep.abandoned,
            skipped_fresh=sweep.skipped_fresh,
            skipped_already_terminal=sweep.skipped_already_terminal,
            skipped_damaged=sweep.skipped_damaged,
            released_claims=sweep.released_claims,
            skipped_claims=sweep.skipped_claims,
            dry_run=effective_dry_run,
        )
        return

    assert run_id is not None
    # A blank reason is refused before the prompt and the dry run, as the abandon itself refuses it.
    if not reason.strip():
        raise ConfigurationError("The reason of an abandon must not be empty.")

    product = None
    if not dry_run and not yes_i_really_mean_it:
        # A store that records no label has no run to read; the generic confirmation below
        # asks first, and the abandon then fails on the label. Any other error from opening
        # the store or reading the run propagates, so no prompt precedes a failed read.
        try:
            product = target_product(ctx, target)
        except ProductLabelMissingError:
            product = None
        else:
            _require_confirmation_naming_projection(product.records.read_run(run_id))
        if not sys.stdin.isatty():
            raise click.UsageError(
                "Confirmation required: re-run with --yes-i-really-mean-it or run interactively."
            )
        click.confirm(f"Abandon run '{run_id}'?", abort=True)

    if product is None:
        product = target_product(ctx, target)
    product_name = product.label
    if dry_run:
        # The dry run reads the run as the abandon would, and writes nothing.
        preview = product.chunks.runs.abandon(run_id, reason=reason, dry_run=True)
        click.echo(
            f"[dry-run] Would abandon run '{run_id}' for product "
            f"'{product_name}' (reason: {reason})"
        )
        if preview.confirmation_required:
            click.echo(
                f"[dry-run] Run '{run_id}' is damaged ({preview.damage}). It has "
                f"{preview.event_segments} event segment(s). Abandoning it makes its spans "
                "leave the projection. The abandon needs --yes-i-really-mean-it."
            )
        return

    # The flag, or the confirmation above, has acknowledged the abandon by now.
    result = product.chunks.runs.abandon(run_id, reason=reason, yes_i_really_mean_it=True)
    if not result.abandoned:
        click.echo(f"Run {run_id} already terminal with status={result.status}")
    else:
        click.echo(f"Abandoned run {run_id} for {product_name}")
    _echo_claims(released=result.released_claims, skipped=result.skipped_claims)

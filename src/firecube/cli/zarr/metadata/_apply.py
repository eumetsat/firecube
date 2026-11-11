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

"""``firecube zarr metadata apply`` and ``firecube zarr metadata set``."""

from __future__ import annotations

import json
from typing import Any

import click

from firecube.cli._shared_options import dry_run_flag, require_confirmation, yes_flag
from firecube.cli.zarr._common import (
    echo_json,
    echo_progress,
    echo_report,
    echo_warning,
    merge_step_options,
    open_target,
    product_options,
)
from firecube.operations import (
    ZarrMetadataRevisionResult,
    apply_ad_hoc_zarr_metadata_revision,
    apply_zarr_metadata_revision,
    load_zarr_metadata_revisions,
)


def _result_payload(result: ZarrMetadataRevisionResult) -> dict[str, Any]:
    return {
        "outcome": result.outcome,
        "run_id": result.run_id,
        "resumed_from": result.resumed_from,
        "step_id": result.step_id,
        "distribution": result.distribution,
        "version": result.version,
        "before_snapshot": result.before_snapshot,
        "documents": list(result.documents),
        "verdicts": [
            {
                "node_path": verdict.node_path,
                "key": verdict.key,
                "attribute_class": verdict.attribute_class,
                "allowed": verdict.allowed,
            }
            for verdict in result.verdicts
        ],
    }


def _allow_option(func: Any) -> Any:
    return click.option(
        "--allow",
        "allow",
        multiple=True,
        type=click.Choice(["interpretation", "unknown"], case_sensitive=False),
        help=(
            "Also change attributes of this class; repeatable. Descriptive attributes "
            "need no flag, physical attributes are never changed."
        ),
    )(func)


def _reject_constant(constant: str) -> Any:
    raise ValueError(f"{constant} is not JSON")


def _parse_assignment(item: str) -> tuple[str, Any]:
    """Split ``KEY=VALUE`` at the first ``=``; a value that is not JSON stays a string."""
    key, sep, text = item.partition("=")
    if not sep or not key:
        raise click.BadParameter(f"expected KEY=VALUE, got {item!r}", param_hint="KEY=VALUE")
    try:
        return key, json.loads(text, parse_constant=_reject_constant)
    except ValueError:
        return key, text


def _warn_plugin_produced(result: ZarrMetadataRevisionResult) -> None:
    """Warn once that a rebuild from plugin code does not reproduce the ad-hoc change."""
    if result.producer_plugin is not None:
        echo_warning(
            f"Warning: plugin {result.producer_plugin} produced this store. A rebuild from "
            "plugin code does not reproduce this ad-hoc change; "
            "firecube zarr metadata list marks it."
        )


def _run(
    ctx: click.Context,
    *,
    command: str,
    step_id: str,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    allow: tuple[str, ...],
    step_options: tuple[str, ...],
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """Apply one installed Zarr metadata revision with the parsed options of ``command``."""
    options = merge_step_options(step_options)
    product = open_target(
        ctx,
        command=command,
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    require_confirmation(command, confirmed=yes_i_really_mean_it, dry_run=dry_run)
    json_out = output_format == "json"
    result = apply_zarr_metadata_revision(
        product,
        step_id=step_id,
        load_steps=load_zarr_metadata_revisions,
        step_options=options,
        allow=tuple(a.lower() for a in allow),
        dry_run=dry_run,
        report=echo_progress if json_out else echo_report,
        warn=echo_warning,
    )
    if json_out:
        echo_json(_result_payload(result))


@click.command(
    "apply",
    epilog="""\b
Examples:
  # show what a metadata revision that a plugin installs would change, and write nothing
  firecube zarr metadata apply my-plugin:fix-units --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # apply that metadata revision with one of its options
  firecube zarr metadata apply my-plugin:fix-units --target file:///data/products/MY_PRODUCT.zarr --option variable=temperature

\b
  # apply it to a product in a bucket and print the result as JSON
  firecube zarr metadata apply my-plugin:fix-units --target s3://my-bucket/MY_PRODUCT.zarr --format json

See also: firecube zarr metadata revisions, firecube zarr metadata list, firecube zarr metadata set
""",
)
@click.argument("step_id", metavar="ID")
@product_options(tier="write")
@_allow_option
@click.option(
    "--option",
    "step_options",
    multiple=True,
    metavar="KEY=VALUE",
    help=(
        "Option of the metadata revision; repeatable. A key given once is a string, "
        "a key given more than once is a list in the order given."
    ),
)
@dry_run_flag
@yes_flag
@click.pass_context
def apply(
    ctx: click.Context,
    step_id: str,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    allow: tuple[str, ...],
    step_options: tuple[str, ...],
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """Apply one Zarr metadata revision to a product.

    A metadata revision changes Zarr metadata documents, never a chunk. The run holds
    the exclusive maintenance claim, takes a snapshot before it writes, and is recorded
    as a maintenance run.

    A metadata revision that already ran is not run again. An interrupted run of it
    resumes. A store that records no product label, or has no control plane, is
    refused: run firecube adopt first.

    Pass --allow interpretation or --allow unknown to change attributes of that class.
    --dry-run prints the plan and the attribute classes and writes nothing. With
    --format json the progress lines go to stderr. The run asks for confirmation in a
    terminal and needs --yes-i-really-mean-it elsewhere.
    """
    _run(
        ctx,
        command="zarr metadata apply",
        step_id=step_id,
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        output_format=output_format,
        allow=allow,
        step_options=step_options,
        dry_run=dry_run,
        yes_i_really_mean_it=yes_i_really_mean_it,
    )


@click.command(
    "set",
    epilog="""\b
Examples:
  # show what setting one root attribute would change, and write nothing
  firecube zarr metadata set title=Daily --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # set a string and a number on the root group, and remove an attribute
  firecube zarr metadata set title=Daily product_version=2 --remove comment --target file:///data/products/MY_PRODUCT.zarr

\b
  # set a list on one array, with a note kept in the record
  firecube zarr metadata set 'valid_range=[0, 400]' --node temperature --note "fix range" --allow interpretation --target file:///data/products/MY_PRODUCT.zarr

See also: firecube zarr metadata list, firecube zarr metadata apply, firecube snapshot list
""",
)
@click.argument("assignments", nargs=-1, metavar="[KEY=JSON]...")
@product_options(tier="write")
@_allow_option
@click.option(
    "--remove",
    "removes",
    multiple=True,
    metavar="KEY",
    help="Remove an attribute; repeatable.",
)
@click.option(
    "--node",
    "node",
    default="",
    help="Node path to change; the root group when omitted.",
)
@click.option(
    "--note",
    "note",
    default=None,
    help="Free text kept in the record of this change.",
)
@dry_run_flag
@yes_flag
@click.pass_context
def set_cmd(
    ctx: click.Context,
    assignments: tuple[str, ...],
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    allow: tuple[str, ...],
    removes: tuple[str, ...],
    node: str,
    note: str | None,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """Set or remove attributes of one node of a product.

    Each KEY=JSON sets one attribute. A value that is not valid JSON is a plain
    string, so title=Daily sets "Daily" and product_version=2 sets the number 2. The command
    changes one metadata document and never a chunk.

    Each call is an ad-hoc metadata revision with a generated id that you never
    choose. The run holds the exclusive maintenance claim, takes a snapshot before it
    writes, and is recorded as a maintenance run. firecube zarr metadata list marks
    it. A store that records no product label, or has no control plane, is refused:
    run firecube adopt first.

    A rebuild from plugin code does not reproduce an ad-hoc change, so the command
    warns when a plugin produced the store. After an interrupted run, abandon it with
    firecube chunks runs abandon, then call set again.

    Pass --allow interpretation or --allow unknown to change attributes of that class.
    --dry-run prints the plan and the attribute classes and writes nothing. With
    --format json the progress lines go to stderr. The run asks for confirmation in a
    terminal and needs --yes-i-really-mean-it elsewhere.
    """
    parsed: dict[str, Any] = {}
    for item in assignments:
        key, value = _parse_assignment(item)
        if key in parsed:
            raise click.UsageError(f"attribute {key!r} is given twice.")
        parsed[key] = value
    if not parsed and not removes:
        raise click.UsageError("give at least one KEY=JSON to set or one --remove KEY.")
    command = "zarr metadata set"
    product = open_target(
        ctx,
        command=command,
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    require_confirmation(command, confirmed=yes_i_really_mean_it, dry_run=dry_run)
    json_out = output_format == "json"
    result = apply_ad_hoc_zarr_metadata_revision(
        product,
        assignments=parsed,
        remove=removes,
        node=node,
        note=note,
        allow=tuple(a.lower() for a in allow),
        dry_run=dry_run,
        report=echo_progress if json_out else echo_report,
        warn=echo_warning,
    )
    _warn_plugin_produced(result)
    if json_out:
        echo_json(_result_payload(result))

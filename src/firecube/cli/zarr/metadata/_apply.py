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

from typing import Any

import click

from firecube.cli._shared_options import dry_run_flag, require_confirmation, yes_flag
from firecube.cli.zarr._common import (
    SET_ATTRS_ID,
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
    apply_zarr_metadata_revision,
    load_zarr_metadata_revisions,
)


def _result_payload(result: ZarrMetadataRevisionResult) -> dict[str, Any]:
    release = result.release
    return {
        "outcome": result.outcome,
        "run_id": result.run_id,
        "resumed_from": result.resumed_from,
        "step_id": result.step_id,
        "distribution": result.distribution,
        "version": result.version,
        "before_snapshot": result.before_snapshot,
        "after_snapshot": result.after_snapshot,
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
        "release": None
        if release is None
        else {"version": release.version, "snapshot": release.snapshot},
    }


def _revision_options(*, set_attrs_only: bool) -> Any:
    """Return the decorator that adds the options both writing commands take.

    With ``set_attrs_only``, the help of ``--set``, ``--remove`` and ``--node`` names
    the metadata revision those flags belong to.
    """

    def scoped(text: str) -> str:
        return f"{SET_ATTRS_ID} only: {text[0].lower()}{text[1:]}" if set_attrs_only else text

    options = (
        product_options(tier="write"),
        click.option(
            "--allow",
            "allow",
            multiple=True,
            type=click.Choice(["interpretation", "unknown"], case_sensitive=False),
            help=(
                "Also change attributes of this class; repeatable. Descriptive attributes "
                "need no flag, physical attributes are never changed."
            ),
        ),
        click.option(
            "--option",
            "step_options",
            multiple=True,
            metavar="KEY=VALUE",
            help=(
                "Option of the metadata revision; repeatable. A key given once is a string, "
                "a key given more than once is a list in the order given."
            ),
        ),
        click.option(
            "--set",
            "sets",
            multiple=True,
            metavar="KEY=VALUE",
            help=scoped("Set an attribute to a string; repeatable."),
        ),
        click.option(
            "--remove",
            "removes",
            multiple=True,
            metavar="KEY",
            help=scoped("Remove an attribute; repeatable."),
        ),
        click.option(
            "--node",
            "node",
            default=None,
            help=scoped("Node path to change; the root group when omitted."),
        ),
        dry_run_flag,
        yes_flag,
    )

    def decorator(func: Any) -> Any:
        for option in reversed(options):
            func = option(func)
        return func

    return decorator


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
    sets: tuple[str, ...],
    removes: tuple[str, ...],
    node: str | None,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """Apply one Zarr metadata revision with the parsed options of ``command``."""
    options = merge_step_options(
        step_id, options=step_options, sets=sets, removes=removes, node=node
    )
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
@_revision_options(set_attrs_only=True)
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
    sets: tuple[str, ...],
    removes: tuple[str, ...],
    node: str | None,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """Apply one Zarr metadata revision to a product.

    A metadata revision changes Zarr metadata documents, never a chunk. The run holds
    the exclusive maintenance claim, takes a snapshot before and after, and is recorded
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
        sets=sets,
        removes=removes,
        node=node,
        dry_run=dry_run,
        yes_i_really_mean_it=yes_i_really_mean_it,
    )


@click.command(
    "set",
    epilog="""\b
Examples:
  # show what setting one root attribute would change, and write nothing
  firecube zarr metadata set --target file:///data/products/MY_PRODUCT.zarr --set title=Daily --dry-run

\b
  # set an attribute and remove another on the root group
  firecube zarr metadata set --target file:///data/products/MY_PRODUCT.zarr --set title=Daily --remove comment

\b
  # set an interpretation attribute of one array
  firecube zarr metadata set --target file:///data/products/MY_PRODUCT.zarr --node temperature --set units=K --allow interpretation

See also: firecube zarr metadata list, firecube zarr metadata apply, firecube snapshot list
""",
)
@_revision_options(set_attrs_only=False)
@click.pass_context
def set_cmd(
    ctx: click.Context,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    allow: tuple[str, ...],
    step_options: tuple[str, ...],
    sets: tuple[str, ...],
    removes: tuple[str, ...],
    node: str | None,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """Set or remove attributes of one node of a product.

    The command applies the built-in Zarr metadata revision firecube:set-attrs. Every
    value it sets is a string. It changes one metadata document and never a chunk.

    The run holds the exclusive maintenance claim, takes a snapshot before and after,
    and is recorded as a maintenance run. A store that records no product label, or
    has no control plane, is refused: run firecube adopt first.

    Pass --allow interpretation or --allow unknown to change attributes of that class.
    --dry-run prints the plan and the attribute classes and writes nothing. With
    --format json the progress lines go to stderr. The run asks for confirmation in a
    terminal and needs --yes-i-really-mean-it elsewhere.
    """
    _run(
        ctx,
        command="zarr metadata set",
        step_id=SET_ATTRS_ID,
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        output_format=output_format,
        allow=allow,
        step_options=step_options,
        sets=sets,
        removes=removes,
        node=node,
        dry_run=dry_run,
        yes_i_really_mean_it=yes_i_really_mean_it,
    )

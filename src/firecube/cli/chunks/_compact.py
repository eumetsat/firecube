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
from pathlib import Path

import click

from firecube.cli._shared_options import dry_run_flag, format_option, target_uri_option

from ._manager import target_product


@click.group("compact")
def compact_group() -> None:
    """manage the checkpoint of the ledger

    write and inspect the checkpoint, the stored fold of the ledger that readers start from."""


@click.group("snapshots", hidden=True)
def snapshots_alias_group() -> None:
    """hidden alias of chunks compact, kept for one release"""


@compact_group.command(
    "rebuild",
    epilog="""\b
Examples:
  # preview a checkpoint write
  firecube chunks compact rebuild --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # write the checkpoint at the head of the ledger
  firecube chunks compact rebuild --target file:///data/products/MY_PRODUCT.zarr

\b
  # rebuild and output result as JSON
  firecube chunks compact rebuild --target file:///data/products/MY_PRODUCT.zarr -f json

See also: firecube chunks compact status, firecube chunks list
""",
)
@target_uri_option("inspect")
@click.option("--workspace", type=click.Path(path_type=Path), help="workspace directory override")
@format_option(("table", "json"))
@dry_run_flag
@click.pass_context
def rebuild_cmd(
    ctx: click.Context,
    target: str,
    workspace: Path | None,
    output_format: str,
    dry_run: bool,
) -> None:
    """write the checkpoint at the ledger head

    write the checkpoint at the head of the product's ledger, reading every block
    it names and rebuilding a damaged or missing one. readers start from the
    checkpoint and read only the entries after it; use after a long tail of
    entries or a damaged checkpoint"""
    product = target_product(ctx, workspace, target)
    product_name = product.label

    if dry_run:
        click.echo(f"[dry-run] Would rebuild checkpoint for product '{product_name}'")
        return

    result = product.chunks.compact.rebuild()

    if output_format == "json":
        payload = {
            "product": result.product,
            "checkpoint": result.checkpoint,
            "head": result.head,
            "written": result.written,
            "manifest": result.manifest,
            "repaired": list(result.repaired),
        }
        click.echo(json.dumps(payload, indent=2))
        return

    if not result.checkpoint:
        click.echo(
            f"Rebuilt checkpoint for {product_name}: the ledger holds no entry yet, "
            "so there is no checkpoint to write."
        )
        return
    click.echo(
        f"Rebuilt checkpoint for {product_name}: checkpoint={result.checkpoint} "
        f"head={result.head} repaired_blocks={len(result.repaired)}"
    )


@compact_group.command(
    "status",
    epilog="""\b
Examples:
  # check checkpoint status for a product
  firecube chunks compact status --target file:///data/products/MY_PRODUCT.zarr

\b
  # output as JSON
  firecube chunks compact status --target file:///data/products/MY_PRODUCT.zarr -f json

See also: firecube chunks compact rebuild, firecube chunks list
""",
)
@target_uri_option("inspect")
@click.option("--workspace", type=click.Path(path_type=Path), help="workspace directory override")
@format_option(("table", "json"))
@click.pass_context
def status_cmd(
    ctx: click.Context,
    target: str,
    workspace: Path | None,
    output_format: str,
) -> None:
    """show the checkpoint and its tail

    show the checkpoint the hint names for a product's .firecube/ control plane:
    its ledger number, the ledger head, the entries after it, and its age.
    use to decide whether a rebuild is needed"""
    product = target_product(ctx, workspace, target)
    product_name = product.label
    status = product.chunks.compact.status()

    if output_format == "json":
        payload: dict[str, object] = {"exists": status.exists}
        if status.exists:
            payload |= {
                "checkpoint": status.checkpoint,
                "head": status.head,
                "tail": status.tail,
                "manifest": status.manifest,
                "blocks": status.blocks,
                "active_spans": status.active_spans,
                "written_at": status.written_at,
                "age_seconds": status.age_seconds,
                "age_human": status.age_human,
            }
        click.echo(json.dumps(payload, indent=2))
        return

    if not status.exists:
        click.echo(f"No checkpoint found for {product_name}")
        return

    click.echo(f"Product:    {product_name}")
    click.echo(f"Checkpoint: {status.checkpoint}")
    click.echo(f"Head:       {status.head}")
    click.echo(f"Tail:       {status.tail}")
    click.echo(f"Age:        {status.age_human if status.age_human is not None else 'unknown'}")
    click.echo(f"Manifest:   {status.manifest}")


snapshots_alias_group.add_command(rebuild_cmd)
snapshots_alias_group.add_command(status_cmd)

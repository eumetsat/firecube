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

"""``firecube zarr metadata revisions`` and ``firecube zarr metadata list``."""

from __future__ import annotations

import datetime
import json
from collections.abc import Iterable

import click

from firecube.cli._shared_options import format_option
from firecube.cli.zarr._common import echo_json, open_target, product_options
from firecube.operations import list_applied_zarr_metadata_revisions, load_zarr_metadata_revisions


def _iso(timestamp: float) -> str:
    moment = datetime.datetime.fromtimestamp(timestamp, tz=datetime.UTC)
    return moment.isoformat(timespec="seconds")


def _keys_payload(keys: Iterable[tuple[str, str]]) -> list[dict[str, str]]:
    return [{"node_path": node_path, "key": key} for node_path, key in keys]


@click.command(
    "revisions",
    epilog="""\b
Examples:
  # list the Zarr metadata revisions that installed packages register
  firecube zarr metadata revisions

\b
  # print them as JSON
  firecube zarr metadata revisions --format json

See also: firecube zarr metadata apply, firecube zarr metadata list
""",
)
@format_option(("table", "json"))
def revisions(output_format: str) -> None:
    """List the installed Zarr metadata revisions.

    Prints the id, the distribution and the version of each metadata revision. Reads
    the entry points and imports no metadata revision. Needs no product.
    """
    installed = load_zarr_metadata_revisions()
    if output_format == "json":
        echo_json(
            [{"id": s.id, "distribution": s.distribution, "version": s.version} for s in installed]
        )
        return
    if not installed:
        click.echo("no Zarr metadata revisions installed")
        return
    for step in installed:
        click.echo(f"{step.id}  {step.distribution or '(no distribution)'}  {step.version or '-'}")


@click.command(
    "list",
    epilog="""\b
Examples:
  # list the Zarr metadata revisions applied to a product
  firecube zarr metadata list --target file:///data/products/MY_PRODUCT.zarr

\b
  # print them as JSON
  firecube zarr metadata list --target file:///data/products/MY_PRODUCT.zarr --format json

See also: firecube zarr metadata apply, firecube zarr metadata revisions, firecube snapshot list
""",
)
@product_options(tier="inspect")
@click.pass_context
def list_cmd(
    ctx: click.Context,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
) -> None:
    """List the Zarr metadata revisions applied to a product.

    Prints one row per recorded run, oldest first: the metadata revision id, its
    distribution and version, the outcome (executed or adopted) and the run status. An
    ad-hoc change made with zarr metadata set ends its row with ad-hoc and its note. A
    snapshot restore that rewrote a key of a completed run to another value marks the
    row undone and names the keys; only an installed revision may be applied again. --format json adds
    ad_hoc, note and changed_keys, the (node path, key) pairs it changed, and state
    (undone or null) with rewritten_keys. Reads the maintenance records and changes
    nothing.
    """
    product = open_target(
        ctx,
        command="zarr metadata list",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=False,
    )
    runs = list_applied_zarr_metadata_revisions(product, mark_undone=True)

    if output_format == "json":
        echo_json(
            [
                {
                    "run_id": run.run_id,
                    "status": run.status,
                    "step_id": run.step_id,
                    "distribution": run.distribution,
                    "version": run.version,
                    "outcome": run.outcome,
                    "started_at": run.started_at,
                    "ad_hoc": run.ad_hoc,
                    "note": run.note,
                    "changed_keys": _keys_payload(run.changed_keys),
                    "state": "undone" if run.undone else None,
                    "rewritten_keys": _keys_payload(run.rewritten_keys),
                }
                for run in runs
            ]
        )
        return
    if not runs:
        click.echo("no Zarr metadata revisions applied")
        return
    for run in runs:
        marker = "" if not run.ad_hoc else "  ad-hoc"
        if run.note is not None:
            marker += f"  note={json.dumps(run.note)}"
        if run.undone:
            rewritten = ", ".join(
                f"{node_path or '/'}:{key}" for node_path, key in run.rewritten_keys
            )
            marker += f"  undone  rewritten={rewritten}"
        click.echo(
            f"{_iso(run.started_at)}  {run.run_id}  {run.step_id}  "
            f"{run.distribution} {run.version}  {run.outcome}  {run.status}{marker}"
        )

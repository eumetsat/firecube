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

"""``firecube zarr metadata consolidate``: refresh the consolidated metadata image of a product."""

from __future__ import annotations

import click

from firecube.cli._shared_options import dry_run_flag
from firecube.cli.migrate._common import (
    echo_json,
    echo_progress,
    echo_report,
    echo_warning,
    migrate_options,
    open_target,
)
from firecube.operations import consolidate_zarr_metadata


@click.command(
    "consolidate",
    epilog="""\b
Examples:
  # show the documents a refresh would write, and write nothing
  firecube zarr metadata consolidate --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # refresh the consolidated metadata image after an append grew the arrays
  firecube zarr metadata consolidate --target file:///data/products/MY_PRODUCT.zarr

\b
  # refresh a product in a bucket and print the result as JSON
  firecube zarr metadata consolidate --target s3://my-bucket/MY_PRODUCT.zarr --format json

See also: firecube zarr upgrade, firecube snapshot list
""",
)
@migrate_options(tier="write")
@dry_run_flag
@click.pass_context
def consolidate(
    ctx: click.Context,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    dry_run: bool,
) -> None:
    """Refresh the consolidated metadata images of a product.

    Rebuilds the consolidated metadata of every group that carries it, in its
    zarr.json, or its .zmetadata in a Zarr v2 product, from the live array and group
    documents below it. Child images are written before the root image. A reader
    that opens the product with consolidated metadata then sees the current shapes.
    No other document and no chunk is written.

    The run holds the exclusive maintenance claim and is recorded as a maintenance
    run; another claim or an unfinished run refuses it (exit 1). A product without a
    consolidated image exits 0 and writes nothing, and so does one whose images are
    current. A product that holds both Zarr formats is refused (exit 1). A store
    that records no product label is refused: run migrate adopt first. --dry-run
    lists the documents a run would write and writes nothing. With --format json
    the progress lines go to stderr.
    """
    product = open_target(
        ctx,
        command="zarr metadata consolidate",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    json_out = output_format == "json"
    result = consolidate_zarr_metadata(
        product,
        dry_run=dry_run,
        report=echo_progress if json_out else echo_report,
        warn=echo_warning,
    )
    if json_out:
        echo_json(
            {
                "outcome": result.outcome,
                "run_id": result.run_id,
                "documents": list(result.documents),
            }
        )

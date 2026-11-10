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

"""``firecube snapshot take``."""

from __future__ import annotations

import click

from firecube.cli._shared_options import dry_run_flag
from firecube.cli.snapshot._common import open_target, snapshot_options
from firecube.cli.snapshot._render import (
    echo_json,
    echo_plan,
    echo_record,
    plan_payload,
    record_payload,
)
from firecube.operations import take_snapshot_for_product


@click.command(
    "take",
    epilog="""\b
Examples:
  # take a snapshot of the metadata of a local product
  firecube snapshot take --target file:///data/products/MY_PRODUCT.zarr

\b
  # print the new snapshot record as JSON
  firecube snapshot take --target file:///data/products/MY_PRODUCT.zarr -f json

\b
  # show what a snapshot would write, and write nothing
  firecube snapshot take --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # also record the digest of every object of the product
  firecube snapshot take --target file:///data/products/MY_PRODUCT.zarr --inventory

See also: firecube snapshot list, firecube snapshot diff
""",
)
@snapshot_options(tier="write")
@click.option(
    "--inventory",
    "inventory",
    is_flag=True,
    default=False,
    help=(
        "Also record the size and sha256 digest of every object in a digest inventory, "
        "and name it in the snapshot. Reads every chunk, in blocks. Off by default."
    ),
)
@dry_run_flag
@click.pass_context
def take(
    ctx: click.Context,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    inventory: bool,
    dry_run: bool,
) -> None:
    """capture the metadata documents of a product

    stores the exact bytes of every Zarr metadata document under
    .firecube/metadata/ and prints the new snapshot record. without --inventory
    no chunk is read. the snapshot is an observation: a writer running at the
    same time can make it mix states. it takes no maintenance claim. with
    --inventory it also hashes every object, writes a digest inventory under
    .firecube/releases/inventories/, and refuses, writing nothing, when a
    metadata document changes meanwhile. --dry-run prints the documents, the
    manifest and the parent the snapshot would record, and writes nothing; with
    --inventory it hashes every object and prints their count.
    """
    opened = open_target(
        ctx,
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    if dry_run:
        preview = take_snapshot_for_product(
            opened, dry_run=True, trigger="cli", consistency="observation", inventory=inventory
        )
        if output_format == "json":
            echo_json(plan_payload(preview.plan, label_recorded=preview.label_recorded))
            return
        echo_plan(preview.plan, label=opened.label, label_recorded=preview.label_recorded)
        return
    record = take_snapshot_for_product(
        opened, trigger="cli", consistency="observation", inventory=inventory
    )

    if output_format == "json":
        echo_json(record_payload(record))
        return
    echo_record(record)

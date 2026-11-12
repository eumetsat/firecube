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

"""``firecube snapshot restore``."""

from __future__ import annotations

import click

from firecube.cli._shared_options import dry_run_flag, require_confirmation, yes_flag
from firecube.cli.snapshot._common import open_target, snapshot_options
from firecube.cli.snapshot._render import echo_json
from firecube.cli.zarr._common import echo_progress, echo_report, echo_warning
from firecube.operations import restore_snapshot_for_product


@click.command(
    "restore",
    epilog="""\b
Examples:
  # show the documents a restore would write and remove, and write nothing
  firecube snapshot restore <record-hash> --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # undo a metadata revision: restore the snapshot its run took before writing
  firecube snapshot restore <record-hash> --target file:///data/products/MY_PRODUCT.zarr --yes-i-really-mean-it

\b
  # restore and print the result as JSON
  firecube snapshot restore <record-hash> --target s3://my-bucket/MY_PRODUCT.zarr -f json --yes-i-really-mean-it

See also: firecube snapshot list, firecube snapshot diff, firecube zarr metadata list
""",
)
@click.argument("snapshot_id", metavar="SNAPSHOT")
@snapshot_options(tier="write")
@dry_run_flag
@yes_flag
@click.pass_context
def restore(
    ctx: click.Context,
    snapshot_id: str,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """put the metadata documents of a snapshot back onto a product

    SNAPSHOT is a record hash from snapshot list; latest is refused, because a
    restore takes a snapshot itself and a rerun would restore another one.
    writes back every Zarr metadata document whose bytes differ from the
    snapshot's and removes a .zattrs or .zmetadata the snapshot lacks. chunks
    and the control documents under .firecube/ are never written. a
    consolidated image keeps the snapshot's bytes unless they are stale, then
    it is rebuilt; an image that cannot be rebuilt keeps its bytes unchecked.

    refuses, writing nothing (exit 1), when the data layout changed since the
    snapshot: an array or group added or removed, or a shape, chunk grid,
    codec, data type or fill value changed. a snapshot or product that holds
    both Zarr v2 and v3 metadata is refused, and so is an unknown snapshot.

    the run holds the exclusive maintenance claim, takes a snapshot first, so
    restoring that snapshot undoes the restore, and is recorded as a
    maintenance run. another claim or an unfinished run refuses it (exit 1). a
    product that already holds the snapshot's documents exits 0 and writes
    nothing. after an interruption run the command again with the same
    SNAPSHOT. --dry-run lists the
    documents and writes nothing. with --format json the progress lines go to
    stderr. the run asks for confirmation in a terminal and needs
    --yes-i-really-mean-it elsewhere.
    """
    product = open_target(
        ctx,
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    require_confirmation("snapshot restore", confirmed=yes_i_really_mean_it, dry_run=dry_run)
    json_out = output_format == "json"
    result = restore_snapshot_for_product(
        product,
        snapshot_id,
        dry_run=dry_run,
        report=echo_progress if json_out else echo_report,
        warn=echo_warning,
    )
    if json_out:
        echo_json(
            {
                "outcome": result.outcome,
                "run_id": result.run_id,
                "snapshot": result.snapshot,
                "before_snapshot": result.before_snapshot,
                "documents": list(result.documents),
                "removed": list(result.removed),
            }
        )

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

"""``firecube zarr upgrade``: turn a Zarr v2 product into a Zarr v3 product in place."""

from __future__ import annotations

from typing import Any

import click

from firecube.cli._shared_options import dry_run_flag, require_confirmation, yes_flag
from firecube.cli.migrate._common import (
    echo_json,
    echo_progress,
    echo_report,
    echo_warning,
    migrate_options,
    open_target,
)
from firecube.operations import UpgradeResult, upgrade_product


def _payload(result: UpgradeResult) -> dict[str, Any]:
    return {
        "outcome": result.outcome,
        "run_id": result.run_id,
        "resumed_from": result.resumed_from,
        "before_snapshot": result.before_snapshot,
        "after_snapshot": result.after_snapshot,
        "created": list(result.created),
        "deleted": list(result.deleted),
    }


@click.command(
    "upgrade",
    epilog="""\b
Examples:
  # show the documents an upgrade would write and delete, and write nothing
  firecube zarr upgrade --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # upgrade a Zarr v2 product to Zarr v3 in place
  firecube zarr upgrade --target file:///data/products/MY_PRODUCT.zarr --yes-i-really-mean-it

\b
  # upgrade a product in a bucket and print the result as JSON
  firecube zarr upgrade --target s3://my-bucket/MY_PRODUCT.zarr --yes-i-really-mean-it --format json

See also: firecube migrate adopt, firecube zarr compare, firecube snapshot list
""",
)
@migrate_options(tier="write")
@dry_run_flag
@yes_flag
@click.pass_context
def upgrade(
    ctx: click.Context,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """Upgrade a Zarr v2 product to Zarr v3 in place.

    Writes one zarr.json beside each v2 node, with the v2 chunk key encoding, so no
    chunk is moved or written. A root .zmetadata becomes the consolidated metadata
    of the root zarr.json. The upgrade then reads every chunk through both views,
    compares the v2 view with the v3 view bit for bit, and deletes every v2
    document, the root last. A comparison that fails removes the new documents and
    exits 1.

    The run holds the exclusive maintenance claim and takes a snapshot before and
    after. An interrupted upgrade resumes when the command runs again. A store that
    records no product label is refused: run migrate adopt first. A Zarr v3 store
    exits 0 with nothing to do. A store that holds both formats outside an
    unfinished upgrade is refused, and so is a node that has no v3 form (exit 2).
    An array with a null v2 fill must store every chunk. --dry-run prints the plan
    and writes nothing. With --format json the progress lines go to stderr. The
    upgrade asks for confirmation in a terminal and needs --yes-i-really-mean-it
    elsewhere.
    """
    product = open_target(
        ctx,
        command="zarr upgrade",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    require_confirmation("zarr upgrade", confirmed=yes_i_really_mean_it, dry_run=dry_run)
    json_out = output_format == "json"
    result = upgrade_product(
        product,
        dry_run=dry_run,
        report=echo_progress if json_out else echo_report,
        warn=echo_warning,
    )
    if json_out:
        echo_json(_payload(result))

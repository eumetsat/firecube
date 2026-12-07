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

"""``firecube release create``."""

from __future__ import annotations

from typing import cast

import click

from firecube import ReleaseCreateResult, ReleasePlan
from firecube.cli._exit_codes import ExitCode
from firecube.cli._shared_options import dry_run_flag, require_confirmation, yes_flag
from firecube.cli.release._common import (
    echo_json,
    echo_progress,
    echo_warning,
    open_target,
    parse_output,
    release_options,
)
from firecube.cli.release._render import create_payload, echo_plan, echo_record, plan_payload


@click.command(
    "create",
    epilog="""\b
Examples:
  # copy release 1.0.0 to a plain Zarr store and verify the copy
  firecube release create 1.0.0 --target file:///data/products/MY_PRODUCT.zarr --output s3://bucket/MY_PRODUCT/1.0.0/

\b
  # copy release 1.1.0 to one local zip file, with a note, and print it as JSON
  firecube release create 1.1.0 --target file:///data/products/MY_PRODUCT.zarr --output file:///data/releases/MY_PRODUCT-1.1.0.zip --note "units fixed" -f json

\b
  # pin the object versions of a product on a versioned bucket (experimental)
  firecube release create 1.2.0 --target s3://bucket/MY_PRODUCT.zarr --retain-versions

\b
  # show what the release would write and what the product does not meet
  firecube release create 1.2.0 --target file:///data/products/MY_PRODUCT.zarr --output file:///data/releases/MY_PRODUCT-1.2.0.zip --dry-run

See also: firecube release list, firecube release verify, firecube archive create
""",
)
@click.argument("version", metavar="VERSION")
@release_options(tier="write")
@click.option(
    "--output",
    "output",
    default=None,
    metavar="URI",
    help=(
        "Copy the release to this new artifact and verify it: a URI ending in .zip "
        "writes one local zip file, any other URI a plain Zarr store, local or s3. "
        "Nothing may exist there. Exclusive with --retain-versions."
    ),
)
@click.option(
    "--retain-versions",
    "retain_versions",
    is_flag=True,
    default=False,
    help=(
        "Experimental. Pin the version id of every object instead of copying bytes. "
        "Needs a versioned s3 bucket and the fsspec driver. Exclusive with --output."
    ),
)
@click.option(
    "--note",
    "note",
    default=None,
    help="Free text kept in the release record.",
)
@dry_run_flag
@yes_flag
@click.pass_context
def create(
    ctx: click.Context,
    version: str,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    output: str | None,
    retain_versions: bool,
    note: str | None,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """build a release of a product and verify it

    VERSION is an opaque name, kept as given, and each name is used once. give
    exactly one of --output and --retain-versions. the run holds the exclusive
    maintenance claim, takes a snapshot and an inventory, writes the artifact
    or the version pins, checks the artifact against the inventory, and only
    then writes the release record and makes the release current. the artifact
    holds its own release record, so opening or restoring it shows it as the
    current release. the run writes nothing into the zarr documents of the
    product. the zip writer reads each object whole, so memory use is the size
    of the largest object.

    when the plugin that produced the product declares a version attribute,
    the root attribute must hold VERSION; when no plugin resolves, one line
    says the attribute is not checked. a product that is not ready is refused,
    nothing is written, and the command to run first is named. a store
    without a control plane is refused: use firecube adopt first. with
    --format json the progress lines go to stderr.

    --dry-run makes the refusals of a run from reads only, prints what it would
    write and what the product does not meet, writes nothing, hashes no object,
    and exits 1 when something is unmet. a create asks for confirmation in a
    terminal and needs --yes-i-really-mean-it elsewhere.
    """
    if (output is None) == (not retain_versions):
        raise click.UsageError("Give exactly one of --output and --retain-versions.")
    output_uri = None if output is None else parse_output(output)
    product = open_target(
        ctx,
        command="release create",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    require_confirmation("release create", confirmed=yes_i_really_mean_it, dry_run=dry_run)
    json_out = output_format == "json"
    report = echo_progress if json_out else click.echo
    if dry_run:
        # A dry run returns the plan.
        plan = cast(
            ReleasePlan,
            product.release.create(
                version=version,
                output=output_uri,
                retain_versions=retain_versions,
                note=note,
                report=report,
                warn=echo_warning,
                dry_run=True,
            ),
        )
        if json_out:
            echo_json(plan_payload(plan))
        else:
            echo_plan(plan)
        if plan.unmet:
            raise click.exceptions.Exit(ExitCode.CHECK_FAILED)
        return
    result = cast(
        ReleaseCreateResult,
        product.release.create(
            version=version,
            output=output_uri,
            retain_versions=retain_versions,
            note=note,
            report=report,
            warn=echo_warning,
        ),
    )
    if json_out:
        echo_json(create_payload(result))
        return
    echo_record(result.release)

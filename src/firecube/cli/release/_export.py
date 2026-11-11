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

"""``firecube release export``."""

from __future__ import annotations

import click

from firecube.cli.release._common import (
    echo_json,
    echo_progress,
    echo_warning,
    open_target,
    parse_output,
    release_options,
)
from firecube.cli.release._render import echo_export, export_payload
from firecube.operations import export_release_for_product


@click.command(
    "export",
    epilog="""\b
Examples:
  # copy pinned release 1.0.0 to a plain Zarr store on another bucket and verify it
  firecube release export 1.0.0 --target s3://bucket/MY_PRODUCT.zarr --output s3://archive/MY_PRODUCT/1.0.0/

\b
  # copy pinned release 1.0.0 to one local zip file and print the result as JSON
  firecube release export 1.0.0 --target s3://bucket/MY_PRODUCT.zarr --output file:///data/releases/MY_PRODUCT-1.0.0.zip -f json

See also: firecube release create, firecube release verify
""",
)
@click.argument("version", metavar="VERSION")
@release_options(tier="inspect")
@click.option(
    "--output",
    "output",
    required=True,
    metavar="URI",
    help=(
        "Copy the release to this new artifact and verify it: a URI ending in .zip "
        "writes one local zip file, any other URI a plain Zarr store, local or s3. "
        "Nothing may exist there."
    ),
)
@click.pass_context
def export(
    ctx: click.Context,
    version: str,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    output: str,
) -> None:
    """copy a pinned release to a new artifact and verify it

    VERSION names a release made with --retain-versions. each of its objects
    is read at the version id the release pins, so an object deleted or
    overwritten since the release still exports its released bytes. the
    artifact holds those objects, the release record and its inventory, and
    names the release as current, as the artifact of release create does.
    every object is hashed as it is read, and the artifact is checked against
    those digests before the command exits 0. a pinned version that is gone
    from the bucket fails the export, and the objects it wrote are removed; a
    process that dies leaves its partial objects and staging directory behind.
    a product restored from the artifact is not an independently verifiable
    copy: its release still pins the source's version ids, so release verify
    there reports the pins lost or refuses the driver.

    the command writes nothing to the product and does not change the release
    record. a release that already has an artifact is refused, and the refusal
    names that artifact. a zip export copies the objects to a sibling
    directory first, so it needs their space twice, and the zip writer reads
    each object whole. with --format json the progress lines go to stderr.
    """
    output_uri = parse_output(output)
    product = open_target(
        ctx,
        command="release export",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=False,
    )
    json_out = output_format == "json"
    result = export_release_for_product(
        product,
        version,
        output=output_uri,
        report=echo_progress if json_out else click.echo,
        warn=echo_warning,
    )
    if json_out:
        echo_json(export_payload(result))
        return
    echo_export(result)

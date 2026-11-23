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

"""``firecube release list``, ``show`` and ``verify``."""

from __future__ import annotations

import click

from firecube.cli._exit_codes import ExitCode
from firecube.cli.release._common import echo_json, open_target, release_options
from firecube.cli.release._render import (
    echo_listing,
    echo_record,
    echo_verification,
    listing_payload,
    release_payload,
    verification_payload,
)
from firecube.core.errors import ManifestError
from firecube.operations import verify_release_for_product


@click.command(
    "list",
    epilog="""\b
Examples:
  # list the releases of a product, oldest first; the current one is marked *
  firecube release list --target file:///data/products/MY_PRODUCT.zarr

\b
  # list them as JSON
  firecube release list --target file:///data/products/MY_PRODUCT.zarr -f json

See also: firecube release show, firecube release create
""",
)
@release_options(tier="inspect")
@click.pass_context
def list_cmd(
    ctx: click.Context,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
) -> None:
    """list the releases of a product

    prints one line per release, oldest first: version, time, kind and
    snapshot. the current release is marked with *. a product with no
    release prints a notice, or an empty list in json, and exits 0.
    """
    product = open_target(
        ctx,
        command="release list",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=False,
    )
    releases = product.records.list_releases()
    current = product.records.current_release()
    current_version = None if current is None else current.version
    if output_format == "json":
        echo_json(listing_payload(releases, current_version))
        return
    echo_listing(releases, current_version)


@click.command(
    "show",
    epilog="""\b
Examples:
  # show the current release
  firecube release show --target file:///data/products/MY_PRODUCT.zarr

\b
  # show release 1.0.0 as JSON
  firecube release show 1.0.0 --target file:///data/products/MY_PRODUCT.zarr -f json

See also: firecube release list, firecube release verify
""",
)
@click.argument("version", metavar="[VERSION]", required=False)
@release_options(tier="inspect")
@click.pass_context
def show(
    ctx: click.Context,
    version: str | None,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
) -> None:
    """show one release of a product

    VERSION names the release; without it the current release is shown. prints
    the version, time, kind, snapshot, inventory, artifact, creating run, note
    and the metadata revisions applied before it. exits 1 when no such release
    exists.
    """
    product = open_target(
        ctx,
        command="release show",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=False,
    )
    if version is not None:
        record = product.records.read_release(version)
    else:
        current = product.records.current_release()
        if current is None:
            raise ManifestError(f"product {product.label} has no current release")
        record = current
    if output_format == "json":
        echo_json(release_payload(record))
        return
    echo_record(record)


@click.command(
    "verify",
    epilog="""\b
Examples:
  # check the artifact of the current release
  firecube release verify --target file:///data/products/MY_PRODUCT.zarr

\b
  # check release 1.0.0 and print the result as JSON
  firecube release verify 1.0.0 --target file:///data/products/MY_PRODUCT.zarr -f json

See also: firecube release show, firecube snapshot diff
""",
)
@click.argument("version", metavar="[VERSION]", required=False)
@release_options(tier="inspect")
@click.option(
    "--sample",
    "sample",
    type=click.IntRange(min=1),
    default=None,
    help=(
        "Check this many randomly chosen object versions instead of all. Applies to a "
        "release made with --retain-versions only."
    ),
)
@click.pass_context
def verify(
    ctx: click.Context,
    version: str | None,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    sample: int | None,
) -> None:
    """check the artifact or the version pins of a release

    VERSION names the release; without it the current release is used. the
    check never reads the documents or chunks of the product. a zip artifact
    reports whether it is present, missing or changed, a store artifact
    whether it is intact; each lists the changed, lost and added keys against
    the release inventory and its own release documents. an artifact holds
    nothing else. a release made with --retain-versions reports whether the
    bucket versioning is unchanged, whether the lifecycle is unchanged (it
    is changed only when it cannot be read or a rule now expires noncurrent
    versions of the product), and whether the listed object versions still
    exist, all of them or --sample N. exits 0 when the
    release holds, and 1 when the artifact is missing or differs, a version is
    lost or a bucket setting changed, and when no such release exists.
    """
    product = open_target(
        ctx,
        command="release verify",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=False,
    )
    result = verify_release_for_product(product, version=version, sample=sample)
    if output_format == "json":
        echo_json(verification_payload(result))
    else:
        echo_verification(result)
    if not result.holds:
        raise click.exceptions.Exit(ExitCode.CHECK_FAILED)

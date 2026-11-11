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

"""``firecube release diff``."""

from __future__ import annotations

import click

from firecube.cli.release._common import echo_json, open_target, release_options
from firecube.cli.release._render import echo_release_diff, release_diff_payload
from firecube.operations import diff_release_for_product


@click.command(
    "diff",
    epilog="""\b
Examples:
  # show what changed in the live cube since release 1.0.0
  firecube release diff 1.0.0 --target file:///data/products/MY_PRODUCT.zarr

\b
  # compare releases 1.0.0 and 2.0.0 and print the result as JSON
  firecube release diff 1.0.0 2.0.0 --target file:///data/products/MY_PRODUCT.zarr -f json

See also: firecube release show, firecube snapshot diff
""",
)
@click.argument("version", metavar="VERSION")
@click.argument("other", metavar="[OTHER]", required=False)
@release_options(tier="inspect")
@click.pass_context
def diff(
    ctx: click.Context,
    version: str,
    other: str | None,
    target: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
) -> None:
    """compare a release with the live cube or with another release

    VERSION names the earlier release. with OTHER, the later side is that
    release; without it, the live cube. reports the metadata documents and
    nodes that differ, the metadata revisions applied between the two sides,
    the arrays whose shape differs, and the data objects added, removed and
    changed. data objects are compared only when both sides carry an
    inventory; the live cube has none, so a comparison with it says so. reads
    only, hashes no data, and exits 0 whether or not the sides differ and 1
    when a release does not exist.
    """
    product = open_target(
        ctx,
        command="release diff",
        target=target,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=False,
    )
    result = diff_release_for_product(product, version, other)
    if output_format == "json":
        echo_json(release_diff_payload(result))
        return
    echo_release_diff(result)

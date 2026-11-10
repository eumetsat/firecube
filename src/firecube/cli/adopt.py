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

"""``firecube adopt``: enroll an existing Zarr store as a product."""

from __future__ import annotations

from typing import Any

import click

from firecube.cli._shared_options import dry_run_flag, require_confirmation, yes_flag
from firecube.cli.zarr._common import (
    echo_json,
    echo_progress,
    echo_report,
    echo_warning,
    open_target,
    product_options,
)
from firecube.operations import AdoptionResult, adopt_product


def _adoption_payload(result: AdoptionResult) -> dict[str, Any]:
    return {
        "outcome": result.outcome,
        "run_id": result.run_id,
        "zarr_format": result.zarr_format,
    }


@click.command(
    "adopt",
    epilog="""\b
Examples:
  # give a Zarr store that Firecube did not write a control plane
  firecube adopt --target file:///data/products/MY_PRODUCT.zarr --product-name MY_PRODUCT

\b
  # show what adopting the store would record, and write nothing
  firecube adopt --target file:///data/products/MY_PRODUCT.zarr --product-name MY_PRODUCT --dry-run

See also: firecube zarr metadata set, firecube zarr metadata list, firecube release create
""",
)
@product_options(tier="write", product_name=True)
@dry_run_flag
@yes_flag
@click.pass_context
def adopt(
    ctx: click.Context,
    target: str,
    product_name: str,
    storage_type: str | None,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    output_format: str,
    dry_run: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """Enroll an existing Zarr store as a product

    Gives the store a control plane and records it as an imported product in one
    adopt run. No Zarr document and no chunk is written, and no span history is
    invented.

    A store that is already a product stays as it is, and gets the product label if
    it records none. A store that records another label is refused. Adopting a Zarr
    format 2 store prints a warning, because Firecube cannot append to it.

    With --format json the progress lines go to stderr. --dry-run reports the run and
    the label it would record and writes nothing. Adopt asks for confirmation in a
    terminal and needs --yes-i-really-mean-it elsewhere.
    """
    # Opening refuses a store that records another label, before the confirmation.
    product = open_target(
        ctx,
        command="adopt",
        target=target,
        product_name=product_name,
        storage_type=storage_type,
        storage_driver=storage_driver,
        storage_anonymous=storage_anonymous,
        writable=True,
    )
    json_out = output_format == "json"
    require_confirmation("adopt", confirmed=yes_i_really_mean_it, dry_run=dry_run)
    result = adopt_product(
        product,
        report=echo_progress if json_out else echo_report,
        warn=echo_warning,
        dry_run=dry_run,
    )
    if not json_out:
        return
    payload = _adoption_payload(result)
    if dry_run:
        payload |= {
            "dry_run": True,
            "product_label": product.label,
            "label_recorded": result.label_recorded,
        }
    echo_json(payload)

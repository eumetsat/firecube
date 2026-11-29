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

"""Performance advice helpers (read-only)."""

from __future__ import annotations

import json as _json
from typing import Any

import click

from firecube import StorageDriverConfig, open_product
from firecube.cli._ctx import get_storage_config
from firecube.cli._exit_codes import ExitCode
from firecube.cli._observability import start_observability
from firecube.cli._shared_options import (
    format_option,
    storage_driver_option,
    storage_type_option,
    target_uri_option,
)
from firecube.cli._uri_policy import apply_smart_default, parse_and_validate_uri

# The profiles `ProductAdvise.compliance` runs, each with the name its report prints.
_COMPLIANCE_PROFILE_LABELS = {
    "cf-18": "CF-1.8",
}


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
@click.pass_context
def advise(ctx: click.Context) -> None:
    """performance advice helpers

    Read-only helpers for configuring ingestion. Use advise batch-size to get
    a recommended pipeline_batch_size before running large ingestion jobs.
    """
    start_observability(ctx, "firecube-advise")
    ctx.ensure_object(dict)


@advise.command(
    "batch-size",
    epilog="""\b
Examples:
  # get recommended batch size for a product group
  firecube advise batch-size --target file:///data/products/MY_PRODUCT.zarr --group <group>

See also: firecube ingest, firecube zarr validate
""",
)
@target_uri_option(tier="inspect")
@click.option(
    "-g",
    "--group",
    "group_path",
    required=True,
    help="group path inside the product (e.g. F024/FWI)",
)
@storage_driver_option(required=False)
@storage_type_option(required=False)
@click.pass_context
def batch_size(
    ctx: click.Context,
    target: str,
    group_path: str,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    storage_type: str | None,
) -> None:
    """recommend optimal batch size

    Recommends an optimal pipeline_batch_size based on the Zarr store's time
    chunk shape. Reads the store metadata to compute how many time steps fit
    into memory without partial chunks. Run before a long ingestion job to
    set --option pipeline_batch_size=N.
    """
    target_uri = parse_and_validate_uri(target, param_hint="--target")
    storage_type = apply_smart_default(target_uri, storage_type)
    storage_cfg = get_storage_config(
        ctx,
        overrides={
            "storage_type": storage_type,
            "storage_driver": storage_driver,
            "anonymous": storage_anonymous,
        },
        cache=False,
    )
    driver_config = StorageDriverConfig.from_storage_config(storage_cfg)
    product = ctx.with_resource(
        open_product(target_uri, format="zarr", driver=driver_config, require_label=False)
    )

    try:
        advice = product.advise.batch_size(group=group_path)
    except KeyError as exc:
        # Only the library's group-path refusals are handled here; any other error goes on.
        if not getattr(exc, "group_path_refusal", False):
            raise
        click.echo(f"Error opening store: {exc}", err=True)
        raise click.exceptions.Exit(ExitCode.CHECK_FAILED) from exc
    except ValueError as exc:
        if not getattr(exc, "group_path_refusal", False):
            raise
        click.echo(str(exc), err=True)
        raise click.exceptions.Exit(ExitCode.CHECK_FAILED) from exc

    time_chunk_size = advice.time_chunk_size

    if time_chunk_size is None:
        click.echo(f"No time dimension found in group '{group_path}'. Any batch size is valid.")
        return

    if time_chunk_size == 1:
        click.echo(
            f"Recommended: --option pipeline_batch_size={advice.recommended}  "
            "(any size works; time chunk is 1)\n"
            "Rationale: Time chunk size is 1. Any batch size is safely aligned. "
            f"Recommend {advice.recommended} for throughput."
        )
    else:
        click.echo(
            f"Recommended: --option pipeline_batch_size={advice.recommended}\n"
            f"Rationale: Time chunk size is {time_chunk_size}. "
            "Aligning batch size avoids partial-chunk write overhead."
        )


@advise.command(
    "compliance",
    epilog="""\b
Examples:
  # run Tier-1 CF-1.8 checks on a local cube root
  firecube advise compliance --profile cf-18 --target file:///data/products/MY_PRODUCT.zarr --group .
  # check a nested group, emit JSON for downstream tooling
  firecube advise compliance --profile cf-18 --target file:///data/products/MY_PRODUCT.zarr --group F024/FWI --format json
  # fail (exit 3) on any warning or info finding
  firecube advise compliance --profile cf-18 --target file:///data/products/MY_PRODUCT.zarr --group . --strict

See also: firecube zarr validate
""",
)
@click.option(
    "--profile",
    required=True,
    type=click.Choice(sorted(_COMPLIANCE_PROFILE_LABELS)),
    help="compliance profile to run",
)
@target_uri_option(tier="inspect")
@click.option(
    "-g",
    "--group",
    "group_path",
    required=True,
    help="group path inside the cube ('.' or '/' for root, otherwise e.g. F024/FWI)",
)
@format_option(("table", "json"))
@click.option(
    "--strict",
    is_flag=True,
    default=False,
    help="treat any warning or info finding as a non-zero exit (code 3)",
)
@storage_driver_option(required=False)
@storage_type_option(required=False)
@click.pass_context
def compliance(
    ctx: click.Context,
    profile: str,
    target: str,
    group_path: str,
    output_format: str,
    strict: bool,
    storage_driver: str | None,
    storage_anonymous: bool | None,
    storage_type: str | None,
) -> None:
    """run structural compliance checks

    Opens a Zarr cube and runs the selected compliance profile. Findings are
    emitted as a human-readable table (default) or as JSON. Exit codes: 0 on clean
    (or warnings/info without --strict), 1 if any error finding is reported,
    3 if warnings/info appear under --strict.
    """
    target_uri = parse_and_validate_uri(target, param_hint="--target")
    storage_type = apply_smart_default(target_uri, storage_type)
    storage_cfg = get_storage_config(
        ctx,
        overrides={
            "storage_type": storage_type,
            "storage_driver": storage_driver,
            "anonymous": storage_anonymous,
        },
        cache=False,
    )
    driver_config = StorageDriverConfig.from_storage_config(storage_cfg)

    product = ctx.with_resource(
        open_product(target_uri, format="zarr", driver=driver_config, require_label=False)
    )

    try:
        report = product.advise.compliance(profile=profile, group=group_path)
    except KeyError as exc:
        # Only the library's group-path refusals are handled here; any other error goes on.
        if not getattr(exc, "group_path_refusal", False):
            raise
        raise click.ClickException(f"Group '{group_path}' not found in Zarr cube.") from exc
    except ValueError as exc:
        if not getattr(exc, "group_path_refusal", False):
            raise
        raise click.ClickException(str(exc)) from exc

    if output_format == "json":
        _render_compliance_json(report, profile=profile, product=target)
    else:
        _render_compliance_text(report, profile=profile, product=target)

    if report.errors > 0:
        raise click.exceptions.Exit(ExitCode.CHECK_FAILED)
    if strict and (report.warnings > 0 or report.info > 0):
        raise click.exceptions.Exit(ExitCode.STRICT_WARNINGS)


def _render_compliance_text(report: Any, *, profile: str, product: str) -> None:
    label = _COMPLIANCE_PROFILE_LABELS[profile]
    click.echo(f"{label} advisor \u2014 product={product} group={report.group}")

    for finding in report.findings:
        sev_tag = f"[{finding.severity}]"
        click.echo(f"{sev_tag:<10}{finding.id}: {finding.message}")
        if finding.suggested_fix:
            click.echo(f"          \u2192 {finding.suggested_fix}")

    if not report.findings:
        click.echo(f"No findings \u2014 {label} structural checks passed.")
        return

    click.echo(
        f"Summary: {report.errors} error{'s' if report.errors != 1 else ''}, "
        f"{report.warnings} warning{'s' if report.warnings != 1 else ''}, "
        f"{report.info} info."
    )


def _render_compliance_json(report: Any, *, profile: str, product: str) -> None:
    payload = {
        "profile": profile,
        "product": product,
        "group": report.group,
        "findings": [
            {
                "id": f.id,
                "severity": f.severity,
                "target": f.target,
                "message": f.message,
                "suggested_fix": f.suggested_fix,
            }
            for f in report.findings
        ],
        "summary": {
            "errors": report.errors,
            "warnings": report.warnings,
            "info": report.info,
        },
    }
    click.echo(_json.dumps(payload, indent=2))

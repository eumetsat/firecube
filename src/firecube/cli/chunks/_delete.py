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

from __future__ import annotations

import sys
from collections.abc import Sequence
from pathlib import Path

import click

from firecube import ChunkDeletionResult, Product
from firecube.cli._errors import render
from firecube.cli._exit_codes import ExitCode
from firecube.cli._shared_options import all_products_flag, target_uri_option

from ._common import confirm_deletion, parse_datetime, parse_meta_filters, parse_time_range
from ._manager import require_one_scope, scoped_products, target_product


def _echo_size(prefix: str, bytes_count: int) -> None:
    """Print a positive byte count in GB from 1 GB up, else in MB; print nothing for 0."""
    if bytes_count > 0:
        size_mb = bytes_count / (1024 * 1024)
        size_gb = bytes_count / (1024 * 1024 * 1024)
        click.echo(f"{prefix}{size_gb:.1f} GB" if size_gb >= 1 else f"{prefix}{size_mb:.1f} MB")


def _no_match_message(*, record_time_options: list[str], time_range: str | None) -> str:
    """Explain an empty match in terms of the time filter the user passed.

    Record-time filters (``--range``, ``--start-date``, ``--end-date``) and the
    data-time filter (``--time-range``) select on different axes, so a miss on
    one is answered by pointing at the other. With both or neither in play no
    axis note applies.
    """
    base = "No chunks found matching the given criteria."
    if time_range and not record_time_options:
        return (
            f"{base} Note: --time-range filters by data time (span coverage); "
            "use --range, --start-date, or --end-date for record time."
        )
    if record_time_options and not time_range:
        names = "/".join(record_time_options)
        verb = "filters" if len(record_time_options) == 1 else "filter"
        return f"{base} Note: {names} {verb} by record time; use --time-range for data time."
    return base


def _echo_records_without_storage(count: int) -> None:
    """Say that span, run and schema records keep their data in storage."""
    if count:
        click.echo(
            f"Records without storage objects: {count:,} (their data stays in storage; "
            "use firecube chunks delete-span to delete span data)"
        )


@click.command(
    "delete",
    epilog="""\b
Examples:
  # preview what would be deleted (always do this first)
  firecube chunks delete --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # delete all chunks for a product
  firecube chunks delete --target file:///data/products/MY_PRODUCT.zarr --yes-i-really-mean-it

\b
  # delete chunks in a record-time range
  firecube chunks delete --target file:///data/products/MY_PRODUCT.zarr --range 2024-01-01,2024-03-31 --dry-run

\b
  # delete spans overlapping a data-time range
  firecube chunks delete --target file:///data/products/MY_PRODUCT.zarr --time-range 2024-01-01:2024-03-31 --dry-run

\b
  # preview deletions across all products under the [storage] base URI
  firecube chunks delete --all-products --dry-run

\b
  # delete across all products (requires explicit confirmation)
  firecube chunks delete --all-products --yes-i-really-mean-it

See also: firecube chunks list, firecube chunks delete-span, firecube chunks compact rebuild
""",
)
@click.option(
    "--pattern", multiple=True, help="glob pattern to match chunk keys (can specify multiple)"
)
@target_uri_option("inspect", required=False)
@all_products_flag
@click.option(
    "--end-date",
    "end_date",
    help="delete chunks with record time before date (YYYY-MM-DD)",
)
@click.option(
    "--start-date",
    "start_date",
    help="delete chunks with record time after date (YYYY-MM-DD)",
)
@click.option(
    "--range",
    "date_range",
    help=(
        "delete chunks in a record-time range (YYYY-MM-DD,YYYY-MM-DD; "
        "use --time-range for data time)"
    ),
)
@click.option(
    "--time-range",
    "time_range",
    default=None,
    help="spans overlapping data-time range START:END (ISO 8601)",
)
@click.option("--type", "chunk_type", help="filter by chunk type (chunk, meta)")
@click.option(
    "--meta",
    "meta_filters",
    multiple=True,
    help="filter by tracked chunk metadata key=value (value may be JSON)",
)
@click.option("--workspace", type=click.Path(path_type=Path), help="workspace directory override")
@click.option(
    "--manifest-only", is_flag=True, help="remove tracked chunk records only, keep storage files"
)
@click.option(
    "--storage-only", is_flag=True, help="delete from storage only, keep tracked chunk records"
)
@click.option("--yes-i-really-mean-it", is_flag=True, help="skip confirmation prompts")
@click.option("--dry-run", is_flag=True, help="show what would be deleted without doing it")
@click.option(
    "--include-metadata",
    is_flag=True,
    help="include metadata chunks (zarr.json, etc.) - DANGEROUS!",
)
@click.pass_context
def delete_cmd(
    ctx: click.Context,
    pattern,
    target: str | None,
    all_products: bool,
    end_date,
    start_date,
    time_range,
    date_range,
    chunk_type,
    meta_filters,
    workspace: Path | None,
    manifest_only: bool,
    storage_only: bool,
    yes_i_really_mean_it: bool,
    dry_run: bool,
    include_metadata: bool,
) -> None:
    """delete chunks and storage data

    delete chunk records and storage data tracked in the .firecube/ control
    plane. CAUTION: this operation is destructive and cannot be undone -- it
    removes both control-plane records and the underlying storage files. use
    --dry-run to preview deletions before committing"""
    require_one_scope(target, all_products)

    if all_products and not dry_run and not yes_i_really_mean_it:
        if not sys.stdin.isatty():
            raise click.UsageError(
                "Confirmation required: --all-products deletes across all products. "
                "Re-run with --yes-i-really-mean-it or run interactively."
            )
        click.confirm("Delete chunks across ALL products?", abort=True)

    if manifest_only and storage_only:
        raise click.ClickException("Cannot specify both --manifest-only and --storage-only")

    if include_metadata and not yes_i_really_mean_it:
        raise click.ClickException(
            "Metadata deletion requested. Re-run with --yes-i-really-mean-it to continue."
        )

    meta = parse_meta_filters(meta_filters) if meta_filters else None

    before_dt = parse_datetime(end_date)
    after_dt = parse_datetime(start_date)
    time_range_dt = parse_time_range(time_range) if time_range is not None else None
    if date_range:
        try:
            start_str, end_str = date_range.split(",", 1)
        except ValueError as exc:
            raise click.ClickException(
                "Invalid date range format. Use YYYY-MM-DD,YYYY-MM-DD"
            ) from exc
        after_dt = parse_datetime(start_str.strip())
        before_dt = parse_datetime(end_str.strip())

    products = scoped_products(ctx, target, all_products)
    plans = [
        (
            product,
            product.chunks.delete_plan(
                pattern=pattern,
                before=before_dt,
                after=after_dt,
                time_overlaps=time_range_dt,
                chunk_type=chunk_type,
                meta=meta,
                include_metadata=include_metadata,
            ),
        )
        for product in products
    ]
    planned = [(product, plan) for product, plan in plans if plan.count]

    if not planned:
        click.echo(
            _no_match_message(
                record_time_options=[
                    name
                    for name, value in (
                        ("--range", date_range),
                        ("--start-date", start_date),
                        ("--end-date", end_date),
                    )
                    if value
                ],
                time_range=time_range,
            )
        )
        return

    def display(product: Product) -> str:
        uri = product.identity.product_uri
        return f"{product.label} ({uri.to_str()})" if all_products else product.label

    if (
        not yes_i_really_mean_it
        and not dry_run
        and not confirm_deletion(
            count=sum(plan.count for _product, plan in planned),
            total_size=sum(plan.total_size for _product, plan in planned),
            products_affected={display(product) for product, _plan in planned},
            manifest_only=manifest_only,
            storage_only=storage_only,
        )
    ):
        click.echo("Aborted.")
        return

    if dry_run:
        # The plans hold the whole preview; a dry run touches no store again.
        click.echo("\nDRY RUN - Would delete:")
        click.echo(f"  Chunks: {sum(plan.count for _product, plan in planned):,}")
        _echo_size("  Size: ", sum(plan.total_size for _product, plan in planned))
        click.echo(f"  Products: {', '.join(display(product) for product, _plan in planned)}")
        if not manifest_only:
            _echo_records_without_storage(
                sum(plan.records_without_storage for _product, plan in planned)
            )
        return

    results: list[ChunkDeletionResult] = []
    try:
        for product, plan in planned:
            results.append(
                product.chunks.delete(plan, manifest_only=manifest_only, storage_only=storage_only)
            )
    except Exception:
        # A refusal at a later product leaves the earlier ones deleted: say what they lost.
        if results:
            _echo_deletion_summary(results, manifest_only=manifest_only)
        raise
    _echo_deletion_summary(results, manifest_only=manifest_only)


def _echo_deletion_summary(results: Sequence[ChunkDeletionResult], *, manifest_only: bool) -> None:
    """Print what the finished deletions removed, and the errors they met."""
    click.echo(f"\nDeleted {sum(r.deleted_chunks for r in results):,} chunks")
    _echo_size("Size: ", sum(r.deleted_size_bytes for r in results))
    if not manifest_only:
        _echo_records_without_storage(sum(r.records_without_storage for r in results))

    storage_errors = [error for r in results for error in r.storage_errors]
    if storage_errors:
        click.echo(f"\nStorage errors: {len(storage_errors)}")
        for error in storage_errors[:5]:
            click.echo(f"  - {error}")

    manifest_errors = [error for r in results for error in r.manifest_errors]
    if manifest_errors:
        click.echo(f"\nManifest errors: {len(manifest_errors)}")
        for error in manifest_errors:
            click.echo(f"  - {error}")


@click.command(
    "delete-span",
    epilog="""\b
Examples:
  # preview span deletion for a product
  firecube chunks delete-span --target file:///data/products/MY_PRODUCT.zarr --dry-run

\b
  # delete spans for a specific run
  firecube chunks delete-span --target file:///data/products/MY_PRODUCT.zarr --run-id <run-id> --yes-i-really-mean-it

\b
  # force-delete non-aligned spans
  firecube chunks delete-span --target file:///data/products/MY_PRODUCT.zarr --run-id <run-id> --force --yes-i-really-mean-it

See also: firecube chunks delete, firecube chunks runs list
""",
)
@target_uri_option("inspect")
@click.option("--run-id", help="filter span records by run_id")
@click.option("--batch-id", help="filter span records by batch_id")
@click.option("-g", "--group", "group_name", help="filter by group (e.g. F120)")
@click.option(
    "--meta",
    "meta_filters",
    multiple=True,
    help="filter by tracked span metadata key=value (value may be JSON)",
)
@click.option(
    "--include-replaced",
    is_flag=True,
    help="include spans already marked replaced (useful to retry deletions after a partial failure)",
)
@click.option("--workspace", type=click.Path(path_type=Path), help="workspace directory override")
@click.option(
    "--time-dim",
    "time_dim",
    help=(
        "time dimension name for cubes written with a custom time_dim_name; "
        "only needed when span records predate dim recording and the cube has "
        "no timestamp-state array (must match the cube layout)"
    ),
)
@click.option("--dry-run", is_flag=True, help="show what would be deleted without doing it")
@click.option("--force", is_flag=True, help="allow deletion even when spans are not chunk-aligned")
@click.option("--yes-i-really-mean-it", is_flag=True, help="skip confirmation prompts")
@click.pass_context
def delete_span_cmd(
    ctx: click.Context,
    target: str,
    run_id: str | None,
    batch_id: str | None,
    group_name: str | None,
    meta_filters,
    include_replaced: bool,
    workspace: Path | None,
    time_dim: str | None,
    dry_run: bool,
    force: bool,
    yes_i_really_mean_it: bool,
) -> None:
    """delete storage chunks from a span

    delete storage chunks described by specific tracked span records.
    removes data written as part of a particular ingestion span or run.
    CAUTION: data removed from storage cannot be recovered -- use --dry-run
    first"""
    # An empty value, such as an unset shell variable, must not select every span.
    for flag, value in (("--run-id", run_id), ("--batch-id", batch_id), ("--group", group_name)):
        if value is not None and not value.strip():
            raise click.UsageError(
                f"{flag} is empty. Give it a value, or leave the option out to select every span."
            )
    product = target_product(ctx, target)
    plan = product.chunks.delete_span_plan(
        run_id=run_id,
        batch_id=batch_id,
        group=group_name,
        meta=parse_meta_filters(meta_filters) if meta_filters else None,
        include_replaced=include_replaced,
    )

    if not plan.count:
        click.echo("No span records found matching criteria.")
        return

    if not yes_i_really_mean_it and not dry_run:
        click.echo(
            f"About to delete chunks for {plan.count:,} span records (product={product.label})."
        )
        if not click.confirm("Continue?"):
            click.echo("Aborted.")
            return

    try:
        result = product.chunks.delete_span(
            plan,
            time_dim=time_dim,
            force=force,
            yes_i_really_mean_it=yes_i_really_mean_it,
            dry_run=dry_run,
        )
    except ValueError as exc:
        raise click.ClickException(render(exc)) from exc

    if dry_run:
        if result.region_filled_spans:
            click.echo(
                f"DRY RUN: would NaN-fill {result.region_filled_spans:,} spans "
                f"and delete {result.deleted_keys:,} chunk keys from storage"
            )
        else:
            click.echo(
                f"DRY RUN: would delete {result.deleted_keys:,} chunk keys from storage "
                f"across {result.deleted_spans:,} spans"
            )
    else:
        if result.region_filled_spans:
            click.echo(
                f"NaN-filled {result.region_filled_spans:,} spans and deleted "
                f"{result.deleted_keys:,} chunk keys from storage"
            )
        else:
            click.echo(
                f"Deleted {result.deleted_keys:,} chunk keys from storage across "
                f"{result.deleted_spans:,} spans"
            )

    if result.warnings:
        click.echo(f"\nWarnings: {len(result.warnings)}")
        for w in result.warnings[:10]:
            click.echo(f"  - {render(w)}")

    if result.collateral_spans and not dry_run:
        click.echo(f"\nCollateral spans marked replaced: {len(result.collateral_spans)}")
        for key in result.collateral_spans[:10]:
            click.echo(f"  - {key}")

    if result.errors:
        click.echo(f"\nErrors: {len(result.errors)}")
        for err in result.errors[:10]:
            click.echo(f"  - {render(err)}")
        raise click.exceptions.Exit(ExitCode.CHECK_FAILED)

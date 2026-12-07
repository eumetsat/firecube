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

import json
from pathlib import Path

import click

from firecube import Product, SpanInfo
from firecube.cli._shared_options import all_products_flag, format_option, target_uri_option

from ._common import parse_datetime, parse_meta_filters, parse_time_range
from ._manager import scoped_products


def _duplicate_spans_warning(label: str, older: SpanInfo, newer: SpanInfo) -> str:
    """Name two active spans of one group that store a common slot, and the recovery."""
    group = (older.meta or {}).get("group")
    older_run = (older.meta or {}).get("run_id")
    newer_run = (newer.meta or {}).get("run_id")
    return (
        f"Warning: duplicate active spans in group {group} of product {label}: "
        f"the spans of runs {older_run} and {newer_run} store common slots. "
        "The listing can leave one of the two out. "
        "Ingest these slots again with --option force_reingest=true on this Firecube version."
    )


@click.command(
    "list",
    epilog="""\b
Examples:
  # list chunks for a specific product
  firecube chunks list --target file:///data/products/MY_PRODUCT.zarr

\b
  # list all chunks across all products under the [storage] base URI
  firecube chunks list --all-products

\b
  # filter by date range
  firecube chunks list --target file:///data/products/MY_PRODUCT.zarr --start-date 2024-01-01 --end-date 2024-06-30

\b
  # output as JSON for scripting
  firecube chunks list --target file:///data/products/MY_PRODUCT.zarr -f json

See also: firecube chunks delete, firecube chunks runs list, firecube chunks compact status
""",
)
@click.option(
    "--pattern", multiple=True, help="glob pattern to match chunk keys (can specify multiple)"
)
@target_uri_option("inspect", required=False)
@all_products_flag
@click.option("--end-date", "end_date", help="show chunks created before date (YYYY-MM-DD)")
@click.option("--start-date", "start_date", help="show chunks created after date (YYYY-MM-DD)")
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
@click.option(
    "--workspace",
    type=click.Path(path_type=Path),
    help="workspace directory override (local path)",
)
@format_option()
@click.option("--limit", type=int, help="limit number of results")
@click.option(
    "--include-span",
    is_flag=True,
    help="include span coverage payload (time_index_ranges, arrays, alignment) in output",
)
@click.option(
    "--include-replaced",
    is_flag=True,
    help=(
        "list every recorded span, including replaced spans and spans of failed runs; "
        "the default shows the current state projected from completed runs only"
    ),
)
@click.pass_context
def list_cmd(
    ctx: click.Context,
    pattern,
    target,
    all_products,
    end_date,
    start_date,
    time_range,
    chunk_type,
    meta_filters,
    workspace,
    output_format,
    limit,
    include_span,
    include_replaced,
) -> None:
    """list tracked chunk records

    list chunk records tracked in the .firecube/ control plane for one
    product (--target) or every product under the [storage] base URI
    (--all-products). filter by date range, span, or chunk type. supports
    table and JSON output for scripting"""
    before_dt = parse_datetime(end_date)
    after_dt = parse_datetime(start_date)
    time_range_dt = parse_time_range(time_range)
    meta = parse_meta_filters(meta_filters) if meta_filters else None

    products = scoped_products(ctx, target, all_products)
    rows: list[tuple[Product, SpanInfo]] = []
    # Two patterns can match one key. A key is unique within its store only.
    seen: set[tuple[Product, str]] = set()
    # Each pattern's read finds the same pairs; each pair is warned of once.
    duplicates: dict[tuple[Product, str, str], tuple[SpanInfo, SpanInfo]] = {}
    for p in pattern or (None,):
        matched: list[tuple[Product, SpanInfo]] = []
        for product in products:
            listing = product.records.list_spans_with_duplicates(
                pattern=p,
                before=before_dt,
                after=after_dt,
                chunk_type=chunk_type,
                meta=meta,
                time_overlaps=time_range_dt,
                include_replaced=include_replaced,
                refuse_unparseable=True,
            )
            matched.extend((product, chunk) for chunk in listing.spans)
            for older, newer in listing.duplicates:
                duplicates.setdefault((product, older.key, newer.key), (older, newer))
        # Newest first across stores, as one manager's listing orders its products; stable.
        matched.sort(key=lambda row: row[1].timestamp, reverse=True)
        for product, chunk in matched:
            if pattern and (product, chunk.key) in seen:
                continue
            seen.add((product, chunk.key))
            rows.append((product, chunk))

    for (product, _older_key, _newer_key), (older, newer) in duplicates.items():
        click.echo(_duplicate_spans_warning(product.label, older, newer), err=True)

    if limit:
        rows = rows[:limit]
    all_chunks = [chunk for _product, chunk in rows]
    listed = list(dict.fromkeys(product for product, _chunk in rows))

    def _span_payload(chunk) -> dict | None:
        if not include_span:
            return None
        record = chunk.record
        if not isinstance(record, dict):
            return None
        span = record.get("span")
        if not isinstance(span, dict):
            return None
        return span

    def _span_summary(chunk) -> str:
        _ = _span_payload(chunk)
        return str(chunk.timestamps_written) if chunk.timestamps_written else ""

    if output_format == "json":
        data = []
        for chunk in all_chunks:
            span = _span_payload(chunk)
            row: dict[str, object] = {
                "product": chunk.product,
                "key": chunk.key,
                "type": chunk.chunk_type,
                "size": chunk.size,
                "size_mb": round(chunk.size_mb, 2),
                "timestamp": chunk.timestamp,
                "datetime": chunk.datetime.isoformat(),
                "manifest": str(chunk.manifest_path),
                "meta": chunk.meta,
            }
            if span is not None:
                row["chunk_len_used"] = span.get("chunk_len_used")
                row["span"] = span
            data.append(row)
        click.echo(json.dumps(data, indent=2))
        return

    if output_format == "csv":
        if include_span:
            click.echo("product,key,type,size,size_mb,datetime,manifest,span")
        else:
            click.echo("product,key,type,size,size_mb,datetime,manifest")
        for chunk in all_chunks:
            if include_span:
                span_csv = json.dumps(_span_payload(chunk) or {}, separators=(",", ":"))
                click.echo(
                    f"{chunk.product},{chunk.key},{chunk.chunk_type},{chunk.size},"
                    f"{chunk.size_mb:.2f},{chunk.datetime.isoformat()},{chunk.manifest_path},{span_csv}"
                )
            else:
                click.echo(
                    f"{chunk.product},{chunk.key},{chunk.chunk_type},{chunk.size},"
                    f"{chunk.size_mb:.2f},{chunk.datetime.isoformat()},{chunk.manifest_path}"
                )
        return

    if not all_chunks:
        click.echo("No chunks found matching criteria.")
        return

    sample = all_chunks[:50]
    max_product = max(len(chunk.product) for chunk in sample)
    max_key = min(max(len(chunk.key) for chunk in sample), 60)

    def _meta_str(c) -> str:
        if not c.meta:
            return ""
        try:
            return json.dumps(c.meta, separators=(",", ":"))
        except TypeError:
            return str(c.meta)

    meta_samples = [_meta_str(c) for c in sample]
    max_meta = 0
    if any(meta_samples):
        max_meta = min(max(len(m) for m in meta_samples), 40)

    max_span = 0
    if include_span:
        span_samples = [_span_summary(c) for c in sample]
        if any(span_samples):
            max_span = min(max(len(s) for s in span_samples), 36)

    if max_meta > 0 and max_span > 0:
        click.echo(
            f"{'Product':<{max_product}} "
            f"{'Key':<{max_key}} "
            f"{'Type':<6} "
            f"{'Size (MB)':<10} "
            f"{'Date':<19} "
            f"{'Meta':<{max_meta}} "
            f"{'Span':<{max_span}}"
        )
        underline_len = max_product + max_key + 6 + 10 + 19 + max_meta + max_span + 6
        click.echo("-" * underline_len)
    elif max_meta > 0:
        click.echo(
            f"{'Product':<{max_product}} "
            f"{'Key':<{max_key}} "
            f"{'Type':<6} "
            f"{'Size (MB)':<10} "
            f"{'Date':<19} "
            f"{'Meta':<{max_meta}}"
        )
        underline_len = max_product + max_key + 6 + 10 + 19 + max_meta + 5
        click.echo("-" * underline_len)
    elif max_span > 0:
        click.echo(
            f"{'Product':<{max_product}} "
            f"{'Key':<{max_key}} "
            f"{'Type':<6} "
            f"{'Size (MB)':<10} "
            f"{'Date':<19} "
            f"{'Span':<{max_span}}"
        )
        underline_len = max_product + max_key + 6 + 10 + 19 + max_span + 5
        click.echo("-" * underline_len)
    else:
        click.echo(
            f"{'Product':<{max_product}} "
            f"{'Key':<{max_key}} "
            f"{'Type':<6} "
            f"{'Size (MB)':<10} "
            f"{'Date':<19}"
        )
        underline_len = max_product + max_key + 6 + 10 + 19 + 4
        click.echo("-" * underline_len)

    for chunk in all_chunks:
        key_display = chunk.key if len(chunk.key) <= max_key else f"{chunk.key[: max_key - 3]}..."
        size_mb = f"{chunk.size_mb:.1f}"
        date_str = chunk.datetime.strftime("%Y-%m-%d %H:%M:%S")
        span_text = _span_summary(chunk)
        if len(span_text) > max_span and max_span > 3:
            span_display = span_text[: max_span - 3] + "..."
        else:
            span_display = span_text

        if max_meta > 0 and max_span > 0:
            meta_text = _meta_str(chunk)
            if len(meta_text) > max_meta and max_meta > 3:
                meta_display = meta_text[: max_meta - 3] + "..."
            else:
                meta_display = meta_text
            click.echo(
                f"{chunk.product:<{max_product}} "
                f"{key_display:<{max_key}} "
                f"{chunk.chunk_type:<6} "
                f"{size_mb:<10} "
                f"{date_str:<19} "
                f"{meta_display:<{max_meta}} "
                f"{span_display:<{max_span}}"
            )
        elif max_meta > 0:
            meta_text = _meta_str(chunk)
            if len(meta_text) > max_meta and max_meta > 3:
                meta_display = meta_text[: max_meta - 3] + "..."
            else:
                meta_display = meta_text
            click.echo(
                f"{chunk.product:<{max_product}} "
                f"{key_display:<{max_key}} "
                f"{chunk.chunk_type:<6} "
                f"{size_mb:<10} "
                f"{date_str:<19} "
                f"{meta_display:<{max_meta}}"
            )
        elif max_span > 0:
            click.echo(
                f"{chunk.product:<{max_product}} "
                f"{key_display:<{max_key}} "
                f"{chunk.chunk_type:<6} "
                f"{size_mb:<10} "
                f"{date_str:<19} "
                f"{span_display:<{max_span}}"
            )
        else:
            click.echo(
                f"{chunk.product:<{max_product}} "
                f"{key_display:<{max_key}} "
                f"{chunk.chunk_type:<6} "
                f"{size_mb:<10} "
                f"{date_str}"
            )

    total_size_mb = sum(chunk.size_mb for chunk in all_chunks)
    click.echo(f"\nSummary: {len(all_chunks):,} chunks, {total_size_mb:.1f} MB total")
    if len(listed) > 1:
        click.echo(
            "Products: "
            + ", ".join(f"{p.label} ({p.identity.product_uri.to_str()})" for p in listed)
        )

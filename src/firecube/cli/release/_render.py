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

"""Text and JSON rendering of release records, listings and verifications."""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING, Any

import click

from firecube.cli._errors import render
from firecube.cli.snapshot._render import diff_payload, echo_diff
from firecube.operations import (
    ReleaseCheck,
    ReleaseCreateResult,
    ReleaseDiff,
    ReleaseExportResult,
    ReleaseListing,
    ReleasePlan,
)
from firecube.sdk import ReleaseRecord

if TYPE_CHECKING:
    from firecube.operations import ExtentChange, RetentionVerification


def _iso(timestamp: float) -> str:
    moment = datetime.datetime.fromtimestamp(timestamp, tz=datetime.UTC)
    return moment.isoformat(timespec="seconds")


def release_payload(record: ReleaseRecord) -> dict[str, Any]:
    """Return the JSON-ready fields of a release record.

    ``created_at`` keeps the stored Unix seconds, as ``snapshot`` JSON does with
    ``taken_at``; ``created_at_iso`` adds the same instant as an ISO 8601 UTC string.
    """
    return {
        "version": record.version,
        "created_at": record.created_at,
        "created_at_iso": _iso(record.created_at),
        "kind": record.kind,
        "snapshot": record.snapshot,
        "inventory": record.inventory,
        "artifact": record.artifact,
        "metadata_revisions": [
            {
                "id": item.id,
                "distribution": item.distribution,
                "version": item.version,
                "run": item.run,
            }
            for item in record.metadata_revisions
        ],
        "note": record.note,
        "created_by_run": record.created_by_run,
    }


def create_payload(result: ReleaseCreateResult) -> dict[str, Any]:
    """Return the JSON-ready fields of a release create result."""
    return {
        "outcome": result.outcome,
        "run_id": result.run_id,
        "release": release_payload(result.release),
    }


def export_payload(result: ReleaseExportResult) -> dict[str, Any]:
    """Return the JSON-ready fields of a release export result."""
    return {
        "version": result.version,
        "artifact": result.artifact,
        "objects": result.objects,
        "bytes_copied": result.bytes_copied,
    }


def echo_export(result: ReleaseExportResult) -> None:
    """Print the exported release and its artifact, one field per line."""
    click.echo(f"Release:      {result.version}")
    click.echo(f"Artifact:     {result.artifact}")
    click.echo(f"Objects:      {result.objects}, checked")
    click.echo(f"Bytes copied: {result.bytes_copied}")


def plan_payload(plan: ReleasePlan) -> dict[str, Any]:
    """Return the JSON-ready fields of a release create plan, marked as a dry run."""
    return {
        "dry_run": True,
        "outcome": plan.outcome,
        "version": plan.version,
        "kind": plan.kind,
        "artifact": plan.artifact,
        "note": plan.note,
        "version_attribute": plan.version_attribute,
        "writes": list(plan.writes),
        "unmet": [render(line) for line in plan.unmet],
    }


_PLAN_OUTCOMES = {
    "create": "record the release and make it current",
    "resume": "make the recorded release current",
    "already-current": "nothing; the release is current",
}


def echo_plan(plan: ReleasePlan) -> None:
    """Print what a release create would write and what is unmet, one field per line."""
    click.echo("Dry run: nothing is written.")
    click.echo(f"Release:      {plan.version}")
    click.echo(f"Would:        {_PLAN_OUTCOMES[plan.outcome]}")
    click.echo(f"Kind:         {plan.kind}")
    click.echo(f"Artifact:     {plan.artifact if plan.artifact is not None else '-'}")
    click.echo(f"Note:         {plan.note if plan.note is not None else '-'}")
    attribute = plan.version_attribute
    click.echo(f"Version attr: {attribute if attribute is not None else '-'}")
    click.echo("Writes:" if plan.writes else "Writes:       -")
    for path in plan.writes:
        click.echo(f"  {path}")
    click.echo("Unmet:" if plan.unmet else "Unmet:        -")
    for line in plan.unmet:
        click.echo(f"  {render(line)}")


def listing_payload(listing: ReleaseListing) -> dict[str, Any]:
    """Return the JSON-ready fields of a release listing."""
    return {
        "current": listing.current,
        "releases": [release_payload(record) for record in listing.releases],
    }


def retention_check_payload(check: RetentionVerification) -> dict[str, Any]:
    """Return the JSON-ready fields of a retention check.

    ``kind`` and ``holds`` are always present; every other field is present only when the
    check of that kind reports it.
    """
    payload: dict[str, Any] = {"kind": check.kind, "holds": check.holds}
    for name in (
        "archive",
        "backup_chain",
        "broken_at",
        "retention",
        "lifecycle",
        "inventory",
        "lost",
        "checked",
        "checked_count",
    ):
        value = getattr(check, name)
        if value is not None:
            payload[name] = value
    for name in ("lost_keys", "changed_keys", "added_keys"):
        keys = getattr(check, name)
        if keys:
            payload[name] = list(keys)
    return payload


def verification_payload(result: ReleaseCheck) -> dict[str, Any]:
    """Return the JSON-ready fields of a release verification: the version and its check."""
    return {
        "version": result.version,
        "holds": result.holds,
        "retention": retention_check_payload(result.retention),
    }


def echo_record(record: ReleaseRecord) -> None:
    """Print the fields of a release record, one per line."""
    click.echo(f"Release:      {record.version}")
    click.echo(f"Created:      {_iso(record.created_at)}")
    click.echo(f"Kind:         {record.kind}")
    click.echo(f"Snapshot:     {record.snapshot}")
    click.echo(f"Inventory:    {record.inventory}")
    click.echo(f"Artifact:     {record.artifact if record.artifact is not None else '-'}")
    click.echo(f"Run:          {record.created_by_run}")
    click.echo(f"Note:         {record.note if record.note is not None else '-'}")
    click.echo(f"Metadata revisions: {len(record.metadata_revisions)}")
    for item in record.metadata_revisions:
        click.echo(f"  {item.id}  {item.distribution} {item.version}  run={item.run}")


def echo_listing(listing: ReleaseListing) -> None:
    """Print one line per release, oldest first, and mark the current one."""
    if not listing.releases:
        click.echo("No releases")
        return
    for record in listing.releases:
        marker = "*" if record.version == listing.current else " "
        click.echo(
            f"{marker} {record.version}  {_iso(record.created_at)}  "
            f"kind={record.kind}  snapshot={record.snapshot}"
        )


def echo_verification(result: ReleaseCheck) -> None:
    """Print the release, then the lines of its artifact or version check."""
    click.echo(f"Release {result.version}: {'intact' if result.holds else 'does not hold'}")
    _echo_retention_check(result.retention)


def _echo_artifact_keys(check: RetentionVerification) -> None:
    for label, keys in (
        ("changed", check.changed_keys),
        ("added", check.added_keys),
        ("lost", check.lost_keys),
    ):
        for key in keys:
            click.echo(f"  {label}: {key}")
    if check.checked_count is not None:
        click.echo(f"checked: {check.checked_count} objects")


def _echo_retention_check(check: RetentionVerification) -> None:
    """Print the lines of a zip artifact, of a store artifact, or the version lines of s3."""
    if check.kind is None:
        return
    if check.archive is not None:
        click.echo(f"archive: {check.archive}")
        if check.backup_chain == "broken":
            click.echo(f"backup chain: broken at {check.broken_at}")
        else:
            click.echo(f"backup chain: {check.backup_chain}")
        _echo_artifact_keys(check)
        return
    if check.kind == "store":
        click.echo(f"artifact: {check.inventory}")
        _echo_artifact_keys(check)
        return
    click.echo(f"retention: {check.retention}")
    click.echo(f"lifecycle: {check.lifecycle}")
    click.echo("inventory: " + (f"lost {check.lost}" if check.inventory == "lost" else "intact"))
    for key in check.lost_keys:
        click.echo(f"  lost: {key}")
    click.echo("checked: " + ("all" if check.checked == "all" else f"sample {check.checked_count}"))


def _revision_payload(item: Any) -> dict[str, str]:
    return {
        "id": item.id,
        "distribution": item.distribution,
        "version": item.version,
        "run": item.run,
    }


def _extent_payload(change: ExtentChange) -> dict[str, Any]:
    return {
        "path": change.path,
        "before": None if change.before is None else list(change.before),
        "after": None if change.after is None else list(change.after),
    }


def release_diff_payload(result: ReleaseDiff) -> dict[str, Any]:
    """Return the JSON-ready fields of a release diff.

    ``after`` is ``null`` when the later side is the live cube. ``objects`` is ``null``
    when the data objects were not compared; ``objects_not_compared`` then says why.
    """
    objects = result.objects
    return {
        "before": result.before,
        "after": result.after,
        "metadata": diff_payload(result.metadata),
        "metadata_revisions": {
            "added": [_revision_payload(item) for item in result.revisions_added],
            "removed": [_revision_payload(item) for item in result.revisions_removed],
        },
        "extent": [_extent_payload(change) for change in result.extent],
        "objects": None
        if objects is None
        else {
            "added": list(objects.added),
            "removed": list(objects.removed),
            "changed": list(objects.changed),
        },
        "objects_not_compared": result.objects_not_compared,
    }


def _shape_text(shape: tuple[int, ...] | None) -> str:
    return "(absent)" if shape is None else "(" + ", ".join(str(size) for size in shape) + ")"


def echo_release_diff(result: ReleaseDiff) -> None:
    """Print the sections of a release diff: metadata, revisions, extent and data objects."""
    click.echo(f"Release:  {result.before}")
    click.echo(
        f"Compared: {'the live cube' if result.after is None else f'release {result.after}'}"
    )
    click.echo("Metadata:")
    echo_diff(result.metadata)
    click.echo("Metadata revisions:")
    if not (result.revisions_added or result.revisions_removed):
        click.echo("  none")
    for sign, items in (("+", result.revisions_added), ("-", result.revisions_removed)):
        for item in items:
            click.echo(f"  {sign} {item.id}  {item.distribution} {item.version}  run={item.run}")
    click.echo("Data extent:")
    if not result.extent:
        click.echo("  no array changed shape")
    for change in result.extent:
        click.echo(
            f"  {change.path or '(root)'}: {_shape_text(change.before)} -> "
            f"{_shape_text(change.after)}"
        )
    click.echo("Data objects:")
    objects = result.objects
    if objects is None:
        click.echo(f"  not compared: {result.objects_not_compared}")
        return
    if not (objects.added or objects.removed or objects.changed):
        click.echo("  no differences")
    for sign, keys in (("+", objects.added), ("-", objects.removed), ("~", objects.changed)):
        for key in keys:
            click.echo(f"  {sign} {key}")

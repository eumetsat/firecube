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

"""Refuse a release from reads only, before its run writes anything."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Literal

from firecube.core.controlplane._run_state import describe_damage
from firecube.core.controlplane.types import canonical_json_bytes
from firecube.core.errors import CommandName, ExclusiveMaintenanceRefusedError, Message, Param
from firecube.maintenance.release.errors import (
    _RUN_PREFIX,
    ReleaseConflictError,
    ReleaseRefusedError,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.controlplane.types import RunInfo
    from firecube.core.product.open import Product
    from firecube.core.storage.session import StorageSession
    from firecube.core.storage.uri import StorageUri
    from firecube.core.zarr.metadata_documents import MetadataDocument


NO_PLUGIN_RESOLVED: Final = "no plugin resolved"
"""The reason `resolve_version_attribute` gives when no installed plugin produced the store."""
NO_PLUGIN_LINE: Final = "no plugin resolved, version attribute not checked"
"""The line a release prints when no plugin resolves, so no version attribute is checked."""

ArtifactKind = Literal["zip", "store", "pinned"]
"""What a release writes: a zip artifact, a Zarr store artifact, or object version pins."""

_UPGRADE: Final = CommandName(("zarr", "upgrade"), library="upgrade_product")


@dataclass(frozen=True)
class VersionAttribute:
    """The version attribute of the plugin that produced a store.

    `name` is the root attribute that holds the dataset version. It is `None` when no
    plugin resolved, or when the resolved plugin declares none. `reason` is `None`
    when a plugin resolved, and `NO_PLUGIN_RESOLVED` otherwise.
    """

    name: str | None
    reason: str | None = None


def _producer_plugin_name(producer: Mapping[str, Any]) -> str | None:
    """Return the plugin name a run's producer record holds, or `None`."""
    plugin = producer.get("plugin")
    name = plugin.get("name") if isinstance(plugin, Mapping) else None
    return name if isinstance(name, str) and name else None


def resolve_version_attribute(manager: ChunkManager, product: str) -> VersionAttribute:
    """Return `VERSION_ATTRIBUTE` of the plugin that produced the product.

    The plugin is the `plugin.name` of the producer in the `run_started` event of the
    latest run that records one, looked up among the plugins of the `firecube.plugins`
    entry point group. The lookup reads records and writes nothing. A store with no
    control plane, no recorded producer, or a producer that no installed plugin
    matches gives `VersionAttribute(None, NO_PLUGIN_RESOLVED)`. A resolved plugin that
    declares no attribute gives `VersionAttribute(None)`.

    Raises:
        ManifestError: A run of the product cannot be read.
    """
    from firecube.ingestor.registry.loader import discover_ingestors

    if not manager.has_control_plane(product):
        return VersionAttribute(None, NO_PLUGIN_RESOLVED)
    found = manager.latest_run_producer(product)
    name = None if found is None else _producer_plugin_name(found[1])
    plugin = None if name is None else discover_ingestors().get(name)
    if plugin is None:
        return VersionAttribute(None, NO_PLUGIN_RESOLVED)
    return VersionAttribute(getattr(plugin, "VERSION_ATTRIBUTE", None))


def _check_version(version: str, note: str | None) -> None:
    """Refuse a version or note that cannot be stored, before anything is written."""
    from firecube.core.controlplane.releases import release_key

    if note is not None and not isinstance(note, str):
        raise TypeError(f"a release note is a string, not {type(note).__name__}")
    # A lone surrogate cannot be encoded as UTF-8, so the record could not hold it.
    release_key(version).encode("utf-8")
    canonical_json_bytes({"version": version, "note": note})


def _admit_output(version: str, output: StorageUri | None, retain_versions: bool) -> ArtifactKind:
    """Return what the release writes: exactly one of `output` and `retain_versions` is given.

    Raises:
        ReleaseRefusedError: Both or neither are given, or `output` is a remote `.zip`.
    """
    if (output is None) == (not retain_versions):
        raise ReleaseRefusedError(
            Message(
                "Give exactly one of {output} and {retain_versions}: a release is a copied "
                "artifact or a set of object version pins.",
                output=Param("output"),
                retain_versions=Param("retain_versions"),
            ),
            version=version,
        )
    if output is None:
        return "pinned"
    if not output.path.rstrip("/").lower().endswith(".zip"):
        return "store"
    if output.protocol != "file":
        raise ReleaseRefusedError(
            Message(
                "The zip artifact {artifact} given as {output} is not a local file. A zip "
                "artifact is written to a file:// URI; name a directory for a Zarr store.",
                artifact=output.to_str(),
                output=Param("output"),
            ),
            version=version,
        )
    return "zip"


def _root_attributes(documents: list[MetadataDocument]) -> Mapping[str, Any]:
    """Return the attributes of the root group as the documents hold them; `{}` without any."""
    from firecube.maintenance.zarr.metadata import node_views

    for view in node_views(documents):
        if view.path == "" and isinstance(view.attributes, dict):
            return view.attributes
    return {}


def _unmet_version_attribute(
    attribute: str, attributes: Mapping[str, Any], version: str
) -> Message | None:
    """Return the refusal of a root version attribute that differs from `version`, or `None`."""
    apply = CommandName(("zarr", "metadata", "apply"), library="apply_zarr_metadata_revision")
    if attribute not in attributes:
        return Message(
            "The root group holds no attribute {attribute!r}, which records the dataset "
            "version {version!r}. Write it with {apply} first.",
            attribute=attribute,
            version=version,
            apply=apply,
        )
    found = attributes[attribute]
    if found == version and isinstance(found, str):
        return None
    return Message(
        "The root attribute {attribute!r} holds {found!r}, not the release version "
        "{version!r}. Write the version with {apply} first.",
        attribute=attribute,
        found=found,
        version=version,
        apply=apply,
    )


def _unmet(
    session: StorageSession,
    manager: ChunkManager,
    product: str,
    *,
    version: str,
    kind: ArtifactKind,
    report: Callable[[str], None] | None,
) -> tuple[tuple[Message, ...], str | None]:
    """Return what the product does not meet for release `version`, from reads only.

    `report`, when given, receives the line that no plugin resolved.

    Returns:
        One message per unmet condition, each naming the command to run first, and the
        version attribute checked, or `None`.

    Raises:
        ManifestError: A run of the product cannot be read.
    """
    from firecube.core.zarr.metadata_documents import MetadataDocumentKind, store_formats

    unmet: list[Message] = []
    if not manager.has_control_plane(product):
        unmet.append(
            Message(
                "The store of product {product} has no control plane. Run {adopt} first.",
                product=product,
                adopt=CommandName(("adopt",), library="adopt_product"),
            )
        )
    formats = store_formats(session.fs(), session.product.product_uri)
    if formats.mixed:
        unmet.append(
            Message(
                "The product {product} holds both Zarr v3 and v2 metadata, for example "
                "{v3_path} and {v2_path}, and a release would keep both. Finish or re-run "
                "the interrupted {upgrade}; a store that no upgrade wrote keeps one format "
                "only, so remove the documents of the other first.",
                product=product,
                v3_path=formats.v3,
                v2_path=formats.v2,
                upgrade=_UPGRADE,
            )
        )
    documents = manager.enumerate_metadata_documents(product)
    if kind == "zip" and any(
        document.path == ".zgroup" and document.kind == MetadataDocumentKind.V2_GROUP
        for document in documents
    ):
        unmet.append(
            Message(
                "The product {product} is stored in Zarr v2, and a zip artifact holds a Zarr "
                "v3 store only. Run {upgrade} first, or name a directory as {output}.",
                product=product,
                upgrade=_UPGRADE,
                output=Param("output"),
            )
        )
    attribute = resolve_version_attribute(manager, product)
    if attribute.reason == NO_PLUGIN_RESOLVED and report is not None:
        report(NO_PLUGIN_LINE)
    if attribute.name is not None:
        refusal = _unmet_version_attribute(attribute.name, _root_attributes(documents), version)
        if refusal is not None:
            unmet.append(refusal)
    return tuple(unmet), attribute.name


@contextmanager
def _as_release_refusal(version: str) -> Iterator[None]:
    """Raise an archive engine refusal as the release's refusal, its message kept."""
    from firecube.maintenance.archive import ArchiveRefusedError

    try:
        yield
    except ArchiveRefusedError as exc:
        raise ReleaseRefusedError(exc.message or str(exc), version=version) from exc


def _admit_artifact(
    product: Product, *, version: str, kind: ArtifactKind, output: StorageUri
) -> None:
    """Refuse an artifact destination the writer would refuse, from reads only.

    Raises:
        ReleaseRefusedError: Something exists at the zip path or in the store, the
            destination overlaps the product, or its protocol is neither `file` nor `s3`.
        ReleaseVersionUnstorableError: A store artifact cannot hold the record of `version`.
    """
    from firecube.core.controlplane.releases import check_storable, releases_root
    from firecube.maintenance.archive import admit_store_artifact, admit_zip_artifact

    with _as_release_refusal(version):
        if kind == "zip":
            admit_zip_artifact(product, output.path)
            return
        admit_store_artifact(product, output)
    check_storable(releases_root(output), version)


def _require_match(manager: ChunkManager, product: str, existing: StoredRelease) -> None:
    """Refuse when the live documents differ from the snapshot the existing record names."""
    verification = manager.verify_release(product, existing.version)
    if verification.matches:
        return
    paths = (*verification.added, *verification.removed, *verification.changed)
    raise ReleaseConflictError(
        f"release {existing.version!r} exists and names snapshot {existing.snapshot}, and "
        f"the store's metadata no longer matches it at {', '.join(paths)}; a version names "
        "one state of the store, so choose another version",
        version=existing.version,
        snapshot=existing.snapshot,
        paths=paths,
    )


def _require_recorded(existing: StoredRelease, *, output: StorageUri | None) -> None:
    """Refuse an output that the existing record of the version does not name.

    Raises:
        ReleaseRefusedError: The record is pinned and `output` is given, or it names
            another artifact than `output`, or it is copied and `output` is not given.
    """
    asked = None if output is None else output.to_str()
    if existing.artifact == asked:
        return
    recorded = "object version pins" if existing.artifact is None else existing.artifact
    raise ReleaseRefusedError(
        Message(
            "Release {version!r} exists and records {recorded}, not {asked}. A record is "
            "never rewritten, so choose another version.",
            version=existing.version,
            recorded=recorded,
            asked="object version pins" if asked is None else asked,
        ),
        version=existing.version,
    )


def _run_text(run: RunInfo) -> str:
    """Name a blocking run with its status, and why it is damaged when it is."""
    if run.is_damaged:
        return f"{run.run_id} (status={run.status}: {describe_damage(run.error)})"
    return f"{run.run_id} (status={run.status})"


def _refuse_held_maintenance(manager: ChunkManager, product: str) -> None:
    """Refuse, from reads only, what the exclusive maintenance claim of a run would refuse.

    Raises:
        ProductUnderMaintenanceError: Another owner holds the exclusive maintenance claim.
        ExclusiveMaintenanceRefusedError: Other claims, or unfinished, damaged or unreadable
            runs, exist.
    """
    manager.check_exclusive_maintenance(product=product, owner_id=f"{_RUN_PREFIX}dry-run")
    claims = manager.list_claims(product=product)
    runs, unreadable = manager.scan_runs(product=product)
    # A damaged run is not terminal, so it blocks as an unfinished run does.
    unfinished = [run for run in runs if not run.is_terminal]
    if not (claims or unfinished or unreadable):
        return
    details: list[str] = []
    if claims:
        named = ", ".join(f"{claim.domain} (owner={claim.owner_id})" for claim in claims)
        details.append(f"active write claim(s) exist: {named}")
    if unfinished or unreadable:
        named = ", ".join(
            [_run_text(run) for run in unfinished]
            + [f"{run_id} (unreadable: {error})" for run_id, error in unreadable]
        )
        details.append(f"non-terminal or unreadable run(s) exist: {named}")
    raise ExclusiveMaintenanceRefusedError(
        f"A release of product {product} would be refused its exclusive maintenance claim: "
        + "; ".join(details),
        product=product,
        claims=[claim.domain for claim in claims],
        runs=[run.run_id for run in unfinished] + [run_id for run_id, _error in unreadable],
    )

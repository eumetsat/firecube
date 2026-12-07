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

"""Refuse a rechunk output or scratch that overlaps its source or lies in a product."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Final

from firecube.core.controlplane.types import CONTROL_DIRNAME, PRODUCT_LABEL_FILENAME
from firecube.core.errors import ConfigurationError, Message, Param
from firecube.core.storage.uri import StorageUri
from firecube.maintenance.zarr.rechunk.errors import _text

if TYPE_CHECKING:
    from firecube.core.storage.driver_config import StorageDriverConfig

__all__ = [
    "SCRATCH_SUFFIX",
]

SCRATCH_SUFFIX: Final = ".rechunk-scratch"
"""Appended to the target URI to name the default scratch location of a two-stage copy."""


def _inside(inner: StorageUri, outer: StorageUri) -> bool:
    """Whether *inner* is *outer* or lies below it."""
    if (inner.protocol, inner.authority) != (outer.protocol, outer.authority):
        return False
    base = outer.path.rstrip("/")
    return inner.path.rstrip("/") == base or inner.path.startswith(f"{base}/")


def _real(uri: StorageUri) -> StorageUri:
    """Return a local path with the symlinks of its existing part followed; other URIs as given.

    Raises:
        ConfigurationError: The local path cannot be resolved, such as through a symlink loop.
    """
    if uri.protocol != "file":
        return uri
    try:
        return StorageUri.from_local_path(Path(uri.path).resolve())
    except (OSError, RuntimeError) as exc:
        raise ConfigurationError(
            Message(
                "The location {uri} cannot be resolved: {error}.",
                uri=uri.to_str(),
                error=_text(exc),
            )
        ) from exc


def _spelled(uri: StorageUri, real: StorageUri) -> str | Message:
    """Name *uri*, and its real path when a symlink leads elsewhere."""
    if real == uri:
        return uri.to_str()
    return Message("{uri} (real path {real})", uri=uri.to_str(), real=real.to_str())


def _enclosing_product(
    uri: StorageUri, driver: StorageDriverConfig, *, itself: bool
) -> StorageUri | None:
    """Return the nearest existing product that holds *uri*, or `None`; reads only.

    Every ancestor up to the storage root is probed for its label record. *itself*
    probes *uri* too. The probe binds the storage root, which addresses every ancestor.

    Raises:
        Exception: The driver's error when a label record is unreadable for another
            reason than its absence, such as a denied read; nothing is written.
    """
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.storage.binding import StorageBinding
    from firecube.core.storage.session import StorageSession

    root = StorageUri(protocol=uri.protocol, authority=uri.authority, path="/")
    identity = ProductIdentity.from_uri(root, format="zarr", product_name=root.to_str())
    fs = StorageSession(StorageBinding(identity=identity, driver=driver)).fs()
    if not itself:
        if uri.path == "/":
            return None
        uri = uri.parent()
    while True:
        # A strict read: only an absent record is no product; a denied or failed read raises.
        try:
            fs.read_bytes(uri.join(CONTROL_DIRNAME, PRODUCT_LABEL_FILENAME))
        except (FileNotFoundError, NotADirectoryError):
            pass
        else:
            return uri
        if uri.path == "/":
            return None
        uri = uri.parent()


def _refuse_scratch(
    scratch_uri: StorageUri,
    source_uri: StorageUri,
    target_uri: StorageUri,
    driver: StorageDriverConfig,
) -> None:
    """Refuse a scratch location that overlaps the source or lies inside a product.

    The target counts as a product, and the scratch must be on the source's storage.
    Local paths are compared by real path, so a symlink alias cannot reach a product.
    """
    if (scratch_uri.protocol, scratch_uri.authority) != (source_uri.protocol, source_uri.authority):
        raise ConfigurationError(
            Message(
                "The {scratch} location {uri} is not on the storage of the source "
                "{product_uri}; a rechunk keeps its scratch beside its source and output.",
                scratch=Param("scratch"),
                uri=scratch_uri.to_str(),
                product_uri=source_uri.to_str(),
            )
        )
    real = _real(scratch_uri)
    real_source = _real(source_uri)
    for name, place, real_place in (
        ("source", source_uri, real_source),
        ("output", target_uri, _real(target_uri)),
    ):
        if _inside(real, real_place):
            raise ConfigurationError(
                Message(
                    "The {scratch} location {uri} lies inside the {name} {place}; give a "
                    "location outside both products.",
                    scratch=Param("scratch"),
                    uri=_spelled(scratch_uri, real),
                    name=name,
                    place=place.to_str(),
                )
            )
    if _inside(real_source, real):
        raise ConfigurationError(
            Message(
                "The {scratch} location {uri} holds the source {product_uri}; give a "
                "location outside both products.",
                scratch=Param("scratch"),
                uri=_spelled(scratch_uri, real),
                product_uri=source_uri.to_str(),
            )
        )
    enclosing = _enclosing_product(real, driver, itself=True)
    if enclosing is not None:
        raise ConfigurationError(
            Message(
                "The {scratch} location {uri} lies inside the product {product_uri}; give a "
                "location outside every product.",
                scratch=Param("scratch"),
                uri=_spelled(scratch_uri, real),
                product_uri=enclosing.to_str(),
            )
        )


def _refuse_places(
    source_uri: StorageUri, target_uri: StorageUri, driver: StorageDriverConfig
) -> None:
    """Refuse a target on other storage, overlapping the source, or inside another product.

    Local paths are compared by real path, so a symlink alias cannot reach a product.
    """
    if source_uri.protocol != target_uri.protocol:
        raise ConfigurationError(
            Message(
                "The output {target} and the source {product_uri} use different storage; a "
                "rechunk writes its output on the storage of its source.",
                target=target_uri.to_str(),
                product_uri=source_uri.to_str(),
            )
        )
    real, real_source = _real(target_uri), _real(source_uri)
    if _inside(real, real_source) or _inside(real_source, real):
        raise ConfigurationError(
            Message(
                "The output {target} lies inside the source {product_uri} or holds it; a "
                "rechunk writes a new product beside its source.",
                target=_spelled(target_uri, real),
                product_uri=source_uri.to_str(),
            )
        )
    enclosing = _enclosing_product(real, driver, itself=False)
    if enclosing is not None:
        raise ConfigurationError(
            Message(
                "The output {target} lies inside the product {product_uri}; a rechunk "
                "writes a new product outside every other product.",
                target=_spelled(target_uri, real),
                product_uri=enclosing.to_str(),
            )
        )

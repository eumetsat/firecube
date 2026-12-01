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

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, cast

from firecube.core.credentials import Credentials

if TYPE_CHECKING:
    from firecube.core.config import StorageConfig


@dataclass(frozen=True, slots=True)
class StorageDriverConfig:
    """Storage driver settings, immutable once built.

    Build one with `from_options()` for `open_product(driver=...)`. The command line builds
    one with `from_storage_config()`. No mid-run credential rotation is supported.

    Attributes:
        anonymous: Explicit anonymous S3 access. When True and storage type is
            S3, disables request signing. Never inferred from missing credentials.
    """

    driver: Literal["fsspec", "obstore"] = "fsspec"
    endpoint_url: str | None = None
    credentials: Credentials | None = None
    region: str | None = None
    path_style: bool = True
    anonymous: bool = False

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        if self.driver not in {"fsspec", "obstore"}:
            raise ValueError("driver must be one of {'fsspec', 'obstore'}")

        if self.endpoint_url is not None and (
            not self.endpoint_url or "://" not in self.endpoint_url
        ):
            raise ValueError("endpoint_url must be a non-empty URL-like string")

        creds = self.credentials
        if creds is not None and (creds.access_key is None) != (creds.secret_key is None):
            raise ValueError(
                "credentials.access_key and credentials.secret_key must be provided together"
            )

    @classmethod
    def from_options(
        cls,
        *,
        driver: Literal["fsspec", "obstore"] = "fsspec",
        endpoint_url: str | None = None,
        access_key: str | None = None,
        secret_key: str | None = None,
        region: str | None = None,
        path_style: bool = True,
        anonymous: bool = False,
    ) -> StorageDriverConfig:
        """Build driver settings from plain values for `open_product(driver=...)`.

        Args:
            driver: The storage driver, `fsspec` or `obstore`.
            endpoint_url: The S3 endpoint, a URL with a scheme.
            access_key: The access key. Give it together with `secret_key`.
            secret_key: The secret key. Give it together with `access_key`.
            region: The S3 region.
            path_style: Use path-style addressing.
            anonymous: Disable request signing. Never inferred from missing keys.

        Returns:
            The validated driver settings.

        Raises:
            ValueError: The driver is unknown, the endpoint is not a URL, or only one
                of `access_key` and `secret_key` is given.

        Examples:
            ```python
            driver = StorageDriverConfig.from_options(
                endpoint_url="https://s3.example.com",
                access_key="AKIA...",
                secret_key="...",
            )
            with open_product("s3://bucket/cube", format="zarr", driver=driver) as product:
                ...
            ```
        """
        creds = None
        if access_key is not None or secret_key is not None:
            creds = Credentials(access_key=access_key, secret_key=secret_key)
        return cls(
            driver=driver,
            endpoint_url=endpoint_url,
            credentials=creds,
            region=region,
            path_style=path_style,
            anonymous=anonymous,
        )

    @classmethod
    def from_storage_config(cls, sc: StorageConfig) -> StorageDriverConfig:
        """Boundary-only: convert parsed TOML StorageConfig to runtime driver config."""
        driver = cast(Literal["fsspec", "obstore"], sc.storage_driver or "fsspec")

        creds = None
        if sc.access_key is not None or sc.secret_key is not None:
            creds = Credentials(
                access_key=sc.access_key,
                secret_key=sc.secret_key,
            )

        return cls(
            driver=driver,
            endpoint_url=sc.endpoint_url,
            credentials=creds,
            region=sc.region,
            path_style=sc.path_style,
            anonymous=sc.anonymous,
        )

    @classmethod
    def from_storage_config_or_default(
        cls,
        config: StorageConfig | None,
    ) -> StorageDriverConfig:
        """Build StorageDriverConfig from optional StorageConfig."""
        if config is None:
            return cls(driver="fsspec")
        return cls.from_storage_config(config)

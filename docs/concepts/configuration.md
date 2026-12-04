# Configuration Model

Operators and users who start Firecube commands learn here where a setting comes from. After this page, you can say which source wins when two sources set one value.

Storage settings and plugin options each have their own order of sources. The more specific source wins.

## Two Orders

<figure markdown="span">
  ![Two ranked lanes. Storage settings: a flag, an environment variable, config.toml, a built-in default. Plugin options: --option, a plugins section of config.toml, a plugin default. The Python door open_product reads none of them.](../assets/images/firecube-configuration-precedence-light.svg#only-light){ width="860" }
  ![Two ranked lanes. Storage settings: a flag, an environment variable, config.toml, a built-in default. Plugin options: --option, a plugins section of config.toml, a plugin default. The Python door open_product reads none of them.](../assets/images/firecube-configuration-precedence-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Each lane runs from the most specific source to the least specific.</figcaption>
</figure>

### Storage Settings

A flag applies to one command. An environment variable applies to one shell or one deployment. The file applies to every run that reads it. The built-in default applies when no other source sets the value.

For example, the file can select the driver `obstore`. The variable `FIRECUBE_STORAGE_DRIVER=fsspec` then overrides the file. The flag `--storage-driver obstore` overrides the variable.

### Plugin Options

The keys of `--option key=value` and of a `[plugins.<name>]` section set engine, template and plugin options. The flag `--option` wins over the section. The section wins over the default that the plugin declares.

A key that no option tier declares stops the run. A key with the prefix `x_` bypasses that check. The CLI passes its value to the plugin as an untyped string.

### The Product Label

The product label has a third order. [Product Label](product-label.md) owns it.

## Settings In Python

[`open_product`][firecube.open_product] takes its storage settings from `driver=`, which [`StorageDriverConfig.from_options`][firecube.StorageDriverConfig.from_options] builds. [`open_product`][firecube.open_product] reads no `FIRECUBE_*` variable and no config file. With the `fsspec` driver, a setting that `driver=` leaves out can come from the `AWS_*` environment.

```python
import os

import firecube
from firecube import StorageDriverConfig

driver = StorageDriverConfig.from_options(
    endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
    access_key=os.environ["FIRECUBE_ACCESS_KEY"],
    secret_key=os.environ["FIRECUBE_SECRET_KEY"],
    region=os.environ.get("FIRECUBE_REGION", "eu-west-1"),
)

with firecube.open_product(
    "s3://my-bucket/MY_PRODUCT.zarr",  # or "file:///data/products/MY_PRODUCT.zarr"
    format="zarr",
    driver=driver,
) as p:
    ...
```

With the `fsspec` driver, a setting that you leave out of `driver=` can come from the `AWS_*` variables.

## The Config File

The CLI reads `~/.config/firecube/config.toml` by default. The root option `--config-file` selects another file. The example shows each section with its keys.

```toml
# Where the products live and how Firecube connects to storage.
[storage]
type = "s3"                                       # "local" or "s3"
driver = "fsspec"                                 # "fsspec" or "obstore"
endpoint_url = "https://s3.example.com"           # S3-compatible endpoint, a URL with a scheme
region = "eu-west-1"                              # S3 region
path_style = true                                 # path-style addressing, the default
access_key = "${S3_ACCESS_KEY}"                   # reads an environment variable
secret_key = "${S3_SECRET_KEY}"                   # give it together with access_key
anonymous = false                                 # true reads a public bucket without signing
bucket = "my-bucket"                              # base bucket that --all-products scans
# target_path = "/data/products"                  # base directory when type is "local"

# Defaults for one plugin. The name must match an installed plugin.
[plugins.quickstart_plugin]
default_product_name = "quickstart_plugin"        # product label for the first write
pipeline_workers = 2                              # engine option
pipeline_batch_size = 40                          # engine option

# Defaults of "firecube archive create".
[archive]
compression = "zstd"                              # codec for Tensogram archives
overwrite = false                                 # replace an existing archive
allow_nan = true                                  # keep NaN values
allow_inf = true                                  # keep infinite values

# Metric push settings.
[metrics]
pushgateway_url = "http://pushgateway.monitoring:9091"   # FIRECUBE_PUSHGATEWAY_URL overrides it
label_allowlist = ["frp_variant", "custom_label"]        # metadata keys that become metric labels
```

A `[plugins.<name>]` section applies only when the CLI environment has that plugin. A value under `[storage]` can hold `${VAR}`. Firecube replaces it with the environment variable when it loads the file.

!!! note "Limits"
    `firecube ingest`, `firecube zarr preallocate` and `firecube zarr slots` reject a file that `--config-file` names when the file holds an unknown section. [Configuration Reference](../reference/config.md) lists the accepted sections.

## What's Next

- **Task:** [Configure S3 Access](../operations/s3-access.md) sets the credentials and the connection settings.
- **Task:** [Run An Ingest And Open The Cube](../getting-started/learn/run-an-ingest.md) runs one local ingest.
- **Next concept:** [Product Storage](storage.md) explains the target, the driver and the write mode.
- **Reference:** [Configuration Reference](../reference/config.md) lists the keys, the variables and the option tiers.

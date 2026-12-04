# Access A Public Bucket Anonymously

Operators use this task to read a Firecube product in a public S3 bucket without keys.

## Before You Begin

- Find a product in a bucket that allows public reads.
- Choose a command that only reads. A command that writes under `.firecube/` refuses anonymous access.
- If the bucket is not on AWS, export `FIRECUBE_ENDPOINT_URL`.

Anonymous access is off by default. Step 1 turns it on.

A script that calls [`open_product`][firecube.open_product] reads no `FIRECUBE_*` variable and no `config.toml`. See [Settings In Python](../concepts/configuration.md#settings-in-python).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. They read the product `quickstart_plugin_out.zarr` in the bucket `public-docs` on an S3-compatible server at `http://127.0.0.1:5971`. Substitute your target URI.

## Step 1: Read With The Flag

Pass `--storage-anonymous` to a command that takes it. The flag turns off request signing. It overrides any keys in the environment or the config file.

=== "CLI"

    ```bash
    firecube zarr validate \
      --target s3://public-docs/products/quickstart_plugin_out.zarr \
      --group default \
      --storage-anonymous | grep is_valid
    ```

    The command prints a JSON report. The `grep` keeps the line with the verdict.

    ```text
      "is_valid": true
    ```

=== "Python"

    {{ python_example("ProductZarr.validate", "anonymous-validate") }}

## Step 2: Read With The Variable Or A File

A `chunks` command has no flag. Export `FIRECUBE_S3_ANONYMOUS=true` and the storage type instead.

=== "CLI"

    ```bash
    export FIRECUBE_S3_ANONYMOUS=true
    export FIRECUBE_STORAGE_TYPE=s3
    firecube chunks list --target s3://public-docs/products/quickstart_plugin_out.zarr
    ```

    ```text
    Product           Key                                                          Type   Size (MB)  Date                Meta                                    
    -------------------------------------------------------------------------------------------------------------------------------------------------------------
    quickstart_plugin span_quickstart_plugin-host-0a377d83a68c4dc59ce348b2afaa2... span   0.0        2026-12-04 10:56:32 {"plugin":"quickstart_plugin","run_id...

    Summary: 1 chunks, 0.0 MB total
    ```

    Or set it in `config.toml`. Set `type` and `anonymous` under `[storage]`. Pass the file with the root option `--config-file`. The command below unsets the two variables first.

    ```bash
    unset FIRECUBE_S3_ANONYMOUS FIRECUBE_STORAGE_TYPE
    cat > "${PWD}/anonymous.toml" <<'TOML'
    [storage]
    type = "s3"
    anonymous = true
    TOML
    firecube --config-file "${PWD}/anonymous.toml" chunks list --target s3://public-docs/products/quickstart_plugin_out.zarr
    ```

    ```text
    Product           Key                                                          Type   Size (MB)  Date                Meta                                    
    -------------------------------------------------------------------------------------------------------------------------------------------------------------
    quickstart_plugin span_quickstart_plugin-host-0a377d83a68c4dc59ce348b2afaa2... span   0.0        2026-12-04 10:56:32 {"plugin":"quickstart_plugin","run_id...

    Summary: 1 chunks, 0.0 MB total
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "anonymous-list") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Unable to locate credentials` (exit 4) | Anonymous access is off, and the command found no keys. | Pass `--storage-anonymous`, or export `FIRECUBE_S3_ANONYMOUS=true`. |
| `No such option '--storage-anonymous'` (exit 2) | The command takes no flag, as `chunks list`. | Use the variable or the file of step 2. |
| `this snapshot command writes to the product and needs write access; anonymous storage access is not supported.` (exit 2) | The command writes under `.firecube/`. | Run a command that only reads. Use keys for a command that writes. |
| The log line `S3 anonymous access requested; credentials dropped because anonymous wins` | Anonymous access is on, and the environment or the file holds keys. | Unset the keys to remove the warning. The command still reads. |

## What's Next

- **Next task:** [Configure S3 Access](s3-access.md) sets keys for a bucket that is not public.
- **Concept:** [Product Storage](../concepts/storage.md) explains the target, the driver and the write mode.
- **Reference:** [Configuration Reference](../reference/config.md) lists the storage variables and keys.

# Write The Dataset Version Before A Release

Operators use this task to write the dataset version into the root attribute that a plugin names. After it, `release create` accepts the version of the release. Skip this task when the plugin names no version attribute.

## Before You Begin

- Stop every writer of the product. The change takes the exclusive maintenance claim. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Find the version attribute in the plugin. The plugin declares it in the class variable `VERSION_ATTRIBUTE`.
- Choose the version of the release. The root attribute must hold the same string.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. They use the placeholder plugin `my_plugin`, which names the attribute `dataset_version`. Use your own plugin. The outputs come from an example run of such a plugin. On S3, substitute your target URI.

## Step 1: Preview The Release

Preview the release of version `2.0.0` with `--dry-run`. The list of unmet conditions names the missing attribute.

=== "CLI"

    ```bash
    firecube release create 2.0.0 \
      --target "file://${PWD}/out/my_plugin_out.zarr" \
      --output "file://${PWD}/releases/my_plugin-2.0.0.zip" \
      --dry-run
    ```

    ```text
    would record release '2.0.0' and make it current; nothing is written
    Dry run: nothing is written.
    Release:      2.0.0
    Would:        record the release and make it current
    Kind:         copied
    Artifact:     file:///tmp/firecube-docs/releases/my_plugin-2.0.0.zip
    Note:         -
    Version attr: dataset_version
    Writes:
      .firecube/metadata/
      .firecube/releases/inventories/
      file:///tmp/firecube-docs/releases/my_plugin-2.0.0.zip
      .firecube/releases/2.0.0.json
      .firecube/releases/refs/current.json
    Unmet:
      The root group holds no attribute 'dataset_version', which records the dataset version '2.0.0'. Write it with firecube zarr metadata apply first.
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "preview-unmet-version") }}

The command exits 1 while the list holds a condition. A real run refuses with the same message and leaves the store unchanged.

## Step 2: Write The Version

The attribute `dataset_version` has no class that Firecube knows. Add `--allow unknown` to change it. The command writes the root `zarr.json` and moves no chunk.

The command reads a value as JSON. A version such as `2.1` becomes a number, and the release refuses a number. Write it as a JSON string, `'dataset_version="2.1"'`.

=== "CLI"

    ```bash
    firecube zarr metadata set dataset_version=2.0.0 \
      --allow unknown \
      --note "dataset version for release 2.0.0" \
      --target "file://${PWD}/out/my_plugin_out.zarr" \
      --yes-i-really-mean-it
    ```

    ```text
    set /:dataset_version
    class /:dataset_version: unknown, allowed
    write zarr.json
    outcome: executed
    before snapshot 4f25bd644f975e3428cdbced27e4fa7cc805cb1273ddb1ec4077b06c9c54752d
    wrote 1 of 1 planned documents
    step firecube:ad-hoc-08243d76-e12d-49b0-957d-10f4a5a8534f executed in run zarr-metadata-revision-c09a4514-8533-4f6c-b9bc-772d9329a9ea
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "set-dataset-version") }}

If the plugin ships a metadata revision that writes the version, run it instead. See [Apply A Plugin Metadata Revision](../zarr/apply-a-metadata-revision.md).

## Step 3: Preview The Release Again

Run the preview of step 1 again. The list of unmet conditions is empty.

=== "CLI"

    ```bash
    firecube release create 2.0.0 \
      --target "file://${PWD}/out/my_plugin_out.zarr" \
      --output "file://${PWD}/releases/my_plugin-2.0.0.zip" \
      --dry-run
    ```

    ```text
    would record release '2.0.0' and make it current; nothing is written
    Dry run: nothing is written.
    Release:      2.0.0
    Would:        record the release and make it current
    Kind:         copied
    Artifact:     file:///tmp/firecube-docs/releases/my_plugin-2.0.0.zip
    Note:         -
    Version attr: dataset_version
    Writes:
      .firecube/metadata/
      .firecube/releases/inventories/
      file:///tmp/firecube-docs/releases/my_plugin-2.0.0.zip
      .firecube/releases/2.0.0.json
      .firecube/releases/refs/current.json
    Unmet:        -
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "preview-met-version") }}

Create the release. See [Create A Copied Release](create-a-copied-release.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `The root group holds no attribute '…'` | The root group lacks the version attribute. | Run step 2. |
| `The root attribute '…' holds …, not the release version '…'` | The attribute holds another string, or a number. | Run step 2 with the version of the release, as a JSON string. |
| `no plugin resolved, version attribute not checked` | Firecube finds no installed plugin that produced the product. The command goes on. | Install the plugin to verify the attribute. |
| `Step … changes attributes it may not change: /:dataset_version (unknown)` | The command lacks `--allow unknown`. | Add the option. See [Allow A Refused Metadata Change](../zarr/allow-a-refused-metadata-change.md). |

## What's Next

- **Next task:** [Create A Copied Release](create-a-copied-release.md) writes the release and its zip file.
- **Task:** [Change Zarr Metadata](../zarr/change-metadata.md) sets or removes other attributes.
- **Concept:** [Releases](../../concepts/versioning/releases.md) explains what a release names.

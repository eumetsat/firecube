# Move To firecube.plugin_sdk

This guide is for a plugin author whose package imports from `firecube.ingestor.api` or `firecube.core.api`. After it, the package imports every name that it can from `firecube.plugin_sdk`. Those imports raise no `DeprecationWarning`. A name that stays on the old module still warns.

!!! note "Remove this page at v0.2.0"
    Firecube removes both deprecated modules in v0.2.0. The maintainers remove this page in that release.

## Know The Deprecation

The modules `firecube.ingestor.api` and `firecube.core.api` are deprecated. They keep every name until v0.2.0. The first use of any name of either module raises a `DeprecationWarning`. Each module warns once per process. The warning names v0.2.0 as the removal release.

The [Plugin SDK reference](../../reference/plugin-sdk.md#deprecated-modules) states the import rule.

## Replace The Imports

1. Replace the import path in the package and in its tests:

    ```bash
    sed -i.bak 's/firecube\.\(ingestor\|core\)\.api/firecube.plugin_sdk/g' $(git ls-files '*.py')
    ```

    The option `-i.bak` works on GNU and BSD `sed`. It leaves a `.bak` copy of each file. Remove the copies when the tests pass.

2. Run the tests of the plugin.
3. If an import fails, the name is not in `firecube.plugin_sdk`. For example, `StorageConfig` is not in it. Put that one import back on the old module. The name stays there until v0.2.0.
4. [Open an issue](https://github.com/eumetsat/firecube/issues) that asks for the name in `firecube.plugin_sdk`. Give the name and say what your plugin needs it for.

## Find The Imports That Must Stay

A use of a name that is not in `firecube.plugin_sdk` raises a `DeprecationWarning` that names it. Use that warning to find the imports that must stay.

## Next Steps

- **[Plugin SDK](../../reference/plugin-sdk.md)**: the import rule and the list of deprecated modules
- **[Package and Register a Plugin](contract.md)**: the entry point of a plugin package

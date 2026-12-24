# CLI Conventions

Use this page for the rules that every `firecube` command shares. It covers the target, the label, the output format, the dry run, the confirmation and the exit codes.

The [CLI Reference](cli.md) lists the flags of each command. The [Configuration Reference](config.md) lists the config file, the precedence and the storage variables.

## Target And Label

Every command that takes one product URI uses `-t` or `--target`. `firecube zarr compare` is the exception. It takes two stores as positional arguments.

A store records its product label once. [Product Label](../concepts/product-label.md) explains where the label comes from and why commands check it. A command that passes another `--product-name` than the recorded label exits with code 2. The refusal names both labels. `zarr rechunk` is the exception: its `--product-name` sets the label of the new product.

Some commands open a store that records no label. Among them are:

- `adopt`, which records the label.
- `ingest`, `zarr preallocate`, `zarr slots`, `zarr index rebuild` and `archive restore`, which record or resolve a label as they write.
- `archive create`, which opens the store under its normalised URI.
- `zarr validate`, `parquet validate`, `parquet consolidate`, `catalog intake`, `advise batch-size` and `advise compliance`, which only read.

Three more cases differ. `zarr compare` takes two URIs and opens no labelled product. A `firecube chunks` command given a base URI skips each store that records no label. The new product of `zarr rechunk` takes its label from the source or from `--product-name`.

## Output Format

A command with an output format takes `-f` or `--format`. The values are `table`, `json` and `csv`. A command lists only the values it supports. For example, `firecube plugins list` supports all three, and `firecube zarr index show` supports `table` and `json`. The default is `table`, except for `firecube zarr slots`, which defaults to `json`.

## Dry Run And Confirmation

A command that takes `--dry-run` shows what it would do and changes nothing. The [CLI Reference](cli.md) lists which commands take the flag.

These commands ask for confirmation before they change the store:

- `adopt`
- `release create`
- `snapshot restore`
- `zarr metadata apply`
- `zarr metadata set`
- `zarr upgrade`

On a terminal, each asks the question. Off a terminal, each exits with code 2 unless you pass `--yes-i-really-mean-it`. `--dry-run` skips the question.

The commands in this table skip the confirmation under conditions of their own:

| Command | When it asks | Without a terminal |
|---|---|---|
| `archive create` | Only with `--overwrite`. | With `--overwrite`, exits with code 2 unless you pass the flag. |
| `archive restore` | Only with `--overwrite`. | With `--overwrite`, exits with code 2 unless you pass the flag. |
| `chunks claims clear` | For one claim, selected with `--domain`. | Exits with code 2 unless you pass the flag. |
| `chunks claims clear --all-stale` | Never. | Lists the stale claims as a dry run. With the flag, clears them. |
| `chunks runs abandon` | For one run, selected with `--run-id`. A damaged run needs the flag even on a terminal, but only when the run has event segments. | Exits with code 2 unless you pass the flag. |
| `chunks runs abandon --all-stale` | Never. | Lists the stale runs as a dry run. With the flag, abandons them. |
| `chunks delete` | Before a deletion that is not a dry run. With `--include-metadata`, the flag is required even with `--dry-run`. | Reads the answer from standard input. With `--all-products`, exits with code 2 unless you pass the flag. |
| `chunks delete-span` | Before a deletion that is not a dry run. | Reads the answer from standard input. Empty standard input exits with code 130. |

The `--help` text of any other command that takes `--yes-i-really-mean-it` states its own rule. For example, `zarr slots` uses the flag for another purpose.

## Root Options

| Option | Effect |
|---|---|
| `--config-file PATH` | Reads the configuration from the file at `PATH`. |
| `--debug` | Prints the traceback of an error. It sets `FIRECUBE_DEBUG=1`. |
| `--version` | Prints the version and exits. |

## Exit Codes

| Code | Meaning |
|---|---|
| 0 | The command did what it was asked. |
| 1 | A check found a problem, or the library refused the operation. |
| 2 | The invocation or the configuration is wrong. |
| 3 | A `--strict` check found warnings and no errors. |
| 4 | Storage, a path or an optional dependency failed the command. |
| 70 | An unexpected error ended the command. It is a bug. |
| 130 | The operator interrupted or declined the command. |
| 143 | A SIGTERM ended the command. |

An unexpected error exits with code 70. The command prints one error line and one hint line. The hint names `--debug` and `FIRECUBE_DEBUG=1`. With `--debug`, the command prints the full traceback.

## Next Steps

- **[CLI Reference](cli.md)**: the flags of each command.
- **[Configuration Reference](config.md)**: the config file, the precedence and the storage variables.
- **[Configuration Model](../concepts/configuration.md)**: which input belongs on the command line, in the environment or in the config file.

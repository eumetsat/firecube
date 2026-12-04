# Ledger And Checkpoint

Operators who read `firecube chunks` output learn here which record decides how a run ended. After this page, you can say why a missing checkpoint costs time and not correctness.

The ledger is a numbered list of entries. Each entry names how a run ended or how spans changed. It lives in `.firecube/ledger/`. The checkpoint is the stored fold of the ledger. It saves reading time.

<figure markdown="span">
  ![A strip of numbered ledger entries with checkpoint marks at 10 and 20. A reader starts at the newest checkpoint and reads only the later entries. A second panel shows an abandon entry numbered before a completion entry. The abandon wins and the completion is void.](../assets/images/firecube-ledger-strip-light.svg#only-light){ width="860" }
  ![A strip of numbered ledger entries with checkpoint marks at 10 and 20. A reader starts at the newest checkpoint and reads only the later entries. A second panel shows an abandon entry numbered before a completion entry. The abandon wins and the completion is void.](../assets/images/firecube-ledger-strip-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">A checkpoint shortens the tail that a reader must read. The lower number wins a race between two entries of one attempt.</figcaption>
</figure>

## The Ledger

The numbers start at 1. A writer takes the next free number by create-if-absent. Firecube never rewrites an entry. If two writers want one number, one gets it and the other takes the next.

An entry holds no span record. It names the run and the event segments that it puts in effect. An entry has one of six kinds:

| Kind | Meaning |
|---|---|
| `complete` | A run that succeeded. Its spans take effect. |
| `failed` | A run that ended with an error. It puts no span in effect. |
| `abandon` | An attempt that an operator or a sweep gave up. It has no effect on spans. |
| `delete` | A delete took spans out of effect. The run counts as `complete`. |
| `replace` | A replacement changed spans. The run counts as `complete`. |
| `maintenance` | The end of a maintenance run. The run counts as `complete`. |

The entry below ends the ingest that wrote `out/cube.zarr`. The excerpt omits the `producer` block, which records the versions of Firecube and of the plugin:

```json
{
    "attempt": "18ede321f39bf3b9ac61a9bbcc49a890",
    "base": 0,
    "footprint": {
        "default": [
            [
                0,
                3
            ]
        ]
    },
    "kind": "complete",
    "n": 1,
    "op": "complete:18ede321f39bf3b9ac61a9bbcc49a890",
    "other": false,
    "replans": 0,
    "run": {
        "dir": "runs/quickstart_plugin-host-5440b0660b374b67b5eada554499bb37",
        "segments": [
            "events-18ede321f39bf3b9ac61a9bbcc49a890-00000.jsonl",
            "events-18ede321f39bf3b9ac61a9bbcc49a890-00001.jsonl"
        ]
    },
    "run_id": "quickstart_plugin-host-5440b0660b374b67b5eada554499bb37",
    "seen": 0
}
```

## The First Terminal Entry Wins

A terminal entry is an entry that ends an attempt. The first terminal entry of an attempt decides its state. A later terminal entry of the same attempt is void. A terminal entry is also void if its number is more than 1000 above the `seen` number of its writer.

The rule settles a race. Suppose an operator abandons a run while its process finishes. The entry with the lower number wins. The writer that lost reads the ledger back and exits with code 1.

The file `run.json` follows the ledger and never leads it.

## The Checkpoint

The checkpoint sums up entries 1 to N in blocks under `.firecube/checkpoint/`. A reader starts from it and reads only the entries after number N. The ledger holds the facts. The checkpoint is derived from it.

The writer of every 10th ledger number writes a checkpoint at that number. A writer that finds more than 20 entries after the newest checkpoint also writes one. A failed checkpoint write gives a warning. The ledger entry stands.

## If The Checkpoint Is Missing

A reader that finds no usable checkpoint replays the ledger from entry 1. A missing hint, a missing manifest and a damaged block lead to the same replay. The answer is the same. The command takes longer.

If the fast path cannot decide, the full replay decides. A reader never writes a checkpoint. The next writer rebuilds a damaged block.

With a checkpoint, `firecube ingest` and `firecube chunks list` make the same storage calls for any number of earlier runs. Without one, the cost grows with the whole ledger.

!!! note "Limits"
    If an earlier failed attempt may have left spans, `firecube ingest` also lists the runs.

## What's Next

- **Task:** [Show The Checkpoint](../operations/chunk-manager/show-the-checkpoint.md) reports the checkpoint and the tail.
- **Task:** [Rebuild The Checkpoint](../operations/recover/rebuild-the-checkpoint.md) writes the checkpoint again.
- **Next concept:** [Runs And Claims](runs-and-claims.md) explains the status of a run.
- **Next concept:** [Control Plane](control-plane.md) shows where the ledger sits among the records.
- **Reference:** [Control-Plane Specification](../reference/control-plane-spec.md#ledger) gives the entry format and the ledger rules.

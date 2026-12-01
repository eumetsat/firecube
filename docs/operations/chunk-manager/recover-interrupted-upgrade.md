# Finish An Interrupted Upgrade

Use this page when a command refuses with the message that names an interrupted upgrade. It is for operators who must recover a store by hand. After the last step, the next write of this version upgrades the store.

## When This Applies

The first write of this version upgrades the control plane of a store that v0.1.8 wrote. In this case, the upgrade stopped after its fence. A v0.1.8 writer was still active, and a run of the older release ended afterwards. Firecube does not change such a store. It refuses, and you recover the store by hand.

The refusal reads:

```text
The upgrade of MY_PRODUCT was interrupted after its fence, and run <run id> of an older release ended after that. The schema.json still names the old layout. Do not repeat the command. Follow the recovery on the page docs/operations/chunk-manager/recover-interrupted-upgrade.md.
```

Do not repeat the command before you finish the recovery. The procedure below was verified on a local directory. It was not tested on an object store.

## Procedure

In the steps below, `R` is the `.firecube/` directory of the product. For example, `R` is `/data/products/MY_PRODUCT.zarr/.firecube`.

1. Stop every writer of both versions. Copy the `.firecube/` directory
   to a safe place.
2. Read `R/schema.json`. If it names `"layout": "ledger-v1"`, stop. The
   upgrade finished and this procedure does not apply.
3. List the files `R/ledger/*/*.json`. If the `"op"` of an entry is neither
   `upgrade:<run id>` nor `upgrade-fence`, stop and report the entry.
4. Read the fence run id. It is the `"run_id"` of the entry whose `"op"` is
   `upgrade-fence`. Its usual value is `ledger-upgrade`.
5. Delete every file under `R/checkpoint/` except
   `.firecube-claims.lock`.
6. Delete the files that match `R/attempts/*~ffffffffffffffffffffffffffffffff.json`.
7. Delete the directory `R/runs/<fence run id>/`.
8. Delete the files `R/ledger/*/*.json` from the highest number down. Keep
   every `.firecube-claims.lock` file and `R/product.json`.
9. Run the command again. The first write upgrades the store.

If an interruption stops the deletions, finish the procedure from step 1.

## Result

After the recovery, a run of this version finds the same runs, ledger, spans and slots as a store where no crash happened. Timestamps differ.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| Step 2 shows `"layout": "ledger-v1"` | The upgrade finished. | Run the command again. This procedure does not apply. |
| Step 3 finds an `"op"` that is neither `upgrade:<run id>` nor `upgrade-fence` | The ledger holds an entry that this procedure does not cover. | Stop. Report the entry. |

## Next Steps

- **[Recover Runs And Claims](recover.md)** — recover after a kill
- **[Checkpoint](compact.md#upgrade-a-store-of-the-old-layout)** — read the cost of the upgrade

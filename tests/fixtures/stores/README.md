# Fixture stores

Two control-plane trees (`.firecube/` only, no Zarr payload), built before the ledger layout
existed so that they hold the formats of that time. Both are built by `build_store.py` in this
directory, which writes through `ChunkManager` of the firecube that the interpreter imports.

- `branch-layout/`: built with a tree of the layout that had active-run markers and no ledger.
  It holds one complete, one failed, one abandoned, one started and one damaged run. The `run.json` of the damaged run holds a JSON
  array, not an object. The tree has the marker files `.firecube/active/run-started` and
  `.firecube/active/run-damaged`. It has the store mark `.firecube/active/_mark.json`. It also has a
  `.firecube/compact/` cache.
- `v018-minimal/`: built with firecube v0.1.8. Three complete runs, one failed run and one
  started run, and no `.firecube/active/` directory. v0.1.8 wrote no `product.json`.

The records carry the build time and the build path (`run_uri`), so a rebuild differs from the
committed tree in those values only. The started run of each tree goes stale one hour after
its build time.

The root `.gitignore` ignores every name that starts with a dot, so `.firecube/` is ignored;
add the trees with `git add -f`.

## Rebuild

Run both from the repository root. The first needs a tree checked out that has active-run markers and no ledger: it has
`controlplane._active` and `ChunkManager.rebuild_compact`.

```bash
rm -rf tests/fixtures/stores/branch-layout /tmp/firecube-fixtures/branch \
  && uv run python tests/fixtures/stores/build_store.py branch /tmp/firecube-fixtures/branch \
  && cp -a /tmp/firecube-fixtures/branch/store.zarr tests/fixtures/stores/branch-layout
```

```bash
ROOT="$PWD" && rm -rf tests/fixtures/stores/v018-minimal /tmp/firecube-fixtures/v018 \
  && mkdir -p /tmp/firecube-fixtures/v018/src \
  && git archive v0.1.8 | tar -x -C /tmp/firecube-fixtures/v018/src \
  && uv venv --python 3.12 /tmp/firecube-fixtures/v018/venv \
  && uv pip install --python /tmp/firecube-fixtures/v018/venv/bin/python /tmp/firecube-fixtures/v018/src \
  && (cd /tmp/firecube-fixtures/v018 && venv/bin/python "$ROOT/tests/fixtures/stores/build_store.py" v018 out) \
  && cp -a /tmp/firecube-fixtures/v018/out/store.zarr tests/fixtures/stores/v018-minimal
```

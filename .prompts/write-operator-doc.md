---
description: Create or rewrite Firecube operator documentation
---

# Write Operator Documentation

Use this prompt for production operations: S3, orchestration, observability,
parallel ingestion, cleanup, and recovery.

## Arguments

`$ARGUMENTS` — target doc path and optional operation description.

## Rules

- Apply `.prompts/docs-policy.md` first.
- Write for the person running Firecube, not the person maintaining internals.
- Include preflight, operation, verification, and failure recovery.
- Link the Concepts page for the mental model. A task page does not explain.
- Make remediation commands paste-runnable when possible.
- Assume operational competence and organize the page around the real-world
  outcome or problem, including relevant conditions and branches.
- Put the page under `docs/operations/`, in the group that names what the
  reader runs. Write one goal for each page.
- Run every command in the learning-path workspace, `/tmp/firecube-docs`, and
  paste its output unchanged. Write paths as `${PWD}/...`. A reader on S3
  substitutes their target URI.
- Write a blank line before every list.
- Write each public API name as an autorefs cross-reference, never bare inline code (§5).
- Show a step as `CLI` and `Python` tabs, CLI first, when its command has a
  `firecube.Product` method, `product.records` read method or public top-level
  `firecube` function counterpart. Write the Python tab only with
  `python_example`. Never write it by hand.
- Write a Clean Up section only when the task can be undone.
- Keep a planned page out of the nav.

## Template

````markdown
# Operate X

One sentence: the operator, and what they can do after the page.

## Before You Begin

- Required Firecube version or plugin version.
- Required storage credentials.
- Stop every writer of the product, when the task needs the exclusive claim.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any
directory built the same way. On S3, substitute your target URI.

## Step 1: Preview The Operation

Describe the preflight in one or two sentences.

=== "CLI"

    ```bash
    firecube ... --target "file://${PWD}/out/cube.zarr" --dry-run
    ```

    ```text
    ...
    ```

=== "Python"

    {{ python_example("Product.<method>", "<example name>") }}

## Step 2: Run The Operation

```bash
firecube ... --target "file://${PWD}/out/cube.zarr"
```

```text
...
```

## Step 3: Verify The Result

```bash
firecube ... --target "file://${PWD}/out/cube.zarr"
```

```text
...
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `...` | `...` | `...` |

## What's Next

- **Next task:** [Title](path.md) one clause.
- **Concept:** [Title](path.md) one clause.
- **Reference:** [Title](path.md) one clause.
````

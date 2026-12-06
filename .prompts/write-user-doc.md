---
description: Create or rewrite a user-facing Firecube how-to page
---

# Write User Documentation

Use this prompt for public user tasks: installing, configuring, running, checking,
or recovering from one concrete Firecube workflow.

## Arguments

`$ARGUMENTS` — target doc path and optional task description.

## Rules

- Apply `.prompts/docs-policy.md` first.
- Write for users, not maintainers.
- Start with the task and expected outcome.
- Prefer commands, expected output, verification, and failure recovery.
- Assume the reader is competent to perform the task. Keep teaching,
  alternatives, and exhaustive reference out of the action flow.
- Avoid internal service names, phase history, line numbers, source paths, commit labels, and `plans/` references.
- Put first-run pages under `docs/getting-started/` and tasks under
  `docs/operations/`. Follow the task shape of §5 of the policy.
- Write one goal for each page. Run every command in the learning-path
  workspace, `/tmp/firecube-docs`, and paste its output unchanged. Write paths
  as `${PWD}/...`.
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
# Do X

One sentence: the reader, and what they can do after the page.

## Before You Begin

- Firecube installed.
- Required plugin installed.
- Required input data or credentials available.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any
directory built the same way. On S3, substitute your target URI.

## Step 1: Run The Command

Describe the action in one or two sentences.

=== "CLI"

    ```bash
    firecube ... --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    ...
    ```

=== "Python"

    {{ python_example("Product.<method>", "<example name>") }}

## Step 2: Verify The Result

Show the smallest command that proves the task worked.

```bash
firecube ...
```

```text
...
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| Command fails with `...` | Missing required input | Run `...` |

## What's Next

- **Next task:** [Title](path.md) one clause.
- **Concept:** [Title](path.md) one clause.
- **Reference:** [Title](path.md) one clause.
````

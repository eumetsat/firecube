---
description: Create or rewrite Firecube plugin-author documentation
agent: build
---

# Write Plugin Author Documentation

Use this prompt for public SDK and plugin-author documentation.

## Arguments

`$ARGUMENTS` — target doc path and optional plugin-author task.

## Rules

- Apply `.prompts/docs-policy.md` first.
- Write for plugin authors using the public SDK.
- Use imports from `firecube.plugin_sdk` unless the page is explicitly about an advanced public API.
- Classify the page with the action/cognition and acquisition/application
  compass before choosing its structure.
- Avoid private runtime modules, internal service names, and implementation history.
- Inspect the predecessor, successor, and comparable sibling pages before
  writing. Preserve established headings, command prefixes, verification
  style, and transition-link formatting when they remain consistent with the
  selected type and current documentation policy.
- A plugin page that runs a Firecube command follows the task shape of §5.
  Use Before You Begin, `## Step N:` headings, Failure Recovery and What's Next.
- Run its commands in the learning-path workspace, `/tmp/firecube-docs`, with
  `${PWD}` paths. Paste the output unchanged. Write the Python tab of a step
  whose command calls a `firecube.Product` method, a `product.records` read
  method or a public top-level `firecube` function only with `python_example`.
- Plugin source snippets are not counterpart tabs. Write them by hand.
- Prepare the plugin source before the numbered steps. Every numbered step has
  a command block and its output.
- Write a blank line before every list. Keep a planned page out of the nav.
- Write each public API name as an autorefs cross-reference, never bare inline code (§5).
- Keep Concepts explanations separate from Guides procedures. A write-model
  explanation and an implementation guide may cover the same public class when
  they develop context and tradeoffs versus direct action, respectively.

Plugin authors need all four documentation types:

- Tutorials use one concrete plugin and one controlled, reliable learning path.
- How-to guides address a real plugin-author goal, assume competence, and keep
  only the API facts needed for the action.
- Reference describes exact classes, hooks, fields, defaults, and constraints.
- Explanation develops the mental model, context, and tradeoffs without a task
  sequence or exhaustive API table.

Landing pages orient and route among those types without duplicating them. For
plugin lifecycle and implementation how-tos, use the scaffold below as a local
presentation convention, removing sections the task does not need.

## How-To Template

````markdown
# Implement X In A Plugin

One sentence: the plugin author, the capability they implement and the public
API it uses.

## Before You Begin

- Name the scaffold from `firecube plugins create my-plugin` that the page
  extends.
- Name the installed plugin version.

## The Minimal Example

Use imports from `firecube.plugin_sdk` unless the page is explicitly about an
advanced public API.

```python
from typing import ClassVar

from firecube.plugin_sdk import GenericZarrIngestor, PluginContext, register_ingestor


@register_ingestor("my_plugin")
class MyPluginIngestor(GenericZarrIngestor):
    PRODUCT_NAME: ClassVar[str] = "my_plugin"

    def build_dataset(self, group: str, items: list[object], ctx: PluginContext):
        ...
```

Use the names `firecube plugins create my-plugin` generates (`MyPluginIngestor`,
`my_plugin`, `read_dataset`, `TIME_DIM`), so readers can map the example onto
their scaffold. Explain only the public API facts required to perform this task. Link complete
signatures, fields, defaults, and constraints to Reference.

## Step 1: Verify The Plugin

Give one local command that validates the plugin behavior.

=== "CLI"

    ```bash
    firecube ingest my_plugin ...
    ```

    ```text
    ...
    ```

=== "Python"

    {{ python_example("Product.<method>", "<example name>") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `ImportError` from a private runtime module | The plugin imports a private module | Import from `firecube.plugin_sdk` |

## What's Next

Link to task-oriented or reference pages, one item per link as
`- **Role:** [Title](path.md)` followed by one clause. Avoid internal design notes unless the
reader is implementing Firecube itself.
````

# Python API: Chunks

The family `Product.chunks` holds the chunk record commands. Its properties `runs`, `claims` and `compact` return the sub-families that follow.

::: firecube.ProductChunks
    options:
      filters: ["!^_"]

::: firecube.ChunkDeletionPlan

::: firecube.ChunkDeletionResult

::: firecube.SpanDeletionPlan

::: firecube.SpanDeletionResult

## Chunk Runs

The family `Product.chunks.runs` holds the run record commands.

::: firecube.ProductChunkRuns
    options:
      filters: ["!^_"]

::: firecube.RunAbandonResult

::: firecube.StaleRunSweep

## Chunk Claims

The family `Product.chunks.claims` holds the write claim commands.

::: firecube.ProductChunkClaims
    options:
      filters: ["!^_"]

::: firecube.ClaimClearResult

::: firecube.StaleClaimSweep

## Chunk Checkpoint

The family `Product.chunks.compact` holds the checkpoint commands.

::: firecube.ProductChunkCompact
    options:
      filters: ["!^_"]

::: firecube.CheckpointResult

::: firecube.CheckpointStatus

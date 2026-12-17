# DB2 generation

Function notes for [src/generation.js](../src/generation.js), in source order.
Trivial SQL quoting and error helpers are omitted.

## `createGeneration`

Creates DB2's reserved singleton generation table for a startup.

### findings

no findings

## `readGeneration`

Returns the generation and its root page, rejecting changes to the reserved
table's schema or singleton contents.

### findings

no findings

## `generationTemplate`

Returns a deterministic generation-page representation for the given page size.

### findings

no findings

## `canonicalGenerationPage`

Validates the reserved generation leaf byte-for-byte against the SQLite
generation template everywhere outside the 16-byte generation value (including
B-tree header fields such as freeblock/fragmented-byte counters and unallocated
zero bytes) and returns its canonical representation.

### findings

no findings

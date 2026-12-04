# Repair and scrub utilities

Function notes for [src/repair/utilr.js](../../src/repair/utilr.js), in source
order. Schema declarations and trivial wrappers are omitted.

## `normalizeScrubOptions`

Validates scrub configuration and selects enabled scheduling intervals.

### findings

no findings

## `normalizeRepairOptions`

Validates repair group size and total timeout, including explicit disablement.

### findings

no findings

## `sameSession`

Compares repair attempt identity and its committed snapshot boundary.

### findings

no findings

## `validateRepairMessage`

Validates a cluster repair request against its message-specific schema.

### findings

no findings

## `validateRepairApplyRequest`

Validates an Apply repair request against its message-specific schema.

### findings

no findings

## `validateRepairProcRequest`

Validates a Proc repair request against its message-specific schema.

### findings

no findings

## `validateRepairBegin`

Validates a stored repair boundary's shape, membership, and term.

### findings

no findings


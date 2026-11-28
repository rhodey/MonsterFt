# DB1 page images

Function notes for [src/dbpage.js](../src/dbpage.js), in source order.
Trivial helpers and nested callbacks are covered with their enclosing function.

## `freeLeaves`

Identifies freelist leaf pages and validates the freelist graph.

### findings

no findings

## `imageDigest`

Hashes the complete canonical page image, including dimensions, page numbers,
and normalization types.

### findings

no findings

## `readDb1Image`

Validates and exposes a canonical page image from a pinned transaction.

### findings

- **Accepted limitation for future DB2 validation: application-defined SQL
  functions are connection-local.** A database can persist CHECK constraints
  and index expressions naming such functions, but not their implementations.
  A separate validation reader without those registrations can reject a healthy
  database during integrity checking. Ordinary CHECK constraints and built-in
  functions are unaffected. The current DB1 schema does not require custom
  functions; support for them on DB2 repair readers is not planned.

## `writeDb1Image`

Installs a donor page image into the recipient transaction and verifies the
pages visible before commit.

### findings

- **Deferred: donor/recipient auto-vacuum mode mismatches.** A recipient opened
  with FULL auto-vacuum can fail or change the installed image at COMMIT even
  after successful page readback. Replacing page 1 does not clear its cached
  auto-vacuum behavior. A damaged recipient header can cause this mismatch.
  Matching NONE, FULL, and INCREMENTAL modes passed the tested controls; this
  does not establish a requirement to use NONE exclusively. Current DB1 adoption
  rejects a changed image during postcommit verification. Handling mismatched
  modes remains deferred for repair.

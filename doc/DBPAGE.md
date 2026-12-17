# Canonical database pages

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

## `readImage`

Validates and exposes a canonical DB1 or DB2 image from a pinned transaction.

### findings

- **Accepted limitation for DB2 validation: application-defined SQL
  functions are connection-local.** A database can persist CHECK constraints
  and index expressions naming such functions, but not their implementations.
  A separate validation reader without those registrations can reject a healthy
  database during integrity checking. Ordinary CHECK constraints and built-in
  functions are unaffected. The DB1 schema does not require custom functions;
  support on DB2 repair readers is not planned. See also `finalizeRepair` in
  [repair/PAGES.md](repair/PAGES.md).

## `readDb1Image` / `readDb2Image`

Return the canonical image and complete digest for the requested database kind.

### findings

no findings

## `readDb2Range`

Hashes a committed scrub range using canonical page representations and the
current database dimensions, reading `FREE_LEAF` pages from SQLite (while still
hashing zeros) so media I/O errors on freelist leaves surface during scrub.

### findings

- **Accepted cost:** a small scrub range may still require reading and
  classifying the entire freelist. The configured page count does not bound
  that metadata work.
- **Accepted execution contract:** matching rows alone do not guarantee
  matching pages. Application mutations and their order must be deterministic;
  connection state inherited from earlier commands is unsupported.
- **Deferred: VACUUM support.** Coordinated execution alone is not an established
  guarantee of page equality for VACUUM. Use coordinated ANALYZE rather than
  PRAGMA optimize for supported statistics maintenance.

## `writeDb1Image`

Installs a donor page image into the recipient transaction and verifies the
pages visible before commit.

### findings

- **Accepted: donor/recipient auto-vacuum mode mismatches.** A recipient opened
  with FULL auto-vacuum can fail or change the installed image at COMMIT even
  after successful page readback because replacing page 1 does not clear its
  cached auto-vacuum behavior. Accepted because local DB1s are all created with
  matching settings (a mismatch requires a damaged header or external change),
  postcommit verification rejects any altered image safely without silent
  corruption, and online repair recreates incompatible recipients (see
  `openRepairWriter` in [repair/PAGES.md](repair/PAGES.md)).

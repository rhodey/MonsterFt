import test from 'tape'
import { execFileSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'

test('DB1 hashing, installation, and verification do not retain the database in page buffers', (t) => {
  const fixture = fileURLToPath(new URL('./fixtures/dbpage-stream-memory.js', import.meta.url))
  try {
    const result = JSON.parse(execFileSync(process.execPath, [
      '--expose-gc', '--max-old-space-size=32', fixture,
    ], { encoding: 'utf8', timeout: 60_000 }))
    const budget = 8 * 1024 * 1024
    t.ok(result.databaseBytes >= 32 * 1024 * 1024, 'the database exceeds the page-buffer budget fourfold')
    t.ok(result.freePages > 0, 'the image includes freelist classification metadata')
    for (const [phase, bytes] of Object.entries(result.peakPageBuffers)) {
      t.ok(bytes < budget, `${phase} retains less than 8 MiB of page buffers (${bytes} bytes)`)
    }
    t.ok(result.matched, 'the committed and reopened complete image matches the donor')
    t.equal(result.rowCount, 3456, 'the installed SQL rows are intact')
  } catch (error) {
    t.fail(error.stack)
  }
  t.end()
})

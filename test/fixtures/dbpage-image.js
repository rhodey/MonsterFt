import { readDb1Image } from '../../src/dbpage.js'

// Only small test fixtures retain page bytes after their read transaction closes.
function collectDb1Image(db, schema='main') {
  const image = readDb1Image(db, schema)
  return { ...image, pages: [...image.pages()] }
}

export { collectDb1Image }

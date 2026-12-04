import { DatabaseSync } from 'node:sqlite'

// Exercise the real installer transaction while changing one SQLite write.
function interceptPageWrites(intercept) {
  const prepare = DatabaseSync.prototype.prepare
  DatabaseSync.prototype.prepare = function (sql) {
    const statement = prepare.call(this, sql)
    if (!/INSERT INTO (?:main\.)?sqlite_dbpage/i.test(sql)) { return statement }
    const run = statement.run
    statement.run = function (...args) {
      return intercept(args, () => run.apply(this, args))
    }
    return statement
  }
  return () => { DatabaseSync.prototype.prepare = prepare }
}

export { interceptPageWrites }

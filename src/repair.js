import { MonsterEngine } from './monster.js'
import { LEADER } from './raft.js'
import * as Err from './error.js'
import * as util from './util.js'
import * as utilm from './utilm.js'

class RepairEngine extends MonsterEngine {
  constructor(proc, opts = {}) {
    super(proc, opts)
    const meta = this.store.load()
    this.scrub = utilm.normalizeScrubOptions(this.opts)
    this.scrubNextPage = Number(meta.scrub_next_page)
    this.scrubCycleEnd = Number(meta.scrub_cycle_end)
    this.scrubCmdCount = meta.scrub_cmd_count
    this.scrubPageCount = Number(meta.scrub_page_count)
    this.scrubTimer = null
    this.scrubDue = false
  }

  start(pageCount) {
    if (this.repairState === Err.REPAIR_NONE) { this.cacheScrubPageCount(pageCount) }
    super.start()
  }

  drain(clientId) {
    this.executor.cancel(this.scrubTimer)
    this.scrubTimer = null
    this.scrubDue = false
    super.drain(clientId)
  }

  cacheScrubPageCount(pageCount) {
    this.writeOne('UPDATE monsterft_meta SET scrub_page_count = ? WHERE id = 1',
      [pageCount], 'cache scrub page count')
    this.scrubPageCount = pageCount
  }

  restartScrubTimer() {
    this.executor.cancel(this.scrubTimer)
    this.scrubTimer = null
    this.scrubDue = false
    if (this.state === LEADER && !this.draining && this.scrub && this.scrub.intervalMs !== null) {
      this.scrubTimer = this.executor.after(this.scrub.intervalMs, () => {
        this.scrubTimer = null
        this.scrubDue = true
        this.pumpLeader()
      })
    }
  }

  nextCommand(completing = null) {
    if (this.draining) { return null }
    // decide() can append the next CMD together with a not-yet-applied SYNC.
    const count = this.scrubCmdCount + (completing && !completing.scrub ? 1n : 0n)
    if (this.scrub && !completing?.scrub && (this.scrubDue ||
        (this.scrub.intervalCmd !== null && count >= this.scrub.intervalCmd))) {
      const cycleEnd = this.scrubCycleEnd || this.scrubPageCount
      const start = this.scrubNextPage
      return { items: [], scrub: {
        start, count: Math.min(this.scrub.pages, cycleEnd - start + 1), cycleEnd,
      } }
    }
    return super.nextCommand()
  }

  writeCommandDecision(entry, seq, hash, repair) {
    const command = this.pendingCommand
    if (repair === Err.REPAIR_NONE) {
      if (command.scrub) {
        const next = command.scrub.start + command.scrub.count
        this.scrubNextPage = next > command.scrub.cycleEnd ? 1 : next
        this.scrubCycleEnd = next > command.scrub.cycleEnd ? 0 : command.scrub.cycleEnd
        this.scrubCmdCount = 0n
        this.restartScrubTimer()
      } else { this.scrubCmdCount++ }
    }
    this.writeOne(`UPDATE monsterft_meta SET pending_cmd_seq = NULL,
      applied_seq = ?, applied_entry_hash = ?, repair_state = ?,
      scrub_next_page = ?, scrub_cycle_end = ?, scrub_cmd_count = ?
      WHERE id = 1 AND pending_cmd_seq = ?`, [seq, hash, repair,
      this.scrubNextPage, this.scrubCycleEnd, this.scrubCmdCount, entry.cmdSeq], 'write CMD decision')
  }

  leaderChanged() {
    this.executor.cancel(this.scrubTimer)
    this.scrubTimer = null
    this.scrubDue = this.state === LEADER && this.scrub !== null && this.scrub.intervalMs !== null
    super.leaderChanged()
  }

  recordApply(receipt, outcomes) {
    super.recordApply(receipt, outcomes)
    if (this.pendingApply.scrub) {
      if (outcomes[0][0] !== 0) {
        throw new Err.ErrorWithCode('scrub result is illegal', Err.MONSTER_ILLEGAL)
      }
      const result = util.validate(utilm.scrubResultSchema, outcomes[0][1],
        'scrub result', Err.RPC_ILLEGAL)
      this.cacheScrubPageCount(result.pageCount)
    }
  }
}

export { RepairEngine }

import { MonsterEngine } from '../monster.js'
import { CANDIDATE, LEADER } from '../raft.js'
import * as Err from '../error.js'
import * as util from '../util.js'
import { pack } from 'msgpackr'
import { errorFromWire, errorToWire } from '../wire.js'
import * as utilm from '../utilm.js'
import * as utilr from './utilr.js'

const PHASE_DRAINING = 'draining'
const PHASE_COMMITTING = 'committing'
const PHASE_PINNING = 'pinning'
const PHASE_VOTING = 'voting'
const PHASE_READY = 'ready'

const failed = (message, code=Err.REPAIR_FAILED) => new Err.ErrorWithCode(message, code)
const contextKey = (report) => pack([
  report.receipt.seq, report.receipt.entry_hash, report.pageCount, report.pageSize, report.autoVacuum,
]).toString('hex')

const groupBy = (items, key) => {
  const groups = new Map()
  for (const [id, value] of items) {
    const identity = key(value)
    const group = groups.get(identity) ?? []
    group.push([id, value])
    groups.set(identity, group)
  }
  return [...groups.values()].sort((a, b) => b.length - a.length)
}

class RepairEngine extends MonsterEngine {
  constructor(proc, opts = {}) {
    super(proc, opts)
    const meta = this.store.load()
    this.scrub = utilr.normalizeScrubOptions(this.opts)
    this.scrubNextPage = Number(meta.scrub_next_page)
    this.scrubCycleEnd = Number(meta.scrub_cycle_end)
    this.scrubCmdCount = meta.scrub_cmd_count
    this.scrubPageCount = Number(meta.scrub_page_count)
    this.scrubTimer = null
    this.scrubDue = false
    this.proc = proc
    this.repair = utilr.normalizeRepairOptions(this.opts)
    this.lastReceipt = this.store._captured.receipt
    this.donor = null
    this.localRepair = null
    this.db2Reads = new Map()
    this.db2Releases = new Map()
    this.repairRetired = new Set()
    this.retiredRepair = null
    this.repairReleases = new Map()
    this.readyRepair = null
    this.nextRepair = null
    this.pinAfterCommit = null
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
    if (this.donor && [PHASE_DRAINING, PHASE_COMMITTING, PHASE_PINNING].includes(this.donor.phase)) { return null }
    if (this.nextRepair?.due) {
      const next = this.nextRepair.next
      this.nextRepair = null
      return { items: [], repairComplete: next }
    }
    // decide() can append the next CMD together with a not-yet-applied SYNC.
    const count = this.scrubCmdCount + (completing && !completing.scrub && !completing.repairComplete ? 1n : 0n)
    if (this.scrub && !completing?.scrub && (this.scrubDue ||
        (this.scrub.intervalCmd !== null && count >= this.scrub.intervalCmd))) {
      const cycleEnd = this.scrubCycleEnd || this.scrubPageCount
      const start = this.scrubNextPage
      if (cycleEnd < start) {
        throw new Err.ErrorWithCode('scrub progress is corrupt', Err.MONSTER_CORRUPT)
      }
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
      } else if (!command.repairComplete) { this.scrubCmdCount++ }
    }
    this.writeOne(`UPDATE monsterft_meta SET pending_cmd_seq = NULL, pending_local_digest = NULL,
      applied_seq = ?, applied_entry_hash = ?, repair_state = ?,
      scrub_next_page = ?, scrub_cycle_end = ?, scrub_cmd_count = ?
      WHERE id = 1 AND pending_cmd_seq = ?`, [seq, hash, repair,
      this.scrubNextPage, this.scrubCycleEnd, this.scrubCmdCount, entry.cmdSeq], 'write CMD decision')
  }

  leaderChanged() {
    if (this.donor && (this.state !== LEADER || this.donor.session.term !== this.term)) {
      this.endRepair(false)
    }
    if (this.localRepair && (this.localRepair.session.term !== this.term ||
        this.state === CANDIDATE || this.leader !== this.localRepair.session.leader)) {
      this.releaseLocal(this.localRepair.session)
    }
    if (this.retiredRepair && (this.retiredRepair.term !== this.term ||
        this.state === CANDIDATE || this.leader !== this.retiredRepair.leader)) {
      this.retiredRepair = null
    }
    if (this.state !== LEADER) { this.nextRepair = null }
    for (const [to, release] of this.repairReleases) {
      if (this.state !== LEADER || release.session.term !== this.term) {
        this.executor.cancel(release.timer)
        this.repairReleases.delete(to)
      }
    }
    this.executor.cancel(this.scrubTimer)
    this.scrubTimer = null
    this.scrubDue = this.state === LEADER && !this.draining && this.scrub !== null && this.scrub.intervalMs !== null
    super.leaderChanged()
  }

  recordApply(receipt, outcomes) {
    super.recordApply(receipt, outcomes)
    this.lastReceipt = receipt
  }

  recordStagedApply(receipt, outcomes) {
    super.recordStagedApply(receipt, outcomes)
    if (this.pendingApply.scrub) {
      const result = util.validate(utilr.scrubResultSchema, outcomes[0][1],
        'scrub result', Err.RPC_ILLEGAL)
      this.cacheScrubPageCount(result.pageCount)
    }
  }

  recordCommitReceipt(receipt) {
    super.recordCommitReceipt(receipt)
    this.lastReceipt = receipt
  }

  afterCommit() {
    if (this.pinAfterCommit) {
      const session = this.pinAfterCommit
      this.pinAfterCommit = null
      this.proc._repair1.pin(session)
    }
  }

  stop() {
    this.proc._repair1.close()
    this.db2Reads.clear()
    this.db2Releases.clear()
    super.stop()
  }

  applyBlocked() { return this.localRepair?.blocked === true }

  isRepairRetired(session) {
    if (this.repairRetired.has(utilr.attemptKey(session))) { return true }
    return this.retiredRepair !== null &&
      this.retiredRepair.term === session.term &&
      this.retiredRepair.leader === session.leader &&
      session.seq !== undefined && session.seq <= this.retiredRepair.seq
  }

  retireRepair(session) {
    this.repairRetired.add(utilr.attemptKey(session))
    if (session.seq !== undefined) {
      if (!this.retiredRepair || this.retiredRepair.term !== session.term ||
          this.retiredRepair.leader !== session.leader || session.seq > this.retiredRepair.seq) {
        this.retiredRepair = { term: session.term, leader: session.leader, seq: session.seq }
      }
    }
  }

  applyControl(record, seq, hash, entry) {
    if (entry.type !== 'repair_begin') { return false }
    utilr.validateRepairBegin(entry, this.nodes, record.term)
    if (seq === 0n || this.lastReceipt.seq < 0n) {
      throw new Err.ErrorWithCode('repair boundary precedes setup', Err.MONSTER_CORRUPT)
    }
    if (this.pendingCommand !== null || this.pendingCommit !== null) {
      throw new Err.ErrorWithCode('repair boundary while a CMD is pending', Err.MONSTER_CORRUPT)
    }
    this.advanceApplied(seq, hash)
    const session = { ...entry.session, seq, hash }
    if (session.target === this.id || session.term !== this.term ||
        session.leader !== this.leader || this.isRepairRetired(session)) {
      this.executor.enqueue(() => this.applyNextReady())
      return true
    }
    if (this.localRepair) { this.releaseLocal(this.localRepair.session) }
    const local = { session, pages: entry.repairPages, receipt: this.lastReceipt, blocked: true,
      info: null, db1: null, report: null, failed: false,
      db2PinCid: null, db2InventoryCid: null, db1PrepareCid: null, timer: null }
    this.localRepair = local
    if (session.leader === this.id) {
      this.pinAfterCommit = session
    } else {
      local.timer = this.executor.after(this.repair.repairTimeout, () => {
        if (this.localRepair === local) { this.releaseLocal(local.session) }
      })
    }
    if (this.donor && utilr.sameAttempt(this.donor.session, session)) {
      this.donor.session = session
      this.donor.phase = PHASE_PINNING
      this.donor.boundary = { seq, hash, receipt: this.lastReceipt }
    }
    this.requestRepairDb2Pin(local)
    if (session.leader === this.id) { this.requestRepairDb1Prepare(local) }
    return true
  }

  requestRepairDb2Pin(local) {
    local.db2PinCid = this.nextLocalCid()
    this.output('apply', { type: 'repair_db2_pin', cid: local.db2PinCid,
      session: local.session, receipt: local.receipt, pages: local.pages })
  }

  receiveRepairDb2PinResult(reply) {
    const local = this.localRepair
    if (!local || local.db2PinCid !== reply.cid || !utilr.sameSession(local.session, reply.session)) { return }
    local.db2PinCid = null
    local.blocked = false
    if (reply.error) {
      const error = errorFromWire(reply.error)
      if (Err.isCorruptionError(error)) { throw error }
      this.localRepairFailed(local, error)
      this.applyNextReady()
      return
    }
    const result = reply.result
    local.info = result
    if (this.id === local.session.leader) { this.recordPinned(this.id, local.session, result) }
    else { this.reportToLeader('repair_pinned', local, { receipt: result.receipt, pageCount: result.pageCount }) }
    this.requestRepairDb2Inventory(local)
    this.applyNextReady()
  }

  requestRepairDb2Inventory(local) {
    local.db2InventoryCid = this.nextLocalCid()
    this.output('apply', { type: 'repair_db2_inventory', cid: local.db2InventoryCid, session: local.session })
  }

  receiveRepairDb2InventoryResult(reply) {
    const local = this.localRepair
    if (!local || local.db2InventoryCid !== reply.cid || !utilr.sameSession(local.session, reply.session)) { return }
    local.db2InventoryCid = null
    if (reply.error) {
      const error = errorFromWire(reply.error)
      if (Err.isCorruptionError(error)) { throw error }
      this.localRepairFailed(local, error)
      return
    }
    local.report = { ...local.info, ...reply.result }
    if (this.id === local.session.leader) { this.recordReport(this.id, local.session, local.report) }
    else { this.reportToLeader('repair_report', local, { report: local.report }) }
  }

  requestRepairDb1Prepare(local) {
    local.db1PrepareCid = this.nextLocalCid()
    this.output('gate', { type: 'repair_db1_prepare', cid: local.db1PrepareCid, session: local.session })
  }

  receiveRepairDb1PrepareFinish(reply) {
    const local = this.localRepair
    if (!local || local.db1PrepareCid !== reply.cid || !utilr.sameSession(local.session, reply.session)) { return }
    local.db1PrepareCid = null
    const outcome = this.proc._repair1.finishPrepare()
    if (!outcome) {
      throw new Err.ErrorWithCode('DB1 preparation result is missing', Err.MONSTER_ILLEGAL)
    }
    const { result, error } = outcome
    if (error) {
      if (Err.isCorruptionError(error)) { throw error }
      this.localRepairFailed(local, error, 'db1')
      return
    }
    local.db1 = result
    this.chooseDb2Groups()
  }

  requestRepairDb2Read(session, group, callback) {
    const cid = this.nextLocalCid()
    this.db2Reads.set(cid, { session, callback })
    this.output('apply', { type: 'repair_db2_read', cid, session, group })
  }

  receiveRepairDb2ReadResult(reply) {
    const read = this.db2Reads.get(reply.cid)
    if (!read || !utilr.sameSession(read.session, reply.session)) { return }
    this.db2Reads.delete(reply.cid)
    const error = reply.error ? errorFromWire(reply.error) : null
    if (error && Err.isCorruptionError(error)) { throw error }
    read.callback(error, reply.result)
  }

  requestRepairDb2Release(session, callback) {
    const cid = this.nextLocalCid()
    this.db2Releases.set(cid, { session, callback })
    this.output('apply', { type: 'repair_db2_release', cid, session })
  }

  receiveRepairDb2ReleaseResult(reply) {
    const release = this.db2Releases.get(reply.cid)
    if (!release || !utilr.sameAttempt(release.session, reply.session)) { return }
    this.db2Releases.delete(reply.cid)
    release.callback(reply.error ? errorFromWire(reply.error) : null)
  }

  localRepairFailed(local, error, owner='apply') {
    local.failed = true
    local.blocked = false
    this.warn(error)
    if (this.id === local.session.leader) {
      if (owner === 'db1') { this.endRepair(false, error) }
      else { this.recordReport(this.id, local.session, null) }
    } else { this.reportToLeader('repair_report', local, { error: errorToWire(error, false) }) }
  }

  reportToLeader(type, local, fields) {
    const send = () => {
      if (this.localRepair !== local || this.term !== local.session.term || this.leader !== local.session.leader) { return }
      this.request(local.session.leader, { type, session: local.session, ...fields }, this.rpcTimeout,
        (error) => {
          if (!error || this.localRepair !== local) { return }
          if (error.code === Err.RPC_TIMEOUT || error.code === Err.SEND_ERROR) {
            this.executor.after(this.retryms, send)
          } else {
            // A restarted follower may replay an old boundary after forgetting
            // its retirement. The donor's rejection closes that new reader.
            this.warn(error)
            this.releaseLocal(local.session)
          }
        })
    }
    send()
  }

  recordPinned(from, session, result) {
    const donor = this.donor
    if (!donor || !utilr.sameSession(donor.session, session)) { return }
    donor.pinned.add(from)
    if (donor.phase === PHASE_PINNING && donor.pinned.size >= this.quorum) {
      donor.phase = PHASE_VOTING
      this.pumpLeader()
    }
  }

  recordReport(from, session, report, error=null) {
    const donor = this.donor
    if (!donor || !utilr.sameSession(donor.session, session) || from === session.target) { return }
    if (donor.reports.has(from)) { return }
    if (report && utilr.hashCount(report.hashes) !== Math.ceil(report.pageCount / donor.pages)) {
      error = failed('repair report has an incomplete group vector', Err.RPC_ILLEGAL)
      report = null
    }
    donor.reports.set(from, report)
    if (error) { this.warn(error) }
    if (donor.phase === PHASE_READY) { this.updateDb2SourcesAndNominee() }
    else { this.chooseDb2Groups() }
  }

  chooseDb2Groups() {
    const donor = this.donor
    if (!donor || donor.phase === PHASE_READY || !donor.session.hash) { return }
    const reports = [...donor.reports].filter(([, report]) => report !== null)
    const missing = this.nodes.length - 1 - donor.reports.size
    const contexts = groupBy(reports, contextKey)
    const matching = contexts.find((group) => group.length >= this.quorum)
    if (!matching) {
      if ((contexts[0]?.length ?? 0) + missing < this.quorum) { this.endRepair(false, failed('repair snapshot context has no quorum')) }
      return
    }
    const reference = matching[0][1]
    const count = utilr.hashCount(reference.hashes)
    const hashes = Buffer.allocUnsafe(count * 16)
    for (let index = 0; index < count; index++) {
      const groups = groupBy(matching, (report) => utilr.hashHexAt(report.hashes, index))
      const winner = groups.find((group) => group.length >= this.quorum)
      if (!winner) {
        if ((groups[0]?.length ?? 0) + missing < this.quorum) { this.endRepair(false, failed(`repair group ${index} has no quorum`)) }
        return
      }
      utilr.copyHash(winner[0][1].hashes, hashes, index)
    }
    if (!this.localRepair?.db1) { return }
    donor.hashes = hashes
    donor.context = contextKey(reference)
    donor.db2 = { pageSize: reference.pageSize, pageCount: reference.pageCount,
      autoVacuum: reference.autoVacuum, repairPages: donor.pages, hashes }
    donor.phase = PHASE_READY
    this.updateDb2SourcesAndNominee()
    this.pumpLeader()
  }

  updateDb2SourcesAndNominee() {
    const donor = this.donor
    const matching = [...donor.reports].filter(([, report]) => report && contextKey(report) === donor.context)
    const count = utilr.hashCount(donor.hashes)
    donor.sources = Array.from({ length: count }, (_, index) => matching
      .filter(([, report]) => utilr.hashEqualsAt(report.hashes, donor.hashes, index))
      .map(([id]) => id).sort((a, b) => a === this.id ? -1 : b === this.id ? 1 : a.localeCompare(b)))
    donor.nominee = this.nodes.find((id) => {
      const report = donor.reports.get(id)
      return report && (contextKey(report) !== donor.context || !utilr.hashesEqual(report.hashes, donor.hashes))
    }) ?? null
  }

  pumpLeader() {
    if (this.donor?.phase === PHASE_DRAINING) {
      super.pumpLeader()
      const donor = this.donor
      if (this.stopped || this.fatalError || this.repairState !== Err.REPAIR_NONE ||
          !donor || donor.phase !== PHASE_DRAINING || this.state !== LEADER || this.pendingApply ||
          this.pendingCommit || this.pendingCommand || this.leaderCommand ||
          this.appliedSeq < this.commitSeq || this.commitTerm !== this.term) { return }
      donor.phase = PHASE_COMMITTING
      const payload = pack({ type: 'repair_begin', session: donor.session, repairPages: donor.pages })
      const seq = this.appendEntry(payload, (error) => {
        if (this.donor !== donor) { return }
        if (error) { this.warn(error) }
      })
      donor.session = { ...donor.session, seq, hash: utilm.digestEntry(this.term, payload) }
      return
    }
    if (this.donor && [PHASE_COMMITTING, PHASE_PINNING].includes(this.donor.phase)) { return }
    super.pumpLeader()
  }

  holdReplication(target) {
    const state = this.replication.get(target)
    if (!state) { return }
    state.cancelled = true
    this.executor.cancel(state.retryTimer)
    for (const cid of [state.cid, ...state.heartbeatCids]) {
      const pending = this.requests.get(cid)
      if (pending) { this.executor.cancel(pending.timer) }
      this.requests.delete(cid)
    }
    this.replication.delete(target)
    this.pongs.delete(target)
  }

  restoreReplication(target) {
    if (this.state !== LEADER || this.replication.has(target)) { return }
    const state = { to: target, term: this.term, nextIndex: this.seq + 1n, matchIndex: -1n,
      cid: null, retryTimer: null, cancelled: false, heartbeatCids: new Set() }
    this.replication.set(target, state)
    this.heartbeatFollower(state)
  }

  admitRepair(from, message) {
    if (this.state !== LEADER) { throw failed('node not leader', Err.NOT_LEADER) }
    if (message.term !== this.term) { throw failed('repair leader term changed', Err.TERM_DIFF) }
    if (!this.repair.repairPages) { throw failed('online repair is disabled') }
    if (this.quorum >= this.nodes.length) { throw failed('repair cannot obtain quorum without its target') }
    if (this.donor) {
      if (this.donor.session.target !== from || this.donor.session.attempt !== message.attempt) {
        throw failed('another repair is active', Err.REPAIR_BUSY)
      }
      return
    }
    const session = { target: from, attempt: message.attempt, leader: this.id, term: this.term }
    if (this.repairRetired.has(utilr.attemptKey(session))) {
      throw failed('repair attempt is already retired')
    }
    if (message.repairPages > this.repair.repairPages) {
      throw failed('repair group size exceeds local limit', Err.RPC_ILLEGAL)
    }
    this.nextRepair = null
    const donor = { session, phase: PHASE_DRAINING, pages: message.repairPages,
      reports: new Map(), pinned: new Set(), unavailable: new Set(), timer: null }
    this.donor = donor
    this.holdReplication(from)
    donor.timer = this.executor.after(this.repair.repairTimeout, () => {
      if (this.donor === donor) { this.endRepair(false, failed('repair deadline expired', Err.REPAIR_TIMEOUT)) }
    })
    this.executor.enqueue(() => this.pumpLeader())
  }

  releaseLocal(session, complete=() => {}) {
    this.repairRetired.add(utilr.attemptKey(session))
    this.proc._repair1.release(session)
    if (this.pinAfterCommit && utilr.sameAttempt(this.pinAfterCommit, session)) { this.pinAfterCommit = null }
    if (this.localRepair && utilr.sameAttempt(this.localRepair.session, session)) {
      this.executor.cancel(this.localRepair.timer)
      this.localRepair = null
    }
    for (const [cid, read] of this.db2Reads) {
      if (utilr.sameAttempt(read.session, session)) { this.db2Reads.delete(cid) }
    }
    for (const [cid, release] of this.db2Releases) {
      if (utilr.sameAttempt(release.session, session)) { this.db2Releases.delete(cid) }
    }
    this.requestRepairDb2Release(session, complete)
    this.executor.enqueue(() => this.applyNextReady())
  }

  releaseFollower(to, session) {
    const existing = this.repairReleases.get(to)
    if (existing) {
      if (existing.session.seq >= session.seq) { return }
      this.executor.cancel(existing.timer)
    }
    const release = { to, session, timer: null, delay: this.retryms }
    this.repairReleases.set(to, release)
    const send = () => {
      if (this.repairReleases.get(to) !== release || this.state !== LEADER || this.term !== session.term) { return }
      release.timer = null
      this.request(to, { type: 'repair_release', session }, this.rpcTimeout, (error) => {
        if (this.repairReleases.get(to) !== release) { return }
        if (!error || (error.code !== Err.RPC_TIMEOUT && error.code !== Err.SEND_ERROR)) {
          this.repairReleases.delete(to)
        } else {
          const delay = release.delay
          release.delay = Math.min(this.opts.electionTimeout, delay * 2)
          release.timer = this.executor.after(delay, send)
        }
      })
    }
    send()
  }

  endRepair(success, error=null) {
    const donor = this.donor
    if (!donor) { return }
    this.donor = null
    this.executor.cancel(donor.timer)
    this.readyRepair = { session: donor.session, success, error }
    this.releaseLocal(donor.session)
    if (this.state === LEADER && this.term === donor.session.term) {
      this.restoreReplication(donor.session.target)
      if (donor.phase !== PHASE_DRAINING) {
        for (const to of this.nodes) {
          if (to !== this.id && to !== donor.session.target) { this.releaseFollower(to, donor.session) }
        }
      }
      if (success && donor.nominee) { this.nextRepair = { target: donor.session.target, next: donor.nominee, due: false } }
      this.executor.enqueue(() => this.pumpLeader())
    }
    if (error) { this.warn(error) }
  }

  replicated(target) {
    if (this.nextRepair?.target === target) {
      this.nextRepair.due = true
      this.executor.enqueue(() => this.pumpLeader())
    }
  }

  repairAck(to, cid, fields={}) { this.send(to, { type: 'ack', cid, term: this.term, ...fields }) }

  requireDonor(from, session) {
    if (this.state !== LEADER) { throw failed('node not leader', Err.NOT_LEADER) }
    const donor = this.donor
    if (!donor || donor.session.target !== from || !utilr.sameSession(donor.session, session)) {
      throw failed('repair attempt is not active')
    }
    return donor
  }

  fetchGroup(session, group, sources, callback) {
    const donor = this.donor
    let transientError = null
    const next = (index) => {
      if (this.donor !== donor) { return }
      const source = sources[index]
      if (!source) { callback(transientError ?? failed('winning repair pages are unavailable')); return }
      if (donor.unavailable.has(source)) { next(index + 1); return }
      const received = (error, result) => {
        if (this.donor !== donor) { return }
        if (error) {
          if ([Err.RPC_TIMEOUT, Err.SEND_ERROR].includes(error.code)) { transientError = error }
          else { donor.unavailable.add(source) }
          next(index + 1)
        } else { callback(null, result) }
      }
      if (source === this.id) {
        this.requestRepairDb2Read(session, group, received)
      } else {
        this.request(source, { type: 'repair_fetch', session, group }, this.rpcTimeout,
          (error, reply) => {
            if (error) { received(error); return }
            try {
              const pages = util.validate(utilr.repairPagesSchema, reply?.pages, 'repair_fetch pages')
              received(null, { pages })
            } catch (err) {
              this.warn(err)
              received(err)
            }
          })
      }
    }
    next(0)
  }

  readRepairDb2(from, message, donor) {
    const { group, session, cid } = message
    const sources = donor.sources[group]
    if (!sources) { throw failed('repair group is outside the winning image', Err.RPC_ILLEGAL) }
    this.fetchGroup(session, group, sources, (error, result) => {
      if (error) { this.rpcError(from, cid, error) }
      else { this.repairAck(from, cid, { session, pages: result.pages }) }
    })
  }

  receive(from, message) {
    if (typeof message.type !== 'string' || !message.type.startsWith('repair_')) { super.receive(from, message); return }
    if (this.stopped || !this.nodes.includes(from) || from === this.id) { return }
    try {
      utilr.validateRepairMessage(message)
      const { cid, session } = message
      if (message.type === 'repair_discover') {
        this.repairAck(from, cid, { leader: this.leader }); return
      }
      if (message.type === 'repair_request') {
        this.admitRepair(from, message)
        this.repairAck(from, cid, { accepted: true, attempt: message.attempt, leader: this.id }); return
      }
      if (message.type === 'repair_status') {
        if (this.state !== LEADER) { throw failed('node not leader', Err.NOT_LEADER) }
        if (message.term !== this.term) { throw failed('repair leader term changed', Err.TERM_DIFF) }
        const donor = this.donor
        if (!donor || donor.session.target !== from || donor.session.attempt !== message.attempt) {
          const ready = this.readyRepair
          const matched = ready && ready.session.target === from &&
            ready.session.attempt === message.attempt && ready.session.term === message.term
          this.rpcError(from, cid, (matched ? ready.error : null) ?? failed('repair attempt is not active'))
          return
        }
        if (donor.phase !== PHASE_READY) { this.repairAck(from, cid, { pending: true }); return }
        this.repairAck(from, cid, { session: donor.session, boundary: donor.boundary,
          db1: this.localRepair.db1, db2: donor.db2 }); return
      }
      if (message.type === 'repair_release') {
        if (session.leader !== from || session.term !== this.term || this.leader !== from) {
          throw failed('repair leader changed', Err.TERM_DIFF)
        }
        this.retireRepair(session)
        const target = this.localRepair && session.seq !== undefined &&
            this.localRepair.session.seq <= session.seq
          ? this.localRepair.session : session
        this.releaseLocal(target, (error) => error ? this.rpcError(from, cid, error) : this.repairAck(from, cid))
        return
      }
      if (message.type === 'repair_pinned' || message.type === 'repair_report') {
        if (this.state !== LEADER || !this.donor || !utilr.sameSession(this.donor.session, session) || from === session.target) {
          throw failed('repair vote belongs to an inactive attempt')
        }
        if (message.type === 'repair_pinned') { this.recordPinned(from, session, message) }
        else { this.recordReport(from, session, message.report ?? null, message.error ? errorFromWire(message.error) : null) }
        this.repairAck(from, cid); return
      }
      if (message.type === 'repair_fetch') {
        if (from !== session.leader || this.leader !== from || session.term !== this.term ||
            !this.localRepair || !this.localRepair.report ||
            !utilr.sameSession(this.localRepair.session, session)) { throw failed('repair snapshot is unavailable') }
        this.requestRepairDb2Read(session, message.group, (error, result) => {
          if (error) { this.rpcError(from, cid, error) }
          else { this.repairAck(from, cid, { session, pages: result.pages }) }
        })
        return
      }
      if (message.type === 'repair_cancel') {
        if (this.donor && from === this.donor.session.target && utilr.sameAttempt(this.donor.session, session)) { this.endRepair(false) }
        this.repairAck(from, cid); return
      }
      if (message.type === 'repair_installed' && this.readyRepair?.success && from === session.target &&
          this.state === LEADER && this.term === session.term && utilr.sameSession(this.readyRepair.session, session)) {
        this.repairAck(from, cid); return
      }
      const donor = this.requireDonor(from, session)
      if (message.type === 'repair_installed') {
        if (donor.phase !== PHASE_READY) { throw failed('repair image is not ready') }
        this.endRepair(true)
        this.repairAck(from, cid); return
      }
      if (donor.phase !== PHASE_READY) { throw failed('repair image is not ready') }
      if (message.type === 'repair_read_db1') {
        if (message.count > donor.pages || message.count > this.repair.repairPages) {
          throw failed('DB1 repair group is too large', Err.RPC_ILLEGAL)
        }
        const result = this.proc._repair1.read(session, message.start, message.count)
        this.repairAck(from, cid, { session, ...result })
      } else { this.readRepairDb2(from, message, donor) }
    } catch (error) {
      if (![Err.RPC_ILLEGAL, Err.NOT_LEADER, Err.TERM_DIFF, Err.REPAIR_BUSY, Err.REPAIR_FAILED].includes(error.code)) {
        throw error
      }
      if (util.isCid(message.cid)) { this.rpcError(from, message.cid, error) }
      else { this.warn(error) }
    }
  }
}

export { RepairEngine }

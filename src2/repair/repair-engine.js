import * as Err from '../error.js'
import * as util from '../util.js'
import * as wire from '../wire.js'
import * as C from '../crypto.js'
import { LEADER, REPLICA } from '../bft.js'
import { MonsterEngine, encodeCmdEntry } from '../monster.js'
import { databasePaths } from '../storage.js'
import * as utilr from './utilr.js'
import { RepairDb1 } from './repair-db1.js'
import { Db1Scrubber } from './scrub-db1.js'

const PHASE_DRAINING = 'draining'
const PHASE_COMMITTING = 'committing'
const PHASE_VOTING = 'voting'
const PHASE_READY = 'ready'

const failed = (message, code = Err.REPAIR_FAILED) => new Err.ErrorWithCode(message, code)

// Layer 3: Background DB2 scrubbing + BFT quorum-verified (>= f+1) online repair
// coordinator (deduplicated RepairManifestQC) and direct survivor donor serving
// (logical hash-chained DB1 log + physical DB2 page groups).
class RepairEngine extends MonsterEngine {
  constructor(host, opts = {}) {
    super(host, opts)
    const meta = this.store.loadMeta()
    this.scrub = utilr.normalizeScrubOptions(this.opts)
    this.scrubNextPage = meta.scrub_next_page
    this.scrubCycleEnd = meta.scrub_cycle_end
    this.scrubCmdCount = meta.scrub_cmd_count
    this.scrubPageCount = meta.scrub_page_count
    this.scrubTimer = null
    this.scrubDue = false

    this.repair = utilr.normalizeRepairOptions(this.opts)
    const paths = databasePaths(host.databasePath)
    this.repairDb1 = new RepairDb1(paths.db1)
    this.db1Scrubber = this.scrub
      ? new Db1Scrubber(paths.db1, {
        id: this.id,
        pubKeys: this.pubKeys,
        quorum: this.quorum,
        clusterId: this.clusterId,
        expectedGeneration: this.host.store.generation,
        allowNullDigest: this.allowNullDigest,
      })
      : null
    this.db1ScrubTimer = null
    this._db1ScrubRunning = false
    this._db1ScrubCmdCount = 0n

    this.donor = null // Leader repair coordination state
    this.localRepair = null // Survivor pinned snapshot & signed report state
    this.lastLocalReport = null // Cached last completed RepairReport for repair_nominee verification
    this.pendingPin = null // Set during onApplyControl, pinned synchronously in afterCommit()
    this.retiredAttempts = new util.BoundedSet(1_024)
    this.completedBlankRepairs = new Set() // C-3: Verified blank-disk repairs completed in current view
    this._completedBlankView = this.view
    this.pendingRepairStalls = new Map() // P-3: target -> { attempt, view, since } escalated repair requests
    this._retiredEscalationsInView = new Map() // I-02: target -> { attempts: Set<string>, stalledSince }
    this._repairEscalateBackoff = new Map() // F-06: per-target exponential backoff against repair escalation thrashing
    this.reportRetryTimer = null
  }

  start() {
    if (this.repairState === Err.REPAIR_NONE && Number.isInteger(this.host.initialPageCount)) {
      this._cacheScrubPageCount(this.host.initialPageCount)
    }
    super.start()
    this._restartDb1ScrubTimer()
  }

  stop() {
    this.executor.cancel(this.scrubTimer)
    this.executor.cancel(this.db1ScrubTimer)
    this.executor.cancel(this.reportRetryTimer)
    this.scrubTimer = null
    this.db1ScrubTimer = null
    this.reportRetryTimer = null
    this._db1ScrubRunning = false
    if (this.donor?.timer) { this.executor.cancel(this.donor.timer) }
    if (this.localRepair?.timer) { this.executor.cancel(this.localRepair.timer) }
    this.db1Scrubber?.close()
    this.repairDb1.close()
    if (this.localRepair) { this.host.releaseRepairDb2?.(this.localRepair.session) }
    this.donor = null
    this.localRepair = null
    this.pendingPin = null
    this.completedBlankRepairs.clear()
    this.pendingRepairStalls.clear()
    this._retiredEscalationsInView.clear()
    this._repairEscalateBackoff.clear()
    super.stop()
  }

  drain(clientId) {
    this.executor.cancel(this.scrubTimer)
    this.executor.cancel(this.db1ScrubTimer)
    this.scrubTimer = null
    this.db1ScrubTimer = null
    this.scrubDue = false
    super.drain(clientId)
  }

  applyBlocked() {
    return this.localRepair?.blocked === true
  }

  isRepairSessionActive() {
    return this.donor !== null || this.localRepair !== null
  }

  canVoluntaryViewAdvance() {
    return !this.isRepairSessionActive()
  }

  _cacheScrubPageCount(pageCount) {
    if (!Number.isInteger(pageCount) || pageCount < 1) { return }
    this.updateMeta({ scrub_page_count: pageCount }, 'cache scrub page count')
    this.scrubPageCount = pageCount
  }

  _restartScrubTimer() {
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

  // Option 1: Local, non-consensus DB1 scrubber paced to finish 1 full DB1 sweep per DB2 scrub cycle,
  // reusing scrubPages / scrubIntervalMs / scrubIntervalCmd with zero additional user configs!
  _restartDb1ScrubTimer() {
    this.executor.cancel(this.db1ScrubTimer)
    this.db1ScrubTimer = null
    if (!this.stopped && !this.fatalError && !this.draining && this.repairState === Err.REPAIR_NONE &&
        this.scrub && this.db1Scrubber && this.scrub.intervalMs !== null) {
      this.db1ScrubTimer = this.executor.after(this.scrub.intervalMs, () => {
        this.db1ScrubTimer = null
        this._scheduleDb1ScrubStep()
      })
    }
  }

  _scheduleDb1ScrubStep() {
    if (this.stopped || this.fatalError || this.draining || this.repairState !== Err.REPAIR_NONE ||
        !this.scrub || !this.db1Scrubber || this._db1ScrubRunning) {
      return
    }
    const db2Pages = Math.max(1, this.scrubPageCount || this.host.applyPageCount?.() || 1)
    const db2Steps = Math.max(1, Math.ceil(db2Pages / this.scrub.pages))
    const db1RowCount = (this.commitSeq >= 0n && this.log.begin >= 0n && this.commitSeq >= this.log.begin)
      ? Number(this.commitSeq - this.log.begin + 1n)
      : 0
    const maxRows = Math.max(1, Math.min(this.opts.rpcMax, Math.ceil(db1RowCount / db2Steps)))
    const pageSize = this.host.applyPageSize?.() ?? 4096
    const maxBytes = Math.min(this.opts.rpcMaxBytes, Math.max(256 * 1024, this.scrub.pages * pageSize))

    this._db1ScrubCmdCount = 0n
    this._db1ScrubRunning = true
    const scrubber = this.db1Scrubber
    this.host.runAsync(async () => {
      if (this.stopped || this.fatalError || scrubber.closed) { return }
      try {
        const result = scrubber.step({ maxRows, maxBytes })
        this.host.enqueueInternal({ type: 'db1_scrub_done', error: null, result })
      } catch (err) {
        const wrapped = Err.wrapError(err)
        this.host.enqueueInternal({
          type: 'db1_scrub_done',
          error: wrapped,
          corrupt: Err.isCorruptionError(wrapped),
        })
      }
    })
  }

  _recordRepairEscalateBackoff(target, view) {
    if (typeof target !== 'string' || !this.pubKeys.has(target)) { return }
    const prev = this._repairEscalateBackoff.get(target)
    if (prev && prev.lastView === view) { return }
    const base = this.opts.viewTimeout * 8
    const maxBackoff = Math.max(base, Math.min(60_000, this.opts.viewTimeout * 40))
    const count = (prev && this.now < prev.nextAllowedMs + maxBackoff) ? (prev.count + 1) : 1
    const delay = Math.min(maxBackoff, base * (2 ** Math.min(count - 1, 6)))
    this._repairEscalateBackoff.set(target, { count, nextAllowedMs: this.now + delay, lastView: view })
  }

  _isRepairEscalateBackedOff(target) {
    const entry = this._repairEscalateBackoff.get(target)
    return Boolean(entry && this.now < entry.nextAllowedMs)
  }

  hasStalledClientWork() {
    if (super.hasStalledClientWork()) { return true }
    if (this.state !== REPLICA) { return false }
    // P-3 Option A + F-06: Suppress heartbeat resets if leader stalls an escalated repair_request,
    // ignores a survivor's RepairReport, or stalls repair_status past viewTimeout — gated by per-target
    // exponential backoff so 1 faulty host cannot thrash honest sticky leaders every 3 s!
    const timeout = this.opts.viewTimeout
    for (const [target, info] of this._retiredEscalationsInView.entries()) {
      if (info.stalledSince !== null && this.now - info.stalledSince >= timeout &&
          !this._isRepairEscalateBackedOff(target)) {
        return true
      }
    }
    if (this.localRepair === null) {
      for (const [target, req] of this.pendingRepairStalls.entries()) {
        if (req.view === this.view && this.now - req.since >= timeout &&
            !this._isRepairEscalateBackedOff(target)) {
          return true
        }
      }
    } else if (this.localRepair.session.view === this.view) {
      // S-11: Give reportRetryTimer enough room for retries before declaring leader stalled on report_ack.
      const reportAckGrace = Math.max(timeout * 2, this.opts.retryMs * 8)
      if (this.localRepair.report !== null && !this.localRepair.reportAcked &&
          this.localRepair.reportReadyAt !== null && this.now - this.localRepair.reportReadyAt >= reportAckGrace) {
        return true
      }
      if (this.localRepair.statusStalled &&
          !this._isRepairEscalateBackedOff(this.localRepair.session.target)) {
        return true
      }
    }
    return false
  }

  onLeaderChanged() {
    // F-06: Record per-target backoff whenever a stalled escalation triggered view change/rotation.
    const timeout = this.opts.viewTimeout
    for (const [target, req] of this.pendingRepairStalls.entries()) {
      if (this.now - req.since >= timeout && !this._isRepairEscalateBackedOff(target)) {
        this._recordRepairEscalateBackoff(target, req.view)
      }
    }
    for (const [target, info] of this._retiredEscalationsInView.entries()) {
      if (info.stalledSince !== null && this.now - info.stalledSince >= timeout &&
          !this._isRepairEscalateBackedOff(target)) {
        this._recordRepairEscalateBackoff(target, info.view)
      }
    }
    if (this.localRepair?.statusStalled && !this._isRepairEscalateBackedOff(this.localRepair.session.target)) {
      this._recordRepairEscalateBackoff(this.localRepair.session.target, this.localRepair.session.view)
    }
    if (this.donor && (this.state !== LEADER || this.donor.session.view !== this.view)) {
      this._endDonorSession(false)
    }
    if (this.localRepair && (this.localRepair.session.view !== this.view ||
        this.leader !== this.localRepair.session.leader)) {
      this._releaseLocal(this.localRepair.session)
    }
    if (this._completedBlankView !== this.view) {
      this.completedBlankRepairs.clear()
      this._completedBlankView = this.view
    }
    this.pendingRepairStalls.clear()
    this._retiredEscalationsInView.clear()
    // H-3: Arm scrub timer cleanly instead of forcing immediate scrub on every boot/view change.
    this._restartScrubTimer()
    super.onLeaderChanged()
  }

  isValidScrubProposal(msg, scrub, isLockedReproposal) {
    if (this.scrub === null) {
      this.warn(failed(`propose from ${msg.from} contains scrub CMD while scrubbing is disabled`, Err.RPC_ILLEGAL))
      return false
    }
    if (scrub.count < 1 || scrub.count > this.scrub.pages || scrub.start < 1 ||
        scrub.cycleEnd < scrub.start || scrub.cycleEnd > 0xfffffffe ||
        scrub.start + scrub.count - 1 > scrub.cycleEnd) {
      this.warn(failed(`propose from ${msg.from} contains out-of-bounds scrub range`, Err.RPC_ILLEGAL))
      return false
    }
    if (isLockedReproposal) { return true }
    // H-3: Avoid false RPC_ILLEGAL warning when async Apply(commitSeq) hasn't finished yet;
    // leader retries on retryMs once appliedSeq === commitSeq.
    if (this.appliedSeq < this.commitSeq) { return false }
    const expectedCycleEnd = this.scrubCycleEnd || (this.host.applyPageCount?.() || this.scrubPageCount)
    if (expectedCycleEnd < this.scrubNextPage) { return false }
    const expectedCount = Math.min(this.scrub.pages, expectedCycleEnd - this.scrubNextPage + 1)
    if (scrub.start !== this.scrubNextPage ||
        scrub.cycleEnd !== expectedCycleEnd ||
        scrub.count !== expectedCount) {
      this.warn(failed(
        `propose from ${msg.from} scrub range (${scrub.start}, ${scrub.count}, ${scrub.cycleEnd}) does not match expected (${this.scrubNextPage}, ${expectedCount}, ${expectedCycleEnd})`,
        Err.RPC_ILLEGAL,
      ))
      return false
    }
    return true
  }

  isValidControlEntry(msg, entry, isLockedReproposal) {
    if (entry.type !== 'repair_begin') {
      this.warn(failed(`unknown control entry '${entry.type}' in propose from ${msg.from}`, Err.RPC_ILLEGAL))
      return false
    }
    if (!utilr.isValidRepairBegin(entry, this.nodes, msg.entryView, this.pubKeys, this.repair.repairPages)) {
      this.warn(failed(`invalid or unauthorized repair_begin in propose from ${msg.from}`, Err.RPC_ILLEGAL))
      return false
    }
    // S-04: Reject active-duplicate and already-retired RepairBegin replays (except locked reproposals).
    if (!isLockedReproposal) {
      const key = utilr.attemptKey(entry.session)
      if (this.retiredAttempts.has(key) ||
          (this.localRepair && utilr.sameAttempt(this.localRepair.session, entry.session))) {
        this.warn(failed(`duplicate or retired repair_begin attempt from ${msg.from}`, Err.RPC_ILLEGAL))
        return false
      }
    }
    return true
  }

  nextControlEntryToPropose() {
    if (this.donor?.phase === PHASE_DRAINING) {
      this._lastControlWasScrub = false
      this.donor.phase = PHASE_COMMITTING
      return wire.encodePayload({
        type: 'repair_begin',
        session: this.donor.session,
        repairPages: this.donor.pages,
        requestSig: this.donor.requestSig,
      })
    }
    if (this.donor?.phase === PHASE_COMMITTING) { return null }

    if (!this.draining && this.scrub && (this.scrubDue ||
        (this.scrub.intervalCmd !== null && this.scrubCmdCount >= this.scrub.intervalCmd))) {
      const cycleEnd = this.scrubCycleEnd || this.host.applyPageCount?.() || this.scrubPageCount
      const start = this.scrubNextPage
      if (cycleEnd < start) {
        this.fatal(failed('scrub progress is corrupt', Err.MONSTER_CORRUPT))
        return null
      }
      this._lastControlWasScrub = true
      this.scrubDue = false
      return encodeCmdEntry([], {
        scrub: { start, count: Math.min(this.scrub.pages, cycleEnd - start + 1), cycleEnd },
      })
    }
    return null
  }

  onControlProposeRejected() {
    if (this.donor?.phase === PHASE_COMMITTING) {
      this.donor.phase = PHASE_DRAINING
      return
    }
    if (this._lastControlWasScrub) {
      this._lastControlWasScrub = false
      this.scrubDue = true
    }
  }

  onCommandSynced(_row, cmd, _syncQc) {
    if (cmd.scrub) {
      if (cmd.outcomes && cmd.outcomes[0]?.[0] === 0 &&
          Number.isInteger(cmd.outcomes[0][1]?.pageCount)) {
        this._cacheScrubPageCount(cmd.outcomes[0][1].pageCount)
      }
      const next = cmd.scrub.start + cmd.scrub.count
      this.scrubNextPage = next > cmd.scrub.cycleEnd ? 1 : next
      this.scrubCycleEnd = next > cmd.scrub.cycleEnd ? 0 : cmd.scrub.cycleEnd
      this.scrubCmdCount = 0n
      this.updateMeta({
        scrub_next_page: this.scrubNextPage,
        scrub_cycle_end: this.scrubCycleEnd,
        scrub_cmd_count: this.scrubCmdCount,
      }, 'advance scrub progress')
      this._restartScrubTimer()
    } else {
      this.scrubCmdCount++
      this.updateMeta({ scrub_cmd_count: this.scrubCmdCount }, 'increment scrub_cmd_count')
      if (this.scrub && this.scrub.intervalCmd !== null) {
        this._db1ScrubCmdCount++
        if (this._db1ScrubCmdCount >= this.scrub.intervalCmd) {
          this._db1ScrubCmdCount = 0n
          this._scheduleDb1ScrubStep()
        }
      }
    }
  }

  // --- RepairBegin Control Entry Execution ---
  onPreparedControl(row, entry, prepareQc) {
    if (entry.type !== 'repair_begin') {
      this.fatal(failed(`unknown control entry ${entry.type}`, Err.MONSTER_CORRUPT))
      return
    }
    if (!utilr.isValidRepairBegin(entry, this.nodes, row.entryView, this.pubKeys)) {
      this.fatal(failed('repair_begin entry is corrupt', Err.MONSTER_CORRUPT))
      return
    }
    this.submitSyncVote(prepareQc.view, row.seq, row.entryHash, util.ZERO_HASH)
  }

  onApplyControl(row, entry, syncQc) {
    if (entry.type !== 'repair_begin') { return false }
    if (!utilr.isValidRepairBegin(entry, this.nodes, row.entryView, this.pubKeys)) {
      this.fatal(failed('repair_begin entry is corrupt', Err.MONSTER_CORRUPT))
      return true
    }
    if (row.seq === 0n || this.receiptSeq < 0n) {
      this.fatal(failed('repair boundary precedes genesis setup', Err.MONSTER_CORRUPT))
      return true
    }
    if (this.pendingCommand !== null || this.pendingCommit !== null) {
      this.fatal(failed('repair boundary while CMD is pending', Err.MONSTER_CORRUPT))
      return true
    }

    this._advanceApplied(row.seq, row.entryHash)
    const session = { ...entry.session, seq: row.seq, hash: Buffer.from(row.entryHash) }
    // B6: Clear stale multi-target pendingRepairStalls whenever a RepairBegin commits.
    this.pendingRepairStalls.clear()

    if (session.target === this.id || session.view !== this.view ||
        session.leader !== this.leader || this.retiredAttempts.has(utilr.attemptKey(session))) {
      this.executor.enqueue(() => this.applyNextReady())
      return true
    }

    if (this.localRepair) {
      this._releaseLocal(this.localRepair.session)
    }

    const meta = this.store.loadMeta()
    const receipt = {
      seq: this.receiptSeq,
      entryHash: Buffer.from(this.receiptEntryHash),
      localDigest: meta.applied_local_digest ? Buffer.from(meta.applied_local_digest) : util.ZERO_HASH,
    }
    // Exclude scrubMeta.pageCount (restart-dependent); canonical pageCount comes from db2Info.
    const scrubMeta = {
      nextPage: this.scrubNextPage,
      cycleEnd: this.scrubCycleEnd,
      cmdCount: this.scrubCmdCount,
    }
    const local = {
      session,
      pages: entry.repairPages,
      receipt,
      scrubMeta,
      boundarySyncQc: syncQc,
      blocked: true,
      report: null,
      reportReadyAt: null,
      reportCids: new Set(),
      reportAcked: false,
      reportAckedAt: null,
      statusStalled: false,
      timer: null,
    }
    this.localRepair = local
    this.pendingPin = local

    if (session.leader !== this.id) {
      local.timer = this.executor.after(this.repair.repairTimeout, () => {
        if (this.localRepair === local) { this._releaseLocal(local.session) }
      })
    }

    if (this.donor && utilr.sameAttempt(this.donor.session, session)) {
      this.donor.session = session
      this.donor.phase = PHASE_VOTING
      this.donor.boundary = { seq: row.seq, hash: Buffer.from(row.entryHash), receipt }
      this.donor.boundarySyncQc = syncQc
    }
    return true
  }

  // Runs synchronously in MonsterNode right after DB1 COMMIT of RepairBegin (zero race window!).
  // Pins DB1 locally and dispatches ordered repair_pin_db2 to MonsterApply BEFORE unblocking seq + 1!
  afterCommit() {
    const local = this.pendingPin
    if (!local) { return }
    this.pendingPin = null
    if (this.localRepair !== local || this.stopped || this.fatalError) { return }

    const gen = this.host.store.generation
    try {
      this.repairDb1.pin(local.session, gen)
    } catch (err) {
      const wrapped = Err.wrapError(err)
      this.repairDb1.close()
      local.blocked = false
      if (wrapped.code === Err.GENERATION_DIFF) {
        this.host.onFatal(wrapped)
        return
      }
      this.host.enqueueInternal({
        type: 'repair_pin_failed',
        session: local.session,
        error: wrapped,
        corrupt: Err.isCorruptionError(wrapped),
      })
      return
    }

    // Dispatch ordered repair_pin_db2 to MonsterApply (pins synchronously in FIFO queue BEFORE any
    // subsequent apply_exec(boundary.seq + 1), then hashes DB2 asynchronously in background!).
    this.host.pinRepairDb2(local.session, local.receipt, local.pages, gen, local.scrubMeta)
    local.blocked = false
    this.host.enqueueInternal({ type: 'repair_pinned_local', session: local.session })
  }

  onInternalInput(input) {
    if (this.stopped || this.fatalError) { return }
    if (input.type === 'db1_scrub_done') {
      this._db1ScrubRunning = false
      if (input.error) {
        if (input.error.code === Err.GENERATION_DIFF) {
          this.fatal(input.error)
          return
        }
        if (input.corrupt) {
          try { this._persistRepairState(Err.REPAIR_CORRUPT) } catch {}
          this.fatal(Err.wrapError(input.error, Err.REPAIR_CORRUPT))
          return
        }
        const sqlitePrimary = Number.isSafeInteger(input.error.sqlCode) ? (input.error.sqlCode & 0xff) : null
        if (input.error.code === Err.SQLITE_ERROR && (sqlitePrimary === 5 || sqlitePrimary === 6)) {
          this.warn(input.error)
          this._restartDb1ScrubTimer()
          return
        }
        this.fatal(input.error)
        return
      }
      this._restartDb1ScrubTimer()
      return
    }
    if (input.type === 'repair_pinned_local') {
      this.applyNextReady()
      if (this.state === LEADER) { this.pumpLeader() }
      return
    }
    if (input.type === 'repair_pin_failed') {
      if (input.corrupt) {
        // C-7: Persist REPAIR_CORRUPT best-effort when DB2 pin/inventory hits corruption so restarts force repair.
        try { this._persistRepairState(Err.REPAIR_CORRUPT) } catch {}
        this.fatal(Err.wrapError(input.error, Err.REPAIR_CORRUPT))
        return
      }
      if (this.localRepair && utilr.sameSession(this.localRepair.session, input.session)) {
        this.warn(input.error)
        this._releaseLocal(input.session)
      }
      this.applyNextReady()
      return
    }
    if (input.type === 'repair_inventory_ready') {
      const local = this.localRepair
      if (!local || !utilr.sameSession(local.session, input.session)) { return }
      const sig = C.signRepairReport(
        local.session,
        input.receipt,
        input.scrubMeta,
        input.db2Info,
        input.db2GroupHashes,
        this.secretKey,
        this.clusterId,
      )
      const signedReport = {
        from: this.id,
        receipt: input.receipt,
        scrubMeta: input.scrubMeta,
        db2Info: input.db2Info,
        db2GroupHashes: input.db2GroupHashes,
        sig,
      }
      local.report = signedReport
      local.reportReadyAt = this.now

      if (local.session.leader === this.id) {
        this._recordSignedReport(signedReport)
      } else {
        this._sendSignedReportToLeader(local)
      }
      return
    }
    if (input.type === 'repair_read_db2_done') {
      if (input.error) {
        const wrapped = Err.wrapError(input.error)
        this._repairErr(input.from, input.cid, wrapped)
        if (input.corrupt || Err.isCorruptionError(wrapped)) {
          try { this._persistRepairState(Err.REPAIR_CORRUPT) } catch {}
          this.fatal(Err.wrapError(wrapped, Err.REPAIR_CORRUPT))
        } else if (wrapped.code === Err.GENERATION_DIFF) {
          this.fatal(wrapped)
        }
        return
      }
      this.send(input.from, {
        type: 'repair_ack', cid: input.cid, session: input.session, pages: input.pages,
      })
    }
  }

  _sendSignedReportToLeader(local) {
    const transmit = () => {
      if (this.stopped || this.localRepair !== local ||
          this.view !== local.session.view || this.leader !== local.session.leader) {
        return
      }
      const cid = this.nextRpcCid()
      local.reportCids.add(cid)
      if (local.reportCids.size > 32) {
        const oldest = local.reportCids.values().next().value
        local.reportCids.delete(oldest)
      }
      this.send(local.session.leader, {
        type: 'repair_report',
        cid,
        session: local.session,
        report: local.report,
      })
    }
    transmit()
    this.executor.cancel(this.reportRetryTimer)
    // P-6 + S-11: Exponential backoff capped at bulkTimeout with initial delay bounded below viewTimeout/4
    // so transient drops retry multiple times before reportAckGrace triggers view rotation.
    let delay = Math.min(this.opts.retryMs * 4, Math.max(10, Math.floor(this.opts.viewTimeout / 4)))
    const maxDelay = Math.max(delay, Math.min(this.opts.rpcTimeout * 20, this.repair.repairTimeout))
    const schedule = () => {
      this.reportRetryTimer = this.executor.after(delay, () => {
        this.reportRetryTimer = null
        if (this.stopped || this.localRepair !== local || local.reportAcked) { return }
        transmit()
        delay = Math.min(delay * 2, maxDelay)
        schedule()
      })
    }
    schedule()
  }

  _recordSignedReport(signedReport) {
    const donor = this.donor
    if (!donor || !donor.session.hash) { return }
    if (signedReport.from === donor.session.target) { return }
    if (donor.reports.has(signedReport.from)) { return }
    const pk = this.pubKeys.get(signedReport.from)
    if (!pk) { return }
    if (!C.verifyRepairReport(
      donor.session,
      signedReport.receipt,
      signedReport.scrubMeta,
      signedReport.db2Info,
      signedReport.db2GroupHashes,
      signedReport.sig,
      pk,
      this.clusterId,
    )) {
      this.warn(failed(`invalid RepairReport signature from ${signedReport.from}`, Err.SIG_INVALID))
      return
    }
    donor.reports.set(signedReport.from, signedReport)
    this._evaluateManifest()
  }

  _reportMatchesVerified(r, verified) {
    return r.receipt.seq === verified.receipt.seq &&
      util.asBuffer(r.receipt.entryHash).equals(verified.receipt.entryHash) &&
      util.asBuffer(r.receipt.localDigest).equals(verified.receipt.localDigest) &&
      r.scrubMeta.nextPage === verified.scrubMeta.nextPage &&
      r.scrubMeta.cycleEnd === verified.scrubMeta.cycleEnd &&
      r.scrubMeta.cmdCount === verified.scrubMeta.cmdCount &&
      r.db2Info.pageCount === verified.db2.pageCount &&
      r.db2Info.pageSize === verified.db2.pageSize &&
      r.db2Info.autoVacuum === verified.db2.autoVacuum &&
      util.asBuffer(r.db2GroupHashes).equals(verified.db2.hashes)
  }

  _notifyDissenter(donor, peerId) {
    const proof = {
      type: 'repair_nominee',
      session: donor.session,
      boundarySyncQc: donor.boundarySyncQc,
      manifestQc: donor.manifestQc,
    }
    if (peerId === this.id) {
      this._handleRepairNominee(proof)
    } else {
      this.send(peerId, proof)
    }
  }

  _evaluateManifest() {
    const donor = this.donor
    if (!donor || !donor.boundarySyncQc) { return }
    const manifestQc = C.buildRepairManifestQc(
      [...donor.reports.values()],
      donor.session,
      this.pubKeys,
      this.quorum,
    )
    if (!manifestQc) { return }
    const verified = C.verifyRepairManifestQc(
      manifestQc,
      donor.session,
      donor.boundarySyncQc,
      this.pubKeys,
      this.quorum,
    )
    if (!verified) { return }
    donor.manifestQc = manifestQc
    donor.verified = verified
    donor.phase = PHASE_READY

    // C-1: Record EVERY dissenting survivor now, but defer sending repair_nominee until
    // _endDonorSession(true) AFTER repair_installed confirms the target finished installing!
    // Fencing a dissenter (especially the leader!) mid-repair would drop cluster quorum.
    for (const [id, r] of donor.reports) {
      if (!this._reportMatchesVerified(r, verified)) {
        donor.dissenters.add(id)
      }
    }
  }

  _releaseLocal(session, advanceView = null) {
    this.retiredAttempts.add(utilr.attemptKey(session))
    this.repairDb1.release(session)
    this.host.releaseRepairDb2?.(session)
    if (this.localRepair && utilr.sameAttempt(this.localRepair.session, session)) {
      if (advanceView === null && session.view === this.view &&
          typeof session.target === 'string' && typeof session.attempt === 'string') {
        let info = this._retiredEscalationsInView.get(session.target)
        if (!info || info.view !== this.view) {
          info = { view: this.view, attempts: new Set(), stalledSince: null }
          this._retiredEscalationsInView.set(session.target, info)
        }
        info.attempts.add(session.attempt)
      }
      if (this.localRepair.report) {
        this.lastLocalReport = { session: this.localRepair.session, report: this.localRepair.report }
      }
      this.executor.cancel(this.localRepair.timer)
      this.executor.cancel(this.reportRetryTimer)
      this.reportRetryTimer = null
      this.localRepair.blocked = false
      this.localRepair = null
      // B6: Clear stale pendingRepairStalls on release so waiting targets get a fresh window in this view.
      this.pendingRepairStalls.clear()
    }
  }

  _endDonorSession(installed, advanceView = null) {
    const donor = this.donor
    if (!donor) { return }
    this.donor = null
    this.executor.cancel(donor.timer)
    if (installed) {
      this._repairEscalateBackoff.delete(donor.session.target)
    }
    if (installed && advanceView !== null && this.state === LEADER && donor.session.view === this.view) {
      this._completedBlankView = this.view
      this.completedBlankRepairs.add(utilr.attemptKey(donor.session))
    }
    this.broadcast({
      type: 'repair_release',
      cid: this.nextRpcCid(),
      session: donor.session,
      ...(advanceView !== null ? { advanceView } : {}),
    })
    this._releaseLocal(donor.session, advanceView)
    // P-1 / S-1 + C-2 Option A: Single-nominee chaining — nominate at most ONE dissenting survivor
    // per completed repair (preferring a non-leader dissenter first), and ONLY when >= quorum CURRENTLY
    // live survivors exist (never counting stale donor.reports.keys() that may have crashed mid-repair).
    let nominee = null
    if (installed && donor.manifestQc && donor.dissenters.size > 0) {
      const aliveSurvivors = new Set(this.replicas.filter((id) => id !== donor.session.target))
      if (this.id !== donor.session.target) { aliveSurvivors.add(this.id) }
      if (aliveSurvivors.size >= this.quorum) {
        const remoteDissenters = [...donor.dissenters]
          .filter((id) => id !== this.id && aliveSurvivors.has(id))
          .sort()
        nominee = remoteDissenters.length > 0
          ? remoteDissenters[0]
          : (donor.dissenters.has(this.id) ? this.id : null)
      }
    }
    if (nominee !== null && nominee !== this.id) {
      this._notifyDissenter(donor, nominee)
    }
    if (advanceView !== null && !this.stopped && !this.fatalError) {
      this.triggerVoluntaryViewAdvance(advanceView)
    }
    if (nominee === this.id && !this.stopped && !this.fatalError) {
      this._notifyDissenter(donor, this.id)
    }
  }

  // --- Repair Network RPC Dispatch ---
  onRepairMessage(msg) {
    switch (msg.type) {
      case 'repair_discover': return this._onRepairDiscover(msg)
      case 'repair_request': return this._onRepairRequest(msg)
      case 'repair_forward': return this._onRepairForward(msg)
      case 'repair_report': return this._onRepairReport(msg)
      case 'repair_report_ack': return this._onRepairReportAck(msg)
      case 'repair_status': return this._onRepairStatus(msg)
      case 'repair_read_db1_log': return this._onRepairReadDb1Log(msg)
      case 'repair_read_db2': return this._onRepairReadDb2(msg)
      case 'repair_installed': return this._onRepairInstalled(msg)
      case 'repair_cancel': return this._onRepairCancel(msg)
      case 'repair_release': return this._onRepairRelease(msg)
      case 'repair_nominee': return this._onRepairNominee(msg)
      case 'repair_ack':
      case 'repair_err':
        return // Benign late repair reply after RepairTarget/RepairInstalled closed.
      default:
        this.warn(failed(`unknown message type '${msg.type}' from ${msg.from}`, Err.RPC_ILLEGAL))
        return
    }
  }

  _repairErr(to, cid, err) {
    this.send(to, {
      type: 'repair_err',
      cid,
      error: wire.errorToWire(err, false),
    })
  }

  _onRepairDiscover(msg) {
    if (!util.isCid(msg.cid)) {
      this.warn(failed(`repair_discover from ${msg.from} cid is illegal`, Err.RPC_ILLEGAL))
      return
    }
    this.send(msg.from, {
      type: 'repair_ack',
      cid: msg.cid,
      view: this.view,
      leader: this.leader,
      commitSeq: this.commitSeq,
      commitQc: this.commitQc,
      timeoutQc: this.lastTimeoutQc,
    })
  }

  _onRepairRequest(msg) {
    if (!util.isCid(msg.cid)) {
      this.warn(failed(`repair_request from ${msg.from} cid is illegal`, Err.RPC_ILLEGAL))
      return
    }
    const pk = this.pubKeys.get(msg.from)
    if (!C.verifyRepairRequest(msg.view, msg.attempt, msg.repairPages, msg.sig, pk, this.clusterId)) {
      this._repairErr(msg.from, msg.cid, failed('invalid repair_request signature', Err.SIG_INVALID))
      return
    }
    if (this.repair.repairPages === 0 || msg.repairPages !== this.repair.repairPages) {
      this._repairErr(msg.from, msg.cid, failed('online repair disabled or repairPages mismatch', Err.REPAIR_FAILED))
      return
    }
    if (this.state !== LEADER) {
      // P-3 Option A + P-4: If target escalates a verified repair_request to replicas, forward it to leader(view)
      // and track stall progress without falsely aborting multi-GiB DB2 inventory scans or exiling lagging replicas.
      if (msg.escalate === true && this.state === REPLICA && msg.view === this.view &&
          this.leader !== null && msg.from !== this.leader) {
        const candidate = { target: msg.from, attempt: msg.attempt, leader: this.leader, view: this.view }
        const key = utilr.attemptKey(candidate)
        if (this.retiredAttempts.has(key)) {
          // I-02 Option A: Notify target that this attempt was already retired in this.view so target
          // can rotate attempt after >= b+1 confirmations, and detect repeat retirements by a sticky leader!
          this.send(msg.from, {
            type: 'repair_ack',
            cid: msg.cid,
            retired: true,
            view: this.view,
            attempt: msg.attempt,
          })
          const info = this._retiredEscalationsInView.get(msg.from)
          if (info && info.view === this.view && info.attempts.size >= 2 && info.stalledSince === null) {
            info.stalledSince = this.now
          }
          return
        }
        if (!this.retiredAttempts.has(key)) {
          const samePinnedAttempt = Boolean(this.localRepair && utilr.sameAttempt(this.localRepair.session, candidate))
          // S-01: Also match any escalated repair_request from the SAME pinned target in this view
          // (either statusError: true or a rotated attempt UUID after REPAIR_FAILED) so a faulty sticky
          // leader cannot deadlock pinned replicas until repairTimeout!
          const samePinnedTargetStall = Boolean(
            this.localRepair &&
            this.localRepair.session.target === msg.from &&
            this.localRepair.session.view === this.view &&
            (msg.statusError === true || !samePinnedAttempt),
          )
          if (samePinnedAttempt || samePinnedTargetStall) {
            const treatAsErr = msg.statusError === true || !samePinnedAttempt
            if ((msg.pendingStatus === true || treatAsErr) && this.localRepair.reportAcked &&
                this.localRepair.reportAckedAt !== null) {
              const db2Pages = this.scrubPageCount || this.host.applyPageCount?.() || 1
              const pageSize = this.host.applyPageSize?.() ?? 4096
              // B6: Match MODEL.md active-write floor (~55 MiB/s) conservatively at 32 MiB/s, capped at repairTimeout / 2.
              const scaledInventoryGrace = Math.floor((db2Pages * pageSize) / (32 * 1024 * 1024)) * 1_000
              const pendingGrace = Math.min(
                Math.floor(this.repair.repairTimeout / 2),
                Math.max(this.opts.viewTimeout * 2, scaledInventoryGrace),
              )
              const threshold = treatAsErr ? this.opts.viewTimeout * 2 : pendingGrace
              if (this.now - this.localRepair.reportAckedAt >= threshold) {
                this.localRepair.statusStalled = true
              } else if (!treatAsErr && this.localRepair.statusStalled) {
                this.localRepair.statusStalled = false
              }
            }
          } else if (this.localRepair === null && this.catchup === null && this.appliedSeq >= this.commitSeq) {
            // S-2: Key stall start `since` on (target, view) so rotating `attempt` UUIDs cannot reset the stall timer!
            const existing = this.pendingRepairStalls.get(msg.from)
            if (!existing || existing.view !== this.view) {
              this.pendingRepairStalls.set(msg.from, { attempt: msg.attempt, view: this.view, since: this.now })
            } else if (existing.attempt !== msg.attempt) {
              existing.attempt = msg.attempt
            }
            this.send(this.leader, {
              type: 'repair_forward',
              target: msg.from,
              view: msg.view,
              attempt: msg.attempt,
              repairPages: msg.repairPages,
              sig: Buffer.from(util.asBuffer(msg.sig)),
            })
          }
        }
        return
      }
      this._repairErr(msg.from, msg.cid, failed('node not leader', Err.NOT_LEADER))
      return
    }
    if (msg.view !== this.view) {
      this._repairErr(msg.from, msg.cid, failed('view differs', Err.VIEW_DIFF))
      return
    }
    if (this.draining) {
      this._repairErr(msg.from, msg.cid, failed('commands are draining', Err.DRAINING))
      return
    }
    if (this.commitView !== this.view || this.commitSeq < 0n || this.receiptSeq < 0n) {
      this._repairErr(msg.from, msg.cid, failed('leader not committed in view', Err.NOT_COMMIT))
      return
    }
    this._admitDonor(msg.from, msg.cid, msg.attempt, msg.repairPages, msg.sig)
  }

  _onRepairForward(msg) {
    if (typeof msg.target !== 'string' || !this.pubKeys.has(msg.target)) {
      this.warn(failed(`repair_forward from ${msg.from} has illegal target`, Err.RPC_ILLEGAL))
      return
    }
    const pk = this.pubKeys.get(msg.target)
    if (!C.verifyRepairRequest(msg.view, msg.attempt, msg.repairPages, msg.sig, pk, this.clusterId)) {
      this.warn(failed(`invalid target signature in repair_forward from ${msg.from}`, Err.SIG_INVALID))
      return
    }
    if (this.state !== LEADER || this.draining || msg.view !== this.view ||
        this.repair.repairPages === 0 || msg.repairPages !== this.repair.repairPages ||
        this.commitView !== this.view || this.commitSeq < 0n || this.receiptSeq < 0n) {
      return
    }
    const candidate = { target: msg.target, attempt: msg.attempt, leader: this.id, view: this.view }
    if (this.retiredAttempts.has(utilr.attemptKey(candidate)) || this.donor !== null) { return }
    this._admitDonor(msg.target, null, msg.attempt, msg.repairPages, msg.sig)
  }

  _admitDonor(target, cid, attempt, repairPages, sig) {
    if (target === this.id || !util.isAttempt(attempt)) {
      if (cid !== null) {
        this._repairErr(target, cid, failed('repair_request target or attempt is illegal', Err.RPC_ILLEGAL))
      }
      return
    }
    const candidate = { target, attempt, leader: this.id, view: this.view }
    if (this.retiredAttempts.has(utilr.attemptKey(candidate))) {
      // B4: Never re-admit a retired attempt (replicas reject retired RepairBegin until viewTimeout!).
      if (cid !== null) {
        this._repairErr(target, cid, failed('repair attempt already retired', Err.REPAIR_FAILED))
      }
      return
    }
    if (this.donor !== null) {
      if (utilr.sameAttempt(this.donor.session, candidate) && this.donor.pages === repairPages) {
        if (cid !== null) {
          this.send(target, {
            type: 'repair_ack', cid, accepted: true,
            attempt, leader: this.id, view: this.view,
          })
        }
        return
      }
      if (cid !== null) {
        this._repairErr(target, cid, failed('another repair session is active', Err.REPAIR_BUSY))
      }
      return
    }

    const timer = this.executor.after(this.repair.repairTimeout, () => {
      if (this.donor && utilr.sameAttempt(this.donor.session, candidate)) {
        this._endDonorSession(false)
      }
    })
    this.donor = {
      session: candidate,
      pages: repairPages,
      requestSig: Buffer.from(util.asBuffer(sig)),
      phase: PHASE_DRAINING,
      boundary: null,
      boundarySyncQc: null,
      reports: new Map(),
      manifestQc: null,
      verified: null,
      dissenters: new Set(),
      timer,
    }
    if (cid !== null) {
      this.send(target, {
        type: 'repair_ack', cid, accepted: true,
        attempt, leader: this.id, view: this.view,
      })
    }
    this.pumpLeader()
  }

  _onRepairReport(msg) {
    if (!util.isCid(msg.cid) || !msg.session || !msg.report) {
      this.warn(failed(`repair_report from ${msg.from} has illegal fields`, Err.RPC_ILLEGAL))
      return
    }
    if (this.state !== LEADER || !this.donor || !utilr.sameSession(this.donor.session, msg.session)) {
      this.send(msg.from, { type: 'repair_report_ack', cid: msg.cid, session: msg.session, stale: true })
      return
    }
    if (msg.report.from !== msg.from) {
      this.warn(failed(`repair_report from ${msg.from} spoofed sender ${msg.report.from}`, Err.RPC_ILLEGAL))
      return
    }
    this._recordSignedReport(msg.report)
    this.send(msg.from, { type: 'repair_report_ack', cid: msg.cid, session: msg.session, stale: false })
  }

  _onRepairReportAck(msg) {
    if (!util.isCid(msg.cid) || !msg.session || typeof msg.stale !== 'boolean') {
      this.warn(failed(`repair_report_ack from ${msg.from} has illegal fields`, Err.RPC_ILLEGAL))
      return
    }
    if (!this.localRepair || !utilr.sameSession(this.localRepair.session, msg.session)) { return }
    if (msg.from !== this.localRepair.session.leader || !this.localRepair.reportCids.has(msg.cid)) {
      this.warn(failed(`repair_report_ack from ${msg.from} failed sender or cid check`, Err.RPC_ILLEGAL))
      return
    }
    if (msg.stale) {
      this._releaseLocal(this.localRepair.session)
      return
    }
    this.localRepair.reportAcked = true
    this.localRepair.reportAckedAt = this.now
    this.executor.cancel(this.reportRetryTimer)
    this.reportRetryTimer = null
  }

  _onRepairStatus(msg) {
    if (!util.isCid(msg.cid) || !util.isView(msg.view) || !util.isAttempt(msg.attempt)) {
      this.warn(failed(`repair_status from ${msg.from} has illegal fields`, Err.RPC_ILLEGAL))
      return
    }
    if (this.state !== LEADER) {
      this._repairErr(msg.from, msg.cid, failed('node not leader', Err.NOT_LEADER))
      return
    }
    if (msg.view !== this.view) {
      this._repairErr(msg.from, msg.cid, failed('view differs', Err.VIEW_DIFF))
      return
    }
    const candidate = { target: msg.from, attempt: msg.attempt, leader: this.id, view: this.view }
    if (!this.donor || !utilr.sameAttempt(this.donor.session, candidate)) {
      this._repairErr(msg.from, msg.cid, failed('repair session not found', Err.REPAIR_FAILED))
      return
    }
    if (this.donor.phase !== PHASE_READY) {
      this.send(msg.from, { type: 'repair_ack', cid: msg.cid, pending: true })
      return
    }
    this.send(msg.from, {
      type: 'repair_ack',
      cid: msg.cid,
      pending: false,
      session: this.donor.session,
      boundary: this.donor.boundary,
      boundarySyncQc: this.donor.boundarySyncQc,
      manifestQc: this.donor.manifestQc,
    })
  }

  // Direct Target -> Survivor logical bft_log read (authenticated by signed raw RPC frame!)
  _onRepairReadDb1Log(msg) {
    if (!util.isCid(msg.cid) || !msg.session || !util.isNonNegSeq(msg.toSeq) ||
        !Number.isSafeInteger(msg.maxEntries) || msg.maxEntries < 1 ||
        !Number.isSafeInteger(msg.maxBytes) || msg.maxBytes < 1) {
      this.warn(failed(`repair_read_db1_log from ${msg.from} has illegal fields`, Err.RPC_ILLEGAL))
      return
    }
    const local = this.localRepair
    if (!local || !utilr.sameSession(local.session, msg.session)) {
      this._repairErr(msg.from, msg.cid, failed('DB1 snapshot not found', Err.REPAIR_FAILED))
      return
    }
    if (msg.from !== local.session.target) {
      this._repairErr(msg.from, msg.cid, failed('unauthorized repair_read_db1_log caller', Err.RPC_ILLEGAL))
      return
    }
    try {
      const maxEntries = Math.min(msg.maxEntries, this.opts.rpcMax)
      const maxBytes = Math.min(msg.maxBytes, this.opts.rpcMaxBytes)
      const { entries, done } = this.repairDb1.readLog(msg.session, msg.toSeq, maxEntries, maxBytes)
      this.send(msg.from, { type: 'repair_ack', cid: msg.cid, session: msg.session, entries, done })
    } catch (err) {
      const wrapped = Err.wrapError(err)
      this._repairErr(msg.from, msg.cid, wrapped)
      // M-6 + S-9: Fence corrupted donor immediately when its own DB1 bft_log fails verification!
      if (Err.isCorruptionError(wrapped)) {
        try { this._persistRepairState(Err.REPAIR_CORRUPT) } catch {}
        this.fatal(Err.wrapError(wrapped, Err.REPAIR_CORRUPT))
      }
    }
  }

  // Direct Target -> Agreeing Donor DB2 group read (delegated over localSend to MonsterApply!)
  _onRepairReadDb2(msg) {
    if (!util.isCid(msg.cid) || !msg.session || !Number.isSafeInteger(msg.group) || msg.group < 0) {
      this.warn(failed(`repair_read_db2 from ${msg.from} has illegal fields`, Err.RPC_ILLEGAL))
      return
    }
    const local = this.localRepair
    if (!local || !utilr.sameSession(local.session, msg.session)) {
      this._repairErr(msg.from, msg.cid, failed('DB2 snapshot not found', Err.REPAIR_FAILED))
      return
    }
    if (msg.from !== local.session.target) {
      this._repairErr(msg.from, msg.cid, failed('unauthorized repair_read_db2 caller', Err.RPC_ILLEGAL))
      return
    }
    this.host.readRepairDb2(msg.session, msg.group, msg.from, msg.cid)
  }

  _onRepairInstalled(msg) {
    if (!util.isCid(msg.cid) || !msg.session || typeof msg.session !== 'object') {
      this.warn(failed(`repair_installed from ${msg.from} has illegal fields`, Err.RPC_ILLEGAL))
      return
    }
    if (this.state !== LEADER || !this.donor || !utilr.sameSession(this.donor.session, msg.session)) {
      this.send(msg.from, { type: 'repair_ack', cid: msg.cid })
      // C-3 + P-2 + S-10: Allow view-advance retry even after leader transitioned into VIEW_CHANGE(view)
      // so a dropped repair_release({ advanceView }) broadcast is re-delivered on repair_installed retry!
      if (msg.blankDisk === true && this.id === util.leaderOf(this.nodes, msg.session.view) &&
          msg.from === msg.session.target &&
          util.isAttempt(msg.session.attempt) && util.isView(msg.session.view) &&
          msg.session.view === this.view &&
          this.completedBlankRepairs.has(utilr.attemptKey(msg.session))) {
        this.broadcast({
          type: 'repair_release',
          cid: this.nextRpcCid(),
          session: msg.session,
          advanceView: this.view,
        })
        this.triggerVoluntaryViewAdvance(this.view)
      }
      return
    }
    if (msg.from !== this.donor.session.target) {
      this._repairErr(msg.from, msg.cid, failed('unauthorized repair_installed caller', Err.RPC_ILLEGAL))
      return
    }
    const advanceView = msg.blankDisk === true ? this.donor.session.view : null
    this.send(msg.from, { type: 'repair_ack', cid: msg.cid })
    this._endDonorSession(true, advanceView)
  }

  _onRepairCancel(msg) {
    if (!msg.session) {
      this.warn(failed(`repair_cancel from ${msg.from} missing session`, Err.RPC_ILLEGAL))
      return
    }
    if (this.state !== LEADER || !this.donor || !utilr.sameAttempt(this.donor.session, msg.session)) {
      return
    }
    if (msg.from !== this.donor.session.target) {
      this.warn(failed(`unauthorized repair_cancel from ${msg.from}`, Err.RPC_ILLEGAL))
      return
    }
    this._endDonorSession(false)
  }

  _onRepairRelease(msg) {
    // S-14.7: Validate attempt session shape before inserting into retiredAttempts.
    if (!utilr.isAttemptSession(msg.session)) {
      this.warn(failed(`repair_release from ${msg.from} has illegal session`, Err.RPC_ILLEGAL))
      return
    }
    if (msg.from !== msg.session.leader) {
      this.warn(failed(`unauthorized repair_release from ${msg.from}`, Err.RPC_ILLEGAL))
      return
    }
    const advView = util.isView(msg.advanceView) ? msg.advanceView : null
    this._releaseLocal(msg.session, advView)
    // P-2 Option A: Coordinated voluntary view rotation v -> v + 1 after a blank-disk repair!
    if (util.isView(msg.advanceView) && msg.advanceView === this.view &&
        msg.from === util.leaderOf(this.nodes, this.view)) {
      if (typeof msg.session.target === 'string') {
        this._repairEscalateBackoff.delete(msg.session.target)
      }
      this.triggerVoluntaryViewAdvance(msg.advanceView)
    }
  }

  _onRepairNominee(msg) {
    if (!msg.session || !msg.boundarySyncQc || !msg.manifestQc) {
      this.warn(failed(`repair_nominee from ${msg.from} has illegal fields`, Err.RPC_ILLEGAL))
      return
    }
    this._handleRepairNominee(msg)
  }

  _handleRepairNominee(msg) {
    if (this.stopped || this.fatalError || this.repairState !== Err.REPAIR_NONE) { return }
    const verified = C.verifyRepairManifestQc(
      msg.manifestQc, msg.session, msg.boundarySyncQc, this.pubKeys, this.quorum,
    )
    if (!verified) {
      this.warn(failed('invalid RepairManifestQC in repair_nominee', Err.QC_INVALID))
      return
    }
    let myReport = null
    if (this.localRepair && utilr.sameSession(this.localRepair.session, msg.session) && this.localRepair.report) {
      myReport = this.localRepair.report
    } else if (this.lastLocalReport && utilr.sameSession(this.lastLocalReport.session, msg.session)) {
      myReport = this.lastLocalReport.report
    }
    if (!myReport) { return }
    // Only self-fence if our OWN locally computed RepairReport truly disagreed with >= b+1 survivors!
    if (this._reportMatchesVerified(myReport, verified)) { return }
    this._releaseLocal(msg.session)
    this._persistRepairState(Err.REPAIR_OUTSIDE)
    this.fatal(this.repairError(Err.REPAIR_OUTSIDE))
  }
}

export { RepairEngine }

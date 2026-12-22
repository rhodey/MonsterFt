import * as Err from './error.js'
import * as util from './util.js'
import * as wire from './wire.js'
import * as C from './crypto.js'
import { BftEngine, LEADER, REPLICA } from './bft.js'
import {
  EMPTY_PATCHSET_HASH,
  stripOutcomeStacks,
  isValidWireOutcomes,
} from './apply.js'

const failure = (message, code) => new Err.ErrorWithCode(message, code)

function encodeCmdEntry(items, extra = {}) {
  const payload = { type: 'cmd', items }
  if (extra.scrub !== undefined && extra.scrub !== null) { payload.scrub = extra.scrub }
  return wire.encodePayload(payload)
}

function decodeEntry(buf) {
  if (!buf || buf.length === 0) { return null }
  let entry
  try {
    entry = wire.decodePayload(util.asBuffer(buf))
  } catch (err) {
    throw Err.wrapError(err, Err.MONSTER_CORRUPT, 'log entry decode ')
  }
  if (!entry || typeof entry !== 'object' || typeof entry.type !== 'string') {
    throw failure('log entry payload is corrupt', Err.MONSTER_CORRUPT)
  }
  return entry
}

function validateCmdEntry(entry, _nodes) {
  if (!entry || entry.type !== 'cmd' || !Array.isArray(entry.items)) {
    throw failure('CMD entry is corrupt', Err.MONSTER_CORRUPT)
  }
  for (const item of entry.items) {
    if (!(item instanceof Uint8Array)) {
      throw failure('CMD item must be bytes', Err.MONSTER_CORRUPT)
    }
  }
  const hasScrub = entry.scrub !== undefined && entry.scrub !== null
  if (entry.repairComplete !== undefined && entry.repairComplete !== null) {
    throw failure('repairComplete CMD is unsupported', Err.MONSTER_CORRUPT)
  }
  if (hasScrub) {
    if (entry.items.length !== 0) { throw failure('scrub CMD must have no items', Err.MONSTER_CORRUPT) }
    if (!entry.scrub || typeof entry.scrub !== 'object' ||
        !Number.isSafeInteger(entry.scrub.start) || entry.scrub.start < 1 ||
        !Number.isSafeInteger(entry.scrub.count) || entry.scrub.count < 1 ||
        !Number.isSafeInteger(entry.scrub.cycleEnd) || entry.scrub.cycleEnd > 0xfffffffe ||
        entry.scrub.start + entry.scrub.count - 1 > entry.scrub.cycleEnd) {
      throw failure('scrub range is corrupt', Err.MONSTER_CORRUPT)
    }
  } else if (entry.items.length === 0) {
    throw failure('user CMD must have at least one item', Err.MONSTER_CORRUPT)
  }
}

function commandBytes(items, nodeCount = 10) {
  const overhead = Math.max(16_384, 4_096 + 512 * nodeCount)
  return items.reduce((total, item) => total + item.byteLength + 5, overhead)
}

// Layer 2: Deterministic SQLite CMD -> Apply (deferred DB2 COMMIT) -> SyncVote -> SyncQC,
// unforgeable NoQuorumProof, client forwarding with SyncQC verification, retention, drain.
class MonsterEngine extends BftEngine {
  constructor(host, opts = {}) {
    super(host, opts)
    this.allowNullDigest = false
    if (this.commitQc !== null && this.commitQc.localDigest === null) {
      throw failure('stored commit_qc missing localDigest', Err.LOG_CORRUPT)
    }
    if (this.highestSeenCommitQc !== null && this.highestSeenCommitQc.localDigest === null) {
      throw failure('stored highest_commit_qc missing localDigest', Err.LOG_CORRUPT)
    }

    const meta = this.store.loadMeta()
    // F-05: Enforce cross-table invariant applied_seq <= commit_seq on startup.
    if (meta.applied_seq > this.commitSeq) {
      throw failure('monsterft_meta applied_seq exceeds bft_state commit_seq', Err.MONSTER_CORRUPT)
    }
    this.appliedSeq = meta.applied_seq
    this.appliedEntryHash = meta.applied_entry_hash ? Buffer.from(meta.applied_entry_hash) : null
    this.receiptSeq = meta.receipt_seq
    this.receiptEntryHash = meta.receipt_entry_hash ? Buffer.from(meta.receipt_entry_hash) : null
    this.repairState = meta.repair_state
    this.keep = util.normalizeKeepOptions(this.opts)

    this.pendingCommand = null
    if (meta.pending_cmd_seq !== null) {
      const record = this.log.get(meta.pending_cmd_seq)
      if (!record) {
        throw failure('pending CMD entry is missing from bft_log', Err.MONSTER_CORRUPT)
      }
      const decoded = record.entry.length === 0 ? null : decodeEntry(record.entry)
      if (decoded !== null) { validateCmdEntry(decoded, this.nodes) }
      if (!util.isHash(meta.applied_local_digest)) {
        throw failure('pending CMD digest is missing', Err.MONSTER_CORRUPT)
      }
      this.pendingCommand = {
        seq: meta.pending_cmd_seq,
        entryView: record.entryView,
        entryHash: record.entryHash,
        localDigest: Buffer.from(meta.applied_local_digest),
        patchsetHash: meta.applied_patchset_hash ? Buffer.from(meta.applied_patchset_hash) : null,
        outcomes: null,
        scrub: decoded?.scrub ?? null,
        staged: false,
      }
    }

    this.pendingApply = null
    this.pendingCommit = null // Async DB2 COMMIT awaiting apply_commit_ack from MonsterApply
    this.commands = [] // leader queue: { to, clientId?, cid?, items, scrub?, replied }
    this.leaderRequest = null // { view, seq, request }
    this.forwarded = new Map() // cid -> { clientId, items, leader, view, submittedCommitSeq, timer, retryTimer }
    this._forwardDedup = new Map() // `${from}\0${cid}` -> { status: 'pending' | 'done', reply, bytes }
    this._forwardDedupBytes = 0 // S-12: total cached byte footprint in _forwardDedup
    this._maxForwardDedupBytes = this.opts.rpcMaxBytes // S-12: byte cap alongside entry count cap
    this._consumedForwardSeqs = new Set() // cmdSeqs already settled via forward_ack (prevents C-5 / S-5 replay)
    this._commitMeta = new Map() // seq -> { syncQc, disagree }
    this.draining = false
    this.drainRequests = []
    this.fatalError = null
    this.maxCommands = util.envPositiveInt('FT_MAX_COMMANDS', 1_024)
    this.maxRequests = util.envPositiveInt('FT_MAX_REQUESTS', 1_024)
    this._nextApplyCid = 1n
  }

  repairError(state = this.repairState) {
    if (state !== Err.REPAIR_NO_QUORUM && state !== Err.REPAIR_OUTSIDE &&
        state !== Err.REPAIR_NO_REPL && state !== Err.REPAIR_CORRUPT) {
      throw failure('repair state is illegal', Err.MONSTER_ILLEGAL)
    }
    return failure('repair required', state)
  }

  available() {
    if (this.fatalError) { throw this.fatalError }
    if (this.repairState !== Err.REPAIR_NONE) { throw this.repairError() }
    if (this.draining) { throw failure('commands are draining', Err.DRAINING) }
  }

  fatal(err) {
    if (this.fatalError) { return }
    const wrapped = Err.wrapError(err)
    this.fatalError = wrapped
    this.stop()
    this._rejectAllPending(wrapped)
    this.host.onFatal?.(wrapped)
  }

  stop() {
    this._rollbackStagedIfAny()
    for (const fwd of this.forwarded.values()) {
      this.executor.cancel(fwd.timer)
      this.executor.cancel(fwd.retryTimer)
    }
    this.forwarded.clear()
    this._forwardDedup.clear()
    super.stop()
  }

  _rollbackStagedIfAny() {
    if (this.pendingCommand?.staged) {
      this.host.rollbackApply?.()
      this.pendingCommand = null
    }
  }

  _rejectAllPending(err) {
    if (this.pendingCommit?.leaderRequest) {
      this._replyRequest(this.pendingCommit.leaderRequest.request, err)
      this.pendingCommit.leaderRequest = null
    }
    if (this.leaderRequest) {
      this._replyRequest(this.leaderRequest.request, err)
      this.leaderRequest = null
    }
    for (const req of this.commands.splice(0)) {
      this._replyRequest(req, err)
    }
    for (const fwd of this.forwarded.values()) {
      this.executor.cancel(fwd.timer)
      this.executor.cancel(fwd.retryTimer)
      this.host.clientReply(fwd.clientId, err, null)
    }
    this.forwarded.clear()
    this._forwardDedup.clear()
    for (const clientId of this.drainRequests.splice(0)) {
      this.host.clientReply(clientId, err, null)
    }
  }

  updateMeta(patch, context) {
    try {
      this.store.updateMeta(patch)
    } catch (err) {
      const code = err instanceof Err.ErrorWithCode ? err.code : Err.SQLITE_ERROR
      throw Err.wrapError(err, code, `DB1 ${context} `)
    }
  }

  _persistRepairState(state) {
    this._rollbackStagedIfAny()
    this.updateMeta({ repair_state: state, pending_cmd_seq: null }, 'write repair_state')
    this.repairState = state
    this.pendingCommand = null
  }

  _advanceApplied(seq, entryHash, receipt = null) {
    if (receipt !== null) {
      this.updateMeta({
        applied_seq: seq,
        applied_entry_hash: entryHash,
        receipt_seq: seq,
        receipt_entry_hash: entryHash,
        pending_cmd_seq: null,
        applied_local_digest: receipt.localDigest,
        applied_patchset_hash: receipt.patchsetHash ?? null,
      }, 'advance applied with receipt')
      this.receiptSeq = seq
      this.receiptEntryHash = Buffer.from(entryHash)
    } else {
      this.updateMeta({
        applied_seq: seq,
        applied_entry_hash: entryHash,
        pending_cmd_seq: null,
      }, 'advance applied')
    }
    this.appliedSeq = seq
    this.appliedEntryHash = Buffer.from(entryHash)
    this._pruneConsumedForwardSeqs()
  }

  _pruneConsumedForwardSeqs() {
    if (this._consumedForwardSeqs.size === 0) { return }
    // S-5: Never prune consumed cmdSeqs above our local commitSeq even when forwarded.size === 0,
    // otherwise a sequential identical append submitted while lagging could replay the same SyncQC!
    let minBase = this.commitSeq
    for (const fwd of this.forwarded.values()) {
      if (fwd.submittedCommitSeq < minBase) {
        minBase = fwd.submittedCommitSeq
      }
    }
    for (const consumed of this._consumedForwardSeqs) {
      if (consumed <= minBase) { this._consumedForwardSeqs.delete(consumed) }
    }
  }

  // --- Overridable Layer 3 (RepairEngine) Hooks ---
  applyBlocked() { return false }
  isRepairSessionActive() { return false }
  nextControlEntryToPropose() { return null }
  isValidControlEntry(msg, entry, _isLockedReproposal) {
    this.warn(failure(`unknown control entry '${entry.type}' in propose from ${msg.from}`, Err.RPC_ILLEGAL))
    return false
  }
  isValidScrubProposal(msg, _scrub, _isLockedReproposal) {
    this.warn(failure(`unexpected scrub CMD in propose from ${msg.from} (scrubbing disabled)`, Err.RPC_ILLEGAL))
    return false
  }
  onPreparedControl(_row, _entry, _prepareQc) {}
  onApplyControl(_row, _entry, _syncQc) { return false }
  onCommandSynced(_row, _cmd, _syncQc) {}
  onRepairMessage(msg) {
    this.warn(failure(`unknown message type '${msg.type}' from ${msg.from}`, Err.RPC_ILLEGAL))
  }

  isApplyingPrepared() {
    return this.pendingApply !== null || this.pendingCommit !== null
  }

  hasStalledClientWork() {
    // Do not treat an actively executing PrepareQC-locked apply() (or peer apply skew bounded by applyTimeout)
    // as a stalled leader while valid leader heartbeats keep arriving!
    if (this.isApplyingPrepared()) { return false }
    if (this.lockedQc !== null && this.lockedQc.view === this.view &&
        this.lockedQc.seq === this.commitSeq + 1n) {
      const grace = this.opts.applyTimeout === undefined ? this.opts.viewTimeout : this.opts.applyTimeout
      if (grace === null || (this.now - this._lockedPrepareAt) < grace) {
        return false
      }
    }
    return this.forwarded.size > 0
  }

  // Strictly validate proposal payloads BEFORE storing to DB1 or signing PrepareVote.
  isValidProposedEntry(msg, entryBuf, isLockedReproposal) {
    if (msg.seq === 0n || entryBuf.length === 0) { return true }
    let entry
    try {
      entry = decodeEntry(entryBuf)
    } catch (err) {
      this.warn(failure(`propose from ${msg.from} has unreadable payload: ${err.message}`, Err.RPC_ILLEGAL))
      return false
    }
    if (entry.type !== 'cmd') {
      return this.isValidControlEntry(msg, entry, isLockedReproposal)
    }
    try {
      validateCmdEntry(entry, this.nodes)
    } catch (err) {
      this.warn(failure(`propose from ${msg.from} has illegal CMD: ${err.message}`, Err.RPC_ILLEGAL))
      return false
    }
    if (entry.scrub !== undefined && entry.scrub !== null) {
      return this.isValidScrubProposal(msg, entry.scrub, isLockedReproposal)
    }
    return true
  }

  // --- Lifecycle ---
  start() {
    if (this.repairState !== Err.REPAIR_NONE) {
      this.fatal(this.repairError())
      return
    }
    this.prune()
    super.start()
    if (!this.stopped && !this.fatalError) {
      this.applyNextReady()
    }
  }

  canPropose() {
    return super.canPropose() &&
      this.fatalError === null &&
      this.repairState === Err.REPAIR_NONE &&
      this.pendingApply === null &&
      this.pendingCommit === null &&
      this.appliedSeq === this.commitSeq &&
      !this.applyBlocked()
  }

  canAcceptPreparePull() {
    return this.appliedSeq === this.commitSeq && this.pendingCommit === null && !this.applyBlocked()
  }

  nextEntryToPropose() {
    const control = this.nextControlEntryToPropose()
    if (control !== null) { return control }
    if (this.draining) { return null }
    let request = null
    while (this.commands.length > 0) {
      const next = this.commands.shift()
      if (!next.cancelled) { request = next; break }
    }
    if (request === null) { return null }
    const seq = this.commitSeq + 1n
    this.leaderRequest = { view: this.view, seq, request }
    return encodeCmdEntry(request.items, {
      scrub: request.scrub,
    })
  }

  cancelLocalCommand(clientId) {
    for (let i = this.commands.length - 1; i >= 0; i--) {
      const req = this.commands[i]
      if (req.to === 'local' && req.clientId === clientId) {
        req.cancelled = true
        this.commands.splice(i, 1)
      }
    }
    // S-09: Also cancel timed-out forwarded commands on replicas so retryTimer and drainCmd() don't linger.
    let removedForward = false
    for (const [cid, fwd] of [...this.forwarded.entries()]) {
      if (fwd.clientId === clientId) {
        this.executor.cancel(fwd.timer)
        this.executor.cancel(fwd.retryTimer)
        this.forwarded.delete(cid)
        removedForward = true
      }
    }
    if (removedForward) {
      this._pruneConsumedForwardSeqs()
      this.finishDrain()
    }
  }

  onProposeRejected() {
    if (this.leaderRequest && this.leaderRequest.view === this.view &&
        this.leaderRequest.seq === this.commitSeq + 1n) {
      this.commands.unshift(this.leaderRequest.request)
      this.leaderRequest = null
      return
    }
    this.onControlProposeRejected?.()
  }

  // --- Retention & Drain ---
  // Retention never pauses for active repair sessions (operators size keepTarget
  // to cover repair + post-repair catch-up).
  prune() {
    if (this.keep === null || this.log.begin < 0n ||
        this.pendingCommand !== null || this.pendingApply !== null || this.pendingCommit !== null) {
      return
    }
    if (this.appliedSeq - this.log.begin + 1n < this.keep.trigger) { return }
    try {
      const cutSeq = this.appliedSeq - this.keep.target + 1n
      this.log.pruneBefore(cutSeq)
    } catch (err) {
      const code = err instanceof Err.ErrorWithCode ? err.code : Err.SQLITE_ERROR
      throw Err.wrapError(err, code, 'DB1 retention ')
    }
  }

  finishDrain() {
    if (!this.draining || this.pendingApply !== null || this.pendingCommit !== null ||
        this.pendingCommand !== null ||
        this.appliedSeq < this.commitSeq || this.activeProposal !== null ||
        this.forwarded.size > 0) {
      return false
    }
    for (const clientId of this.drainRequests.splice(0)) {
      this.host.clientReply(clientId, null, { drained: true })
    }
    return true
  }

  drain(clientId) {
    if (this.fatalError) {
      this.host.clientReply(clientId, this.fatalError, null)
      return
    }
    if (this.repairState !== Err.REPAIR_NONE) {
      this.host.clientReply(clientId, this.repairError(), null)
      return
    }
    this.draining = true
    this.drainRequests.push(clientId)
    for (const request of this.commands.splice(0)) {
      this._replyRequest(request, failure('commands are draining', Err.DRAINING))
    }
    this.finishDrain()
  }

  // --- Layer 1 Hook Implementations ---
  onLeaderChanged() {
    this._forwardDedup.clear()
    this._forwardDedupBytes = 0
    if (this.state !== LEADER || (this.leaderRequest && this.leaderRequest.view !== this.view)) {
      const err = failure('node not leader', Err.NOT_LEADER)
      if (this.leaderRequest) {
        this._replyRequest(this.leaderRequest.request, err)
        this.leaderRequest = null
      }
      for (const request of this.commands.splice(0)) {
        this._replyRequest(request, err)
      }
    }
    // Fail-fast pending forwarded commands on view rotation instead of waiting full appendTimeout.
    if (this.forwarded.size > 0) {
      const viewErr = failure('view changed while command forwarded', Err.VIEW_DIFF)
      for (const fwd of this.forwarded.values()) {
        this.executor.cancel(fwd.timer)
        this.executor.cancel(fwd.retryTimer)
        this.host.clientReply(fwd.clientId, viewErr, null)
      }
      this.forwarded.clear()
      this._pruneConsumedForwardSeqs()
    }
    // S-8: Unblock leader or replica drainCmd() once step-down cancels activeProposal / forwards.
    this.finishDrain()
  }

  onPrepared(row, prepareQc) {
    if (this.stopped || this.fatalError || this.repairState !== Err.REPAIR_NONE || this.applyBlocked()) {
      return
    }
    // Wait for committed backlog to replay first; applyNextReady() will re-invoke onPrepared.
    if (row.seq !== this.appliedSeq + 1n) { return }

    // Post-view-change empty no-op: roll back any aborted staged PrepareQC at this slot, no DB2 Apply needed.
    if (row.seq > 0n && row.entry.length === 0) {
      if (this.pendingCommand !== null && this.pendingCommand.seq === row.seq) {
        if (this.pendingCommand.staged) {
          this._rollbackStagedIfAny()
        } else {
          this.fatal(failure('prepared empty no-op conflicts with non-staged DB2 receipt', Err.MONSTER_CORRUPT))
          return
        }
      }
      this.submitSyncVote(prepareQc.view, row.seq, row.entryHash, util.ZERO_HASH)
      return
    }

    let entry = null
    if (row.entry.length > 0) {
      entry = decodeEntry(row.entry)
      if (entry.type !== 'cmd') {
        if (this.pendingCommand !== null && this.pendingCommand.seq === row.seq) {
          if (this.pendingCommand.staged) {
            this._rollbackStagedIfAny()
          } else {
            this.fatal(failure('prepared control entry conflicts with non-staged DB2 receipt', Err.MONSTER_CORRUPT))
            return
          }
        }
        this.onPreparedControl(row, entry, prepareQc)
        return
      }
      validateCmdEntry(entry, this.nodes)
    }

    // View change mid-CMD once-only execution: if we already staged/executed (seq, entryHash)
    // in a previous view, re-sign SyncVote directly without running apply() again!
    // If a new view superseded an aborted PrepareQC with a DIFFERENT entryHash, roll back cleanly!
    if (this.pendingCommand !== null && this.pendingCommand.seq === row.seq) {
      if (this.pendingCommand.entryHash.equals(row.entryHash)) {
        this.submitSyncVote(prepareQc.view, row.seq, row.entryHash, this.pendingCommand.localDigest)
        return
      }
      if (this.pendingCommand.staged) {
        this._rollbackStagedIfAny()
      } else {
        this.fatal(failure('pending CMD entryHash disagrees with prepared QC', Err.MONSTER_CORRUPT))
        return
      }
    }

    // Avoid launching a second concurrent Apply on duplicate Prepare retries.
    if (this.pendingApply !== null && this.pendingApply.seq === row.seq &&
        this.pendingApply.entryHash.equals(row.entryHash)) {
      return
    }
    if (this.pendingApply !== null || this.pendingCommit !== null) { return }

    this._startApply(row, entry, false)
  }

  onCommitted(row, syncQc, disagree = []) {
    if (this.stopped || this.fatalError) { return }
    this._commitMeta.set(row.seq, { syncQc, disagree })
    this.applyNextReady()
  }

  onCaughtUp(targetQc) {
    if (this.stopped || this.fatalError) { return }
    this._pruneConsumedForwardSeqs()
    this._commitMeta.set(targetQc.seq, { syncQc: targetQc, disagree: [] })
    this.applyNextReady()
  }

  onNoQuorum(proof) {
    if (this.stopped || this.fatalError) { return }
    this._rollbackStagedIfAny()
    // P-7: Only permanently persist REPAIR_NO_QUORUM on disk when conflicts >= b+1 (2Q-N).
    // On asymmetric UpRight tiers (b > c, e.g. N=5 Q=4), c+1 <= conflicts < b+1 halts
    // transiently without permanently bricking all honest disks so replacing 1 host recovers.
    const conflicts = C.noQuorumConflictCount(proof, this.pubKeys, this.quorum)
    if (conflicts >= 2 * this.quorum - this.nodes.length) {
      this._persistRepairState(Err.REPAIR_NO_QUORUM)
    }
    const disagree = proof.votes.map(([id]) => id).sort()
    this.host.emitEvent('sync', {
      cmdSeq: proof.seq,
      syncSeq: proof.seq,
      quorum: false,
      agree: [],
      disagree,
      outcomes: null,
      syncQc: null,
      noQuorumProof: proof,
    })
    this.fatal(this.repairError(Err.REPAIR_NO_QUORUM))
  }

  onReplicationForgotten() {
    if (this.stopped || this.fatalError) { return }
    this._persistRepairState(Err.REPAIR_NO_REPL)
    this.fatal(this.repairError(Err.REPAIR_NO_REPL))
  }

  // --- Apply Execution & Replay (Deferred DB2 COMMIT until SyncQC) ---
  _startApply(row, entry, isReplay) {
    const cid = this._nextApplyCid++
    const isInternal = Boolean(entry?.scrub)
    const count = row.seq === 0n ? 0 : (isInternal ? 1 : entry.items.length)
    this.pendingApply = {
      cid,
      seq: row.seq,
      entryView: row.entryView,
      entryHash: row.entryHash,
      count,
      scrub: entry?.scrub ?? null,
      isReplay,
    }
    this.host.runApply({
      cid,
      entryView: row.entryView,
      seq: row.seq,
      entryHash: row.entryHash,
      items: entry ? entry.items.map((b) => Buffer.from(util.asBuffer(b))) : null,
      scrub: entry?.scrub ?? null,
      deferCommit: true,
    })
  }

  onApplyDone(cid, err, result) {
    if (this.stopped || this.fatalError) { return }
    const pending = this.pendingApply
    if (!pending || pending.cid !== cid) {
      this.fatal(failure('Apply reply has no matching request', Err.MONSTER_ILLEGAL))
      return
    }
    this.pendingApply = null

    if (err) {
      const wrapped = Err.wrapError(err)
      if (pending.scrub && wrapped.code === Err.REPAIR_OUTSIDE) {
        this._persistRepairState(Err.REPAIR_OUTSIDE)
        this.fatal(wrapped)
        return
      }
      // C-7: Persist REPAIR_CORRUPT best-effort when ApplyRunner hits DB2 corruption so restarts force repair.
      if (wrapped.code === Err.REPAIR_CORRUPT || Err.isCorruptionError(wrapped)) {
        try { this._persistRepairState(Err.REPAIR_CORRUPT) } catch {}
        this.fatal(Err.wrapError(wrapped, Err.REPAIR_CORRUPT))
        return
      }
      this.fatal(wrapped)
      return
    }

    // If this speculative Apply finished after we already moved past pending.seq, roll it back!
    if (pending.seq <= this.appliedSeq) {
      if (result.staged) { this.host.rollbackApply?.() }
      return
    }

    const receipt = result.receipt
    if (!receipt || receipt.seq !== pending.seq ||
        !util.asBuffer(receipt.entryHash).equals(pending.entryHash) ||
        !util.isHash(receipt.localDigest)) {
      if (result.staged) { this.host.rollbackApply?.() }
      this.fatal(failure('Apply receipt does not match execution', Err.MONSTER_CORRUPT))
      return
    }

    let patchsetHash = null
    let outcomes = null
    if (!result.alreadyApplied) {
      if (!util.isHash(result.patchsetHash) || !isValidWireOutcomes(result.outcomes, pending.count)) {
        if (result.staged) { this.host.rollbackApply?.() }
        this.fatal(failure('Apply result payload is illegal', Err.MONSTER_ILLEGAL))
        return
      }
      patchsetHash = Buffer.from(util.asBuffer(result.patchsetHash))
      outcomes = result.outcomes

      if (pending.seq === 0n) {
        if (!util.asBuffer(receipt.localDigest).equals(util.ZERO_HASH) ||
            !patchsetHash.equals(util.ZERO_HASH)) {
          if (result.staged) { this.host.rollbackApply?.() }
          this.fatal(failure('Apply setup receipt digest is not zero', Err.MONSTER_CORRUPT))
          return
        }
      } else {
        if (pending.scrub !== null && !patchsetHash.equals(EMPTY_PATCHSET_HASH)) {
          if (result.staged) { this.host.rollbackApply?.() }
          this.fatal(failure('Apply internal command patchset hash is not empty', Err.MONSTER_ILLEGAL))
          return
        }
        const expected = C.digestCmd(
          pending.entryView,
          pending.seq,
          pending.entryHash,
          patchsetHash,
          C.digestOutcomes(stripOutcomeStacks(outcomes)),
        )
        if (!util.asBuffer(receipt.localDigest).equals(expected)) {
          if (result.staged) { this.host.rollbackApply?.() }
          this.fatal(failure('Apply receipt digest does not match execution outcomes', Err.MONSTER_CORRUPT))
          return
        }
      }
    }

    const localDigest = Buffer.from(util.asBuffer(receipt.localDigest))
    const staged = Boolean(result.staged)
    if (!staged) {
      // Already-committed DB2 receipt (Crash B recovery): keep DB1 metadata in sync.
      this.updateMeta({
        receipt_seq: pending.seq,
        receipt_entry_hash: pending.entryHash,
        pending_cmd_seq: pending.seq,
        applied_local_digest: localDigest,
        applied_patchset_hash: patchsetHash,
      }, 'record apply receipt')
      this.receiptSeq = pending.seq
      this.receiptEntryHash = Buffer.from(pending.entryHash)
    }

    this.pendingCommand = {
      seq: pending.seq,
      entryView: pending.entryView,
      entryHash: Buffer.from(pending.entryHash),
      localDigest,
      patchsetHash,
      outcomes,
      scrub: pending.scrub,
      staged,
    }

    // If not yet committed, submit Round 2 SyncVote for the current locked PrepareQC!
    if (pending.seq > this.commitSeq && this.lockedQc &&
        this.lockedQc.seq === pending.seq &&
        util.asBuffer(this.lockedQc.entryHash).equals(pending.entryHash) &&
        this.lockedQc.view === this.view) {
      this.submitSyncVote(this.lockedQc.view, pending.seq, pending.entryHash, localDigest)
    }

    if (!this.stopped && !this.fatalError) {
      this.applyNextReady()
    }
  }

  applyNextReady() {
    if (this.stopped || this.fatalError || this.pendingApply !== null ||
        this.pendingCommit !== null || this.applyBlocked()) {
      return
    }

    while (this.appliedSeq < this.commitSeq) {
      if (this.stopped || this.fatalError || this.pendingApply !== null ||
          this.pendingCommit !== null || this.applyBlocked()) {
        return
      }
      const seq = this.appliedSeq + 1n
      const row = this.log.get(seq)
      if (!row) {
        this.fatal(failure(`committed entry ${seq} missing from bft_log`, Err.LOG_CORRUPT))
        return
      }

      const nextRow = seq < this.commitSeq ? this.log.get(seq + 1n) : null
      if (seq < this.commitSeq && !nextRow) {
        this.fatal(failure(`committed successor ${seq + 1n} missing from bft_log`, Err.LOG_CORRUPT))
        return
      }
      const expectedDigest = nextRow
        ? nextRow.prevDigest
        : (this.commitQc?.localDigest ?? util.ZERO_HASH)
      const meta = this._commitMeta.get(seq) ?? null

      // Post-view-change empty no-op: roll back any aborted staged PrepareQC at this slot!
      if (seq > 0n && row.entry.length === 0) {
        if (this.pendingCommand !== null && this.pendingCommand.seq === seq) {
          if (this.pendingCommand.staged) {
            this._rollbackStagedIfAny()
          } else {
            this.fatal(failure('committed empty no-op conflicts with non-staged DB2 receipt', Err.MONSTER_CORRUPT))
            return
          }
        }
        this._advanceApplied(seq, row.entryHash)
        this._commitMeta.delete(seq)
        this.prune()
        continue
      }

      let entry = null
      if (row.entry.length > 0) {
        entry = decodeEntry(row.entry)
        if (entry.type !== 'cmd') {
          if (this.pendingCommand !== null && this.pendingCommand.seq === seq) {
            if (this.pendingCommand.staged) {
              this._rollbackStagedIfAny()
            } else {
              this.fatal(failure('committed control entry conflicts with non-staged DB2 receipt', Err.MONSTER_CORRUPT))
              return
            }
          }
          const ctrlQc = meta?.syncQc ?? (seq === this.commitSeq ? this.commitQc : null)
          this._commitMeta.delete(seq)
          if (this.onApplyControl(row, entry, ctrlQc)) { return }
          this._advanceApplied(seq, row.entryHash)
          this.prune()
          continue
        }
        validateCmdEntry(entry, this.nodes)
      }

      // If Apply already staged/executed this slot, verify entryHash & digest before DB2 COMMIT!
      if (this.pendingCommand !== null && this.pendingCommand.seq === seq) {
        if (!this.pendingCommand.entryHash.equals(row.entryHash)) {
          if (this.pendingCommand.staged) {
            // View change aborted previous PrepareQC and committed a different CMD at seq:
            // cleanly roll back DB2 and replay the committed CMD!
            this._rollbackStagedIfAny()
            this._startApply(row, entry, true)
            return
          }
          this.fatal(failure('pending CMD entryHash disagrees with committed log', Err.MONSTER_CORRUPT))
          return
        }
        const agrees = this.pendingCommand.localDigest.equals(util.asBuffer(expectedDigest))
        const cmd = this.pendingCommand
        const syncQc = meta?.syncQc ?? (seq === this.commitSeq ? this.commitQc : null)
        const agree = syncQc ? syncQc.signatures.map(([id]) => id) : []
        const disagree = meta?.disagree ?? []
        this._commitMeta.delete(seq)

        if (!agrees) {
          this._rollbackStagedIfAny()
          this._persistRepairState(Err.REPAIR_OUTSIDE)
          if (this.leaderRequest && this.leaderRequest.seq === seq) {
            this._replyRequest(this.leaderRequest.request, this.repairError(Err.REPAIR_OUTSIDE))
            this.leaderRequest = null
          }
          if (seq > 0n) {
            this.host.emitEvent('sync', {
              cmdSeq: seq,
              syncSeq: seq,
              quorum: true,
              agree,
              disagree: disagree.includes(this.id) ? disagree : [...disagree, this.id].sort(),
              outcomes: null,
              syncQc,
            })
          }
          this.fatal(this.repairError(Err.REPAIR_OUTSIDE))
          return
        }

        // SyncQC verified agreement: NOW permanently COMMIT the staged DB2 transaction!
        const matchedLeaderReq = (this.leaderRequest && this.leaderRequest.seq === seq)
          ? this.leaderRequest
          : null
        if (matchedLeaderReq) { this.leaderRequest = null }
        this.pendingCommand = null

        if (cmd.staged) {
          const commitCid = this._nextApplyCid++
          this.pendingCommit = {
            cid: commitCid,
            row,
            entry,
            cmd,
            syncQc,
            agree,
            disagree,
            leaderRequest: matchedLeaderReq,
          }
          this.host.commitApply({ cid: commitCid, seq, entryHash: Buffer.from(row.entryHash) })
          return
        }

        this._finishAppliedCmd({
          row, entry, cmd, syncQc, agree, disagree, leaderRequest: matchedLeaderReq,
        })
        continue
      }

      // Catch-up / missed-Prepare replay: run Apply forward for this committed slot (staged -> verified -> COMMIT).
      this._startApply(row, entry, true)
      return
    }

    // Caught up to commitSeq!
    if (this.finishDrain()) { return }

    // If a higher PrepareQC is already locked at commitSeq + 1, execute it now.
    if (this.lockedQc && this.lockedQc.seq === this.commitSeq + 1n &&
        this.lockedQc.view === this.view) {
      const nextRow = this.log.get(this.lockedQc.seq)
      if (nextRow && nextRow.entryHash.equals(util.asBuffer(this.lockedQc.entryHash))) {
        this.onPrepared(nextRow, this.lockedQc)
        if (this.pendingApply !== null || this.pendingCommit !== null || this.stopped || this.fatalError) { return }
      }
    }

    // S-1: If a verified PrepareQC arrived while async Apply(commitSeq) was in progress, pull Propose now.
    if (this._pendingPrepareQc && this._pendingPrepareQc.view === this.view &&
        this._pendingPrepareQc.seq === this.commitSeq + 1n && !this.stopped && !this.fatalError) {
      this._applyPrepareQc(this._pendingPrepareQc)
      if (this.pendingApply !== null || this.pendingCommit !== null || this.stopped || this.fatalError) { return }
    }

    if (this.state === LEADER && !this.stopped && !this.fatalError) {
      this.pumpLeader()
    }
  }

  onCommitDone(cid, err = null) {
    if (this.stopped || this.fatalError) { return }
    const pc = this.pendingCommit
    if (!pc || pc.cid !== cid) {
      this.fatal(failure('Apply commit reply has no matching request', Err.MONSTER_ILLEGAL))
      return
    }
    this.pendingCommit = null
    if (err) {
      const wrapped = Err.wrapError(err)
      if (pc.leaderRequest) {
        this._replyRequest(pc.leaderRequest.request, wrapped)
      }
      if (wrapped.code === Err.REPAIR_CORRUPT || Err.isCorruptionError(wrapped)) {
        try { this._persistRepairState(Err.REPAIR_CORRUPT) } catch {}
        this.fatal(Err.wrapError(wrapped, Err.REPAIR_CORRUPT))
        return
      }
      this.fatal(wrapped)
      return
    }
    this._finishAppliedCmd(pc)
    if (!this.stopped && !this.fatalError) {
      this.applyNextReady()
    }
  }

  _finishAppliedCmd({ row, entry, cmd, syncQc, agree, disagree, leaderRequest }) {
    const seq = row.seq
    this._advanceApplied(seq, row.entryHash, {
      localDigest: cmd.localDigest,
      patchsetHash: cmd.patchsetHash,
    })

    const clientSyncQc = (syncQc && cmd.patchsetHash) ? {
      ...syncQc,
      entryView: row.entryView,
      prevHash: Buffer.from(row.prevHash),
      prevDigest: Buffer.from(row.prevDigest),
      patchsetHash: cmd.patchsetHash,
    } : null

    if (seq > 0n) {
      const isInternal = cmd.scrub !== null
      this.host.emitEvent('cmd', {
        cmdSeq: seq,
        cmdCount: isInternal ? 0 : (entry ? entry.items.length : 0),
      })
      this.host.emitEvent('sync', {
        cmdSeq: seq,
        syncSeq: seq,
        quorum: true,
        agree,
        disagree,
        outcomes: isInternal ? null : cmd.outcomes,
        syncQc: clientSyncQc,
      })
      this.onCommandSynced(row, cmd, clientSyncQc)
      if (leaderRequest) {
        this._replyRequest(leaderRequest.request, null, {
          cmdSeq: seq,
          entryView: row.entryView,
          prevHash: row.prevHash,
          prevDigest: row.prevDigest,
          patchsetHash: cmd.patchsetHash,
          results: cmd.outcomes,
          syncQc: clientSyncQc,
        })
      }
    }
    this.prune()
  }

  // --- Client Submission & Forwarding ---
  _cacheForwardReply(dedupKey, reply) {
    if (!dedupKey || !this._forwardDedup.has(dedupKey)) { return }
    const prev = this._forwardDedup.get(dedupKey)
    if (prev && prev.bytes) { this._forwardDedupBytes = Math.max(0, this._forwardDedupBytes - prev.bytes) }
    let bytes = 0
    try {
      bytes = wire.encodePayload(reply).length
    } catch {
      this._forwardDedup.delete(dedupKey)
      return
    }
    if (bytes > this._maxForwardDedupBytes) {
      this._forwardDedup.delete(dedupKey)
      return
    }
    this._forwardDedup.set(dedupKey, { status: 'done', reply, bytes })
    this._forwardDedupBytes += bytes
    const maxCache = this.maxCommands * 2
    if (this._forwardDedup.size > maxCache || this._forwardDedupBytes > this._maxForwardDedupBytes) {
      for (const [k, v] of this._forwardDedup.entries()) {
        if (v.status === 'done') {
          this._forwardDedup.delete(k)
          this._forwardDedupBytes = Math.max(0, this._forwardDedupBytes - (v.bytes ?? 0))
          if (this._forwardDedup.size <= maxCache && this._forwardDedupBytes <= this._maxForwardDedupBytes) {
            break
          }
        }
      }
    }
  }

  _replyRequest(request, err, payload = null) {
    if (!request || request.scrub || request.replied) { return }
    request.replied = true
    if (request.to === 'local') {
      this.host.clientReply(request.clientId, err, payload)
    } else if (err) {
      const wireErr = wire.errorToWire(err, false)
      const reply = {
        type: 'forward_err',
        cid: request.cid,
        // S-6: Bind forward_err to the forwarded request's view (not a newer this.view) so lagging replicas accept it.
        view: request.view ?? this.view,
        error: wireErr,
      }
      this._cacheForwardReply(request.dedupKey, reply)
      this.send(request.to, reply)
    } else {
      const reply = {
        type: 'forward_ack',
        cid: request.cid,
        view: this.view,
        cmdSeq: payload.cmdSeq,
        entryView: payload.entryView,
        prevHash: payload.prevHash,
        prevDigest: payload.prevDigest,
        patchsetHash: payload.patchsetHash,
        results: payload.results,
        syncQc: payload.syncQc,
      }
      this._cacheForwardReply(request.dedupKey, reply)
      this.send(request.to, reply)
    }
  }

  submit(clientId, items) {
    const request = { to: 'local', clientId, items, replied: false }
    try {
      this.available()
      if (!Array.isArray(items) || items.length === 0 || commandBytes(items, this.nodes.length) > wire.maxFrameBytes()) {
        throw failure('command items are illegal', Err.MONSTER_ILLEGAL)
      }
      if (this.state !== LEADER && this.leader === null) {
        throw failure('no leader available to forward command', Err.NO_LEADER)
      }
    } catch (err) {
      this._replyRequest(request, err)
      return
    }

    if (this.state === LEADER) {
      if (this.commands.length >= this.maxCommands) {
        this._replyRequest(request, failure('leader command queue is full', Err.SEND_ERROR))
        return
      }
      this.commands.push(request)
      this.pumpLeader()
      return
    }

    // Replica forwards command to current view leader and cryptographically verifies forward_ack.
    if (this.forwarded.size >= this.maxRequests) {
      this._replyRequest(request, failure('forwarded command queue is full', Err.SEND_ERROR))
      return
    }
    const cid = this.nextRpcCid()
    const clonedItems = items.map((b) => Buffer.from(util.asBuffer(b)))
    const leader = this.leader
    const view = this.view
    const submittedCommitSeq = (this.highestSeenCommitQc && this.highestSeenCommitQc.seq > this.commitSeq)
      ? this.highestSeenCommitQc.seq
      : this.commitSeq
    const timer = this.executor.after(this.opts.appendTimeout, () => {
      const pending = this.forwarded.get(cid)
      if (!pending) { return }
      this.forwarded.delete(cid)
      this.executor.cancel(pending.retryTimer)
      this._pruneConsumedForwardSeqs()
      this.host.clientReply(clientId, failure('forward append timeout', Err.APPEND_TIMEOUT), null)
      this.finishDrain()
    })
    // S-3: Retry forward at retryMs so a single dropped frame never stalls the replica into VIEW_CHANGE exile.
    const retryTimer = this.executor.after(this.opts.retryMs, () => {
      const pending = this.forwarded.get(cid)
      if (!pending || this.stopped || this.state !== REPLICA ||
          this.view !== pending.view || this.leader !== pending.leader) {
        return
      }
      this.send(pending.leader, {
        type: 'forward',
        cid,
        view: pending.view,
        items: pending.items,
      })
    }, this.opts.retryMs)
    this.forwarded.set(cid, {
      clientId,
      items: clonedItems,
      leader,
      view,
      submittedCommitSeq,
      timer,
      retryTimer,
    })
    this.send(leader, {
      type: 'forward',
      cid,
      view,
      items: clonedItems,
    })
  }

  onExtensionMessage(msg) {
    switch (msg.type) {
      case 'forward': return this._onForward(msg)
      case 'forward_ack': return this._onForwardAck(msg)
      case 'forward_err': return this._onForwardErr(msg)
      default: return this.onRepairMessage(msg)
    }
  }

  _onForward(msg) {
    if (!util.isCid(msg.cid)) {
      this.warn(failure(`forward from ${msg.from} cid is illegal`, Err.RPC_ILLEGAL))
      return
    }
    const request = {
      to: msg.from,
      cid: msg.cid,
      view: util.isView(msg.view) ? msg.view : this.view,
      items: null,
      replied: false,
    }
    try {
      if (!util.isView(msg.view) || !Array.isArray(msg.items) || msg.items.length === 0 ||
          !msg.items.every((item) => item instanceof Uint8Array)) {
        throw failure('forward items are illegal', Err.RPC_ILLEGAL)
      }
      const items = msg.items.map((b) => Buffer.from(util.asBuffer(b)))
      if (commandBytes(items, this.nodes.length) > wire.maxFrameBytes()) {
        throw failure('forward CMD exceeds frame limit', Err.RPC_ILLEGAL)
      }
      request.items = items
      if (this.state !== LEADER) { throw failure('node not leader', Err.NOT_LEADER) }
      if (msg.view !== this.view) { throw failure('node view different', Err.VIEW_DIFF) }
      this.available()
      // S-3: Deduplicate retried forward RPCs keyed by (from, cid) within the current view.
      const dedupKey = `${msg.from}\0${msg.cid}`
      const existing = this._forwardDedup.get(dedupKey)
      if (existing) {
        if (existing.status === 'done' && existing.reply) {
          this.send(msg.from, existing.reply)
        }
        return
      }
      if (this.commands.length >= this.maxCommands) {
        throw failure('leader command queue is full', Err.SEND_ERROR)
      }
      request.dedupKey = dedupKey
      this._forwardDedup.set(dedupKey, { status: 'pending', reply: null, bytes: 0 })
    } catch (err) {
      this._replyRequest(request, err)
      if (![Err.NOT_LEADER, Err.VIEW_DIFF, Err.DRAINING, Err.SEND_ERROR].includes(err?.code)) {
        this.warn(err)
      }
      return
    }
    this.commands.push(request)
    this.pumpLeader()
  }

  _onForwardAck(msg) {
    if (!util.isCid(msg.cid)) {
      this.warn(failure(`forward_ack from ${msg.from} cid is illegal`, Err.RPC_ILLEGAL))
      return
    }
    const pending = this.forwarded.get(msg.cid)
    if (!pending) { return }

    // Cryptographically verify SyncQC + freshness (> submittedCommitSeq, not reused) + view bounds + exact items + outcomes!
    if (!util.isNonNegSeq(msg.cmdSeq) || msg.cmdSeq <= pending.submittedCommitSeq ||
        this._consumedForwardSeqs.has(msg.cmdSeq) ||
        !util.isView(msg.entryView) ||
        !util.isHash(msg.prevHash) || !util.isHash(msg.prevDigest) ||
        !util.isHash(msg.patchsetHash) ||
        !isValidWireOutcomes(msg.results, pending.items.length) ||
        !C.verifySyncQc(msg.syncQc, this.pubKeys, this.quorum) ||
        msg.syncQc.seq !== msg.cmdSeq ||
        msg.syncQc.view < pending.view ||
        msg.entryView > msg.syncQc.view) {
      this.warn(failure(`invalid or stale SyncQC in forward_ack from ${msg.from}`, Err.QC_INVALID))
      return
    }

    // Verify Q nodes executed the exact items this replica forwarded!
    const expectedEntry = encodeCmdEntry(pending.items)
    const expectedEntryHash = C.entryHash(
      msg.cmdSeq, msg.entryView, msg.prevHash, msg.prevDigest, expectedEntry,
    )
    if (!util.asBuffer(msg.syncQc.entryHash).equals(expectedEntryHash)) {
      this.warn(failure(`forward_ack entryHash mismatch from ${msg.from}`, Err.QC_INVALID))
      return
    }

    // Verify Q nodes agreed on the exact outcomes returned in forward_ack!
    const expectedDigest = C.digestCmd(
      msg.entryView,
      msg.cmdSeq,
      expectedEntryHash,
      msg.patchsetHash,
      C.digestOutcomes(stripOutcomeStacks(msg.results)),
    )
    if (!msg.syncQc.localDigest || !util.asBuffer(msg.syncQc.localDigest).equals(expectedDigest)) {
      this.warn(failure(`forward_ack localDigest mismatch from ${msg.from}`, Err.QC_INVALID))
      return
    }

    this.forwarded.delete(msg.cid)
    this._consumedForwardSeqs.add(msg.cmdSeq)
    this._pruneConsumedForwardSeqs()
    this.executor.cancel(pending.timer)
    this.executor.cancel(pending.retryTimer)
    const clientSyncQc = {
      ...msg.syncQc,
      entryView: msg.entryView,
      prevHash: Buffer.from(util.asBuffer(msg.prevHash)),
      prevDigest: Buffer.from(util.asBuffer(msg.prevDigest)),
      patchsetHash: Buffer.from(util.asBuffer(msg.patchsetHash)),
    }
    this.host.clientReply(pending.clientId, null, {
      cmdSeq: msg.cmdSeq,
      results: msg.results,
      syncQc: clientSyncQc,
    })
    if (msg.syncQc.seq > this.commitSeq) {
      this._tryApplyCommitQc(msg.syncQc, msg.from)
    }
    this.finishDrain()
  }

  _onForwardErr(msg) {
    if (!util.isCid(msg.cid)) {
      this.warn(failure(`forward_err from ${msg.from} cid is illegal`, Err.RPC_ILLEGAL))
      return
    }
    const pending = this.forwarded.get(msg.cid)
    if (!pending) { return }
    if (!util.isView(msg.view)) {
      this.warn(failure(`forward_err from ${msg.from} view is illegal`, Err.RPC_ILLEGAL))
      return
    }
    // C-4: Only accept forward_err from the exact leader and view we forwarded this request to!
    if (msg.from !== pending.leader || msg.view !== pending.view) {
      this.warn(failure(`forward_err from non-target peer ${msg.from} for view ${msg.view}`, Err.RPC_ILLEGAL))
      return
    }
    this.forwarded.delete(msg.cid)
    this.executor.cancel(pending.timer)
    this.executor.cancel(pending.retryTimer)
    this._pruneConsumedForwardSeqs()
    this.host.clientReply(pending.clientId, wire.errorFromWire(msg.error ?? msg), null)
    this.finishDrain()
  }
}

export {
  encodeCmdEntry,
  decodeEntry,
  validateCmdEntry,
  commandBytes,
  MonsterEngine,
}

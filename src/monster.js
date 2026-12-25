import { pack } from 'msgpackr'
import { RaftEngine, LEADER } from './raft.js'
import * as Err from './error.js'
import * as util from './util.js'
import * as utilm from './utilm.js'
import * as sql from './utils.js'
import { errorFromWire, errorToWire, maxFrameBytes } from './wire.js'

const MONSTER_OUTCOME = 'monster_outcome'
const MONSTER_OUTCOME_REQUEST = 'monster_outcome_request'

const PHASE_CMD = 'cmd'
const PHASE_DECISION = 'decision'
const PHASE_SYNC = 'sync'

const failure = (message, code) => new Err.ErrorWithCode(message, code)

// Monster's pending operations are resumed only by later executor inputs.
class MonsterEngine extends RaftEngine {
  constructor(proc, opts = {}) {
    super(proc, opts)
    const meta = this.store.load()
    let pendingEntry = null
    let pendingEntryHash = null
    if (meta.pending_cmd_seq !== null) {
      const record = this.entry(meta.pending_cmd_seq)
      if (!record) { throw failure('pending CMD entry is missing', Err.MONSTER_CORRUPT) }
      pendingEntry = utilm.decodeEntry(record.entry)
      utilm.validateCmdEntry(this, pendingEntry, meta.pending_cmd_seq)
      pendingEntryHash = utilm.digestEntry(record.term, record.entry)
    }
    this.repairState = Number(meta.repair_state)
    this.pendingCommand = meta.pending_cmd_seq === null ? null : {
      cmdSeq: meta.pending_cmd_seq, entryHash: pendingEntryHash,
      localDigest: utilm.asBuffer(meta.pending_local_digest),
      scrub: pendingEntry.scrub ?? null, repairComplete: pendingEntry.repairComplete ?? null,
      outcomes: null, staged: false, committed: meta.receipt_seq === meta.pending_cmd_seq,
    }
    this.keep = utilm.normalizeKeepOptions(this.opts)
    this.pendingApply = null
    this.pendingCommit = null
    this.reports = new Map()
    this.commands = []
    this.leaderCommand = null
    this.reportTimer = null
    this.draining = false
    this.drainRequests = []
    this.fatalError = null
    this.tickCount = 0n
    this.maxCommands = util.envPositiveInt('FT_MAX_COMMANDS', 1_024)
    this.maxRequests = util.envPositiveInt('FT_MAX_REQUESTS', 1_024)
    this._forwarded = 0
  }

  stop() {
    this._forwarded = 0
    super.stop()
  }

  repairError(state = this.repairState) {
    if (state !== Err.REPAIR_NO_QUORUM && state !== Err.REPAIR_OUTSIDE && state !== Err.REPAIR_NO_REPL) {
      throw failure('repair state is illegal', Err.MONSTER_ILLEGAL)
    }
    return failure('repair required', state)
  }

  available() {
    if (this.repairState !== Err.REPAIR_NONE) { throw this.repairError() }
    if (this.draining) { throw failure('commands are draining', Err.DRAINING) }
  }

  fatal(err) {
    if (this.fatalError) { return }
    this.fatalError = err
    this.executor.clear()
  }

  writeOne(query, args, context) {
    try {
      if (this.store.db.prepare(query).run(...args).changes !== 1n) {
        throw failure('update count not one', Err.SQLITE_ERROR)
      }
    } catch (err) { throw Err.wrapError(err, Err.SQLITE_ERROR, `DB1 ${context} `) }
  }

  advanceApplied(seq, hash) {
    this.writeOne(`UPDATE monsterft_meta SET applied_seq = ?, applied_entry_hash = ?
      WHERE id = 1`, [seq, hash], 'advance applied')
    this.appliedSeq = seq
  }

  prune() {
    if (this.keep === null || this.log.begin < 0n || this.pendingCommand !== null ||
        this.pendingApply !== null || this.pendingCommit !== null) { return }
    if (this.appliedSeq - this.log.begin + 1n < this.keep.trigger) { return }
    try {
      // The checkpoint and this deletion commit in the same DB1 transaction.
      this.store.db.prepare('DELETE FROM raft_log WHERE seq < ?')
        .run(this.appliedSeq - this.keep.target + 1n)
      this.log.readHead()
    } catch (err) {
      const code = err instanceof Err.ErrorWithCode ? err.code : Err.SQLITE_ERROR
      throw Err.wrapError(err, code, 'DB1 retention ')
    }
  }

  start() {
    if (this.repairState !== Err.REPAIR_NONE) { this.fatal(this.repairError()); return }
    this.prune()
    super.start()
  }

  reply(request, err, cmdSeq, outcomes) {
    if (!request || request.scrub || request.repairComplete || request.replied) { return }
    request.replied = true
    const message = err ? {
      type: 'err', term: this.term, ...errorToWire(err, false),
    } : { type: 'ack', term: this.term, cmdSeq, results: outcomes }
    if (request.to === 'gate') { this.output('gate', { ...message, clientId: request.clientId }) }
    else { this.send(request.to, { ...message, cid: request.cid }) }
  }

  protocolFailure(leaderCommand, err) {
    if (this.leaderCommand !== leaderCommand) { return }
    if (leaderCommand.request?.scrub || leaderCommand.request?.repairComplete || leaderCommand.request?.replied || !leaderCommand.request) { this.warn(err) }
    this.reply(leaderCommand.request, err)
  }

  fenceLeader() {
    this.rollbackApply(this.pendingCommand)
    this.writeOne(`UPDATE monsterft_meta SET repair_state = ${Err.REPAIR_OUTSIDE} WHERE id = 1`, [], 'write repair')
    this.repairState = Err.REPAIR_OUTSIDE
    this.follower()
    this.fatal(this.repairError())
  }

  replicationCancelled() {
    this.rollbackApply(this.pendingCommand)
    this.writeOne(`UPDATE monsterft_meta SET repair_state = ${Err.REPAIR_NO_REPL} WHERE id = 1`, [], 'write repair')
    this.repairState = Err.REPAIR_NO_REPL
    this.fatal(this.repairError())
  }

  finishDrain() {
    if (!this.draining || this.pendingApply !== null || this.pendingCommit !== null ||
        this.pendingCommand !== null) { return false }
    for (const clientId of this.drainRequests.splice(0)) { this.output('gate', { type: 'ack', clientId }) }
    return true
  }

  drain(clientId) {
    this.draining = true
    this.drainRequests.push(clientId)
    for (const request of this.commands.splice(0)) { this.reply(request, failure('commands are draining', Err.DRAINING)) }
    this.finishDrain()
  }

  execute(record, seq, hash, entry, replay = false) {
    const cid = this.nextLocalCid()
    // Reports belong to this execution, including any received before Apply finishes.
    if (!replay) { this.reports.clear() }
    this.pendingApply = {
      cid, term: record.term, seq, hash, tickCount: this.tickCount,
      count: entry?.scrub || entry?.repairComplete ? 1 : entry?.items.length ?? 0,
      scrub: entry?.scrub ?? null, repairComplete: entry?.repairComplete ?? null,
      replay,
    }
    this.output('apply', {
      type: 'execute', cid, tickCount: this.tickCount, term: record.term, seq,
      entryHash: hash, items: entry?.items ?? null, matchIndex: entry?.matchIndex ?? null,
      deferCommit: seq > 0n,
      ...(entry?.scrub ? { scrub: entry.scrub } : {}),
      ...(entry?.repairComplete ? { repairComplete: entry.repairComplete } : {}),
    })
  }

  commitApply(command, reply = null) {
    const cid = this.nextLocalCid()
    this.pendingCommit = {
      cid, tickCount: this.tickCount, seq: command.cmdSeq,
      entryHash: command.entryHash, localDigest: command.localDigest, reply,
    }
    this.output('apply', {
      type: 'commit', cid, tickCount: this.tickCount,
      seq: command.cmdSeq, entryHash: command.entryHash,
    })
  }

  rollbackApply(command) {
    if (!command?.staged || command.committed || this.pendingApply !== null || this.pendingCommit !== null) {
      return
    }
    command.staged = false
    const cid = this.nextLocalCid()
    this.output('apply', {
      type: 'rollback', cid, tickCount: this.tickCount,
      seq: command.cmdSeq, entryHash: command.entryHash,
    })
  }

  nextCommand() {
    if (this.draining) { return null }
    return this.commands.shift() ?? null
  }

  syncAgrees(entry, digest) {
    if (!entry.quorum) { return false }
    const matches = utilm.asBuffer(digest).equals(utilm.asBuffer(entry.digest))
    if (entry.agree.includes(this.id) && !matches) {
      throw failure('SYNC agree contradicts local digest', Err.MONSTER_CORRUPT)
    }
    if (entry.disagree.includes(this.id) && matches) {
      throw failure('SYNC disagree contradicts local digest', Err.MONSTER_CORRUPT)
    }
    return matches
  }

  writeCommandDecision(entry, seq, hash, repair) {
    this.writeOne(`UPDATE monsterft_meta SET pending_cmd_seq = NULL, pending_local_digest = NULL,
      applied_seq = ?, applied_entry_hash = ?, repair_state = ?
      WHERE id = 1 AND pending_cmd_seq = ?`, [seq, hash, repair, entry.cmdSeq], 'write CMD decision')
  }

  applySync(entry, seq, hash) {
    const { agree, disagree } = utilm.validateSyncEntry(this, entry)
    const command = this.pendingCommand
    if (command === null || command.cmdSeq !== entry.cmdSeq) {
      throw failure('SYNC entry is missing CMD', Err.MONSTER_CORRUPT)
    }
    const repair = !entry.quorum ? Err.REPAIR_NO_QUORUM :
      this.syncAgrees(entry, command.localDigest) ? Err.REPAIR_NONE : Err.REPAIR_OUTSIDE
    if (repair === Err.REPAIR_NONE && !command.committed) {
      if (command.staged) {
        this.commitApply(command, null)
        return false
      }
      // Crash A: DB2 rolled back while pending CMD awaited SYNC; replay and verify before committing.
      const record = this.entry(command.cmdSeq)
      if (!record) { throw failure('pending CMD entry is missing', Err.MONSTER_CORRUPT) }
      const cmdEntry = utilm.decodeEntry(record.entry)
      utilm.validateCmdEntry(this, cmdEntry, command.cmdSeq)
      const cmdHash = utilm.digestEntry(record.term, record.entry)
      this.execute(record, command.cmdSeq, cmdHash, cmdEntry, true)
      return false
    }
    this.writeCommandDecision(entry, seq, hash, repair)
    this.pendingCommand = null
    this.appliedSeq = seq
    this.repairState = repair
    this.reports.clear()
    const outcomes = repair === Err.REPAIR_NONE ? (command.outcomes ?? null) : null
    this.event('sync', {
      cmdSeq: entry.cmdSeq, syncSeq: seq, quorum: entry.quorum, agree, disagree, outcomes,
    })
    if (repair !== Err.REPAIR_NONE) {
      this.rollbackApply(command)
      this.notifyCommit(this.commitSeq)
      this.fatal(this.repairError())
    }
    return true
  }

  rememberReport(from, digest) {
    if (!this.reports.has(from)) { this.reports.set(from, utilm.asBuffer(digest)) }
    if (this.leaderCommand?.phase === PHASE_DECISION) { this.executor.enqueue(() => this.decide()) }
  }

  announceOutcome() {
    const command = this.pendingCommand
    if (!command) { return }
    if (this.state === LEADER) { this.rememberReport(this.id, command.localDigest) }
    else if (this.leader !== null) {
      this.send(this.leader, { type: MONSTER_OUTCOME, cmdSeq: command.cmdSeq, digest: command.localDigest })
    }
  }

  appendCommand(request, sync = null) {
    const entries = sync === null ? [] : [pack(sync)]
    const leaderCommand = { term: this.term, request, cmdSeq: null, outcomes: null, phase: PHASE_CMD }
    this.leaderCommand = leaderCommand
    const previousSeq = this.seq + BigInt(entries.length)
    const matchIndex = this.nodes.map((id) => id === this.id ? previousSeq : this.replication.get(id)?.matchIndex ?? -1n)
    entries.push(pack({ type: 'cmd', items: request.items, matchIndex,
      ...(request.scrub ? { scrub: request.scrub } : {}),
      ...(request.repairComplete ? { repairComplete: request.repairComplete } : {}),
    }))
    leaderCommand.cmdSeq = this.appendEntries(entries, (err) => {
      if (err) { this.protocolFailure(leaderCommand, err) }
      else { this.pumpLeader() }
    })
  }

  decide() {
    const leaderCommand = this.leaderCommand
    if (!leaderCommand || leaderCommand.phase !== PHASE_DECISION || this.state !== LEADER || this.term !== leaderCommand.term) { return }
    const groups = new Map()
    let largest = 0
    let agreement = null
    for (const [id, digest] of this.reports) {
      const key = digest.toString('hex')
      let group = groups.get(key)
      if (!group) { group = { digest, nodes: [] }; groups.set(key, group) }
      group.nodes.push(id)
      largest = Math.max(largest, group.nodes.length)
      if (group.nodes.length >= this.quorum) { agreement = group }
    }
    const impossible = !agreement && largest + this.nodes.length - this.reports.size < this.quorum
    if (!agreement && !impossible) { return }
    this.executor.cancel(this.reportTimer)
    this.reportTimer = null
    const sync = agreement ? {
      type: 'sync', cmdSeq: leaderCommand.cmdSeq, quorum: true, digest: agreement.digest,
      agree: [...agreement.nodes].sort(),
      disagree: [...this.reports].filter(([, digest]) => !digest.equals(agreement.digest)).map(([id]) => id).sort(),
    } : {
      type: 'sync', cmdSeq: leaderCommand.cmdSeq, quorum: false, agree: [], disagree: [...this.reports.keys()].sort(),
    }
    const agrees = this.syncAgrees(sync, this.pendingCommand.localDigest)
    if (!agrees) {
      this.reply(leaderCommand.request,
        this.repairError(sync.quorum ? Err.REPAIR_OUTSIDE : Err.REPAIR_NO_QUORUM),
        leaderCommand.cmdSeq, leaderCommand.outcomes)
      if (sync.quorum) { this.fenceLeader(); return }
      leaderCommand.phase = PHASE_SYNC
      leaderCommand.syncSeq = null
      leaderCommand.syncSeq = this.appendEntry(pack(sync), (err) => {
        if (err) { this.protocolFailure(leaderCommand, err) }
        else { this.pumpLeader() }
      })
      return
    }
    const reply = leaderCommand.request ? {
      request: leaderCommand.request,
      cmdSeq: leaderCommand.cmdSeq,
      outcomes: leaderCommand.outcomes,
    } : null
    // Move caller ownership off leaderCommand so a later step-down or paired append
    // error never double-replies or cancels a command whose DB2 commit is already running.
    leaderCommand.request = null
    if (!this.pendingCommand.committed) {
      if (this.pendingCommand.staged) {
        this.commitApply(this.pendingCommand, reply)
      }
    } else if (reply) {
      this.reply(reply.request, null, reply.cmdSeq, reply.outcomes)
    }
    const next = this.nextCommand(this.pendingCommand)
    if (next) {
      this.appendCommand(next, sync)
      return
    }
    leaderCommand.phase = PHASE_SYNC
    leaderCommand.syncSeq = null
    leaderCommand.syncSeq = this.appendEntry(pack(sync), (err) => {
      if (err) { this.protocolFailure(leaderCommand, err) }
      else { this.pumpLeader() }
    })
  }

  awaitDecision() {
    this.rememberReport(this.id, this.pendingCommand.localDigest)
    this.decide()
    if (this.leaderCommand?.phase !== PHASE_DECISION) { return }
    const ask = () => {
      if (this.state !== LEADER || this.leaderCommand?.phase !== PHASE_DECISION) { return }
      for (const to of this.nodes) {
        if (to !== this.id && !this.reports.has(to)) {
          this.send(to, { type: MONSTER_OUTCOME_REQUEST, cmdSeq: this.leaderCommand.cmdSeq })
        }
      }
    }
    // An inherited CMD has no caller; its followers may have already announced.
    if (!this.leaderCommand.request) { ask() }
    this.executor.cancel(this.reportTimer)
    this.reportTimer = this.executor.after(this.retryms, ask, this.retryms)
  }

  leaderChanged() {
    if (!this.commands) { return }
    if (this.state !== LEADER || this.leaderCommand && this.leaderCommand.term !== this.term) {
      const err = failure('node not leader', Err.NOT_LEADER)
      this.executor.cancel(this.reportTimer)
      this.reportTimer = null
      this.reply(this.leaderCommand?.request, err)
      this.leaderCommand = null
      for (const request of this.commands.splice(0)) { this.reply(request, err) }
      return
    }
    this.executor.enqueue(() => this.pumpLeader())
  }

  pumpLeader() {
    if (this.stopped || this.fatalError || this.state !== LEADER) { return }
    if (this.leaderCommand) {
      if (this.leaderCommand.term !== this.term) { return }
      if (this.leaderCommand.phase === PHASE_CMD && this.pendingCommand?.cmdSeq === this.leaderCommand.cmdSeq) {
        this.leaderCommand.phase = PHASE_DECISION
        this.awaitDecision()
      } else if (this.leaderCommand.phase === PHASE_SYNC && this.leaderCommand.syncSeq !== null &&
          this.appliedSeq >= this.leaderCommand.syncSeq && this.pendingCommit === null) {
        this.leaderCommand = null
        this.pumpLeader()
      }
      return
    }
    // The election no-op must be committed and applied before resuming protocol work.
    if (this.commitTerm !== this.term || this.appliedSeq < this.commitSeq ||
        this.pendingApply !== null || this.pendingCommit !== null) { return }
    if (this.repairState !== Err.REPAIR_NONE) {
      for (const request of this.commands.splice(0)) { this.reply(request, this.repairError()) }
      return
    }
    if (this.pendingCommand !== null) {
      this.leaderCommand = { term: this.term, cmdSeq: this.pendingCommand.cmdSeq, request: null, phase: PHASE_DECISION }
      this.awaitDecision()
      return
    }
    if (this.finishDrain()) { return }
    const command = this.nextCommand()
    if (!command) { return }
    this.appendCommand(command)
  }

  applyBlocked() { return false }
  applyControl() { return false }

  applyNextReady() {
    if (this.stopped || this.fatalError || this.pendingApply !== null ||
        this.pendingCommit !== null || this.applyBlocked()) { return }
    while (this.appliedSeq < this.commitSeq) {
      const seq = this.appliedSeq + 1n
      const record = this.entry(seq)
      if (!record) { throw failure(`apply entry ${seq} not found`, Err.MONSTER_CORRUPT) }
      const hash = utilm.digestEntry(record.term, record.entry)
      if (record.entry.length === 0) {
        if (seq === 0n) {
          this.execute(record, seq, hash, null)
          return
        }
        this.advanceApplied(seq, hash)
      } else {
        const entry = utilm.decodeEntry(record.entry)
        if (this.applyControl(record, seq, hash, entry)) { return }
        if (entry.type === 'cmd') {
          if (this.draining) { this.finishDrain(); return }
          if (this.repairState !== Err.REPAIR_NONE) { this.fatal(this.repairError()); return }
          utilm.validateCmdEntry(this, entry, seq)
          if (this.pendingCommand !== null) {
            throw failure('CMD entry while another CMD is pending', Err.MONSTER_CORRUPT)
          }
          this.execute(record, seq, hash, entry)
          return
        }
        if (!this.applySync(entry, seq, hash)) { return }
        if (this.fatalError) { return }
      }
      this.prune()
      if (this.finishDrain()) { return }
    }
    this.pumpLeader()
    this.finishDrain()
  }

  recordApply(receipt, outcomes) {
    sql.copyApplyInto(this.store.db, receipt)
  }

  recordStagedApply(receipt, outcomes) {
    sql.recordStagedApply(this.store.db, receipt)
  }

  recordCommitReceipt(receipt) {
    sql.commitApplyReceipt(this.store.db, receipt)
  }

  receiveApply(reply) {
    const pending = this.pendingApply
    if (!pending || reply.cid !== pending.cid || reply.tickCount !== pending.tickCount) {
      throw failure('Apply reply has no matching request', Err.MONSTER_ILLEGAL)
    }
    if (reply.type === 'err') {
      const error = errorFromWire(reply.error ?? reply)
      if (!pending.scrub || error.code !== Err.REPAIR_OUTSIDE) { throw error }
      this.writeOne(`UPDATE monsterft_meta SET repair_state = ${Err.REPAIR_OUTSIDE} WHERE id = 1`, [], 'write repair')
      this.repairState = Err.REPAIR_OUTSIDE
      if (this.state === LEADER) { this.follower() }
      this.fatal(error)
      return
    }
    const receipt = sql.validateReceipt(reply.receipt)
    util.validate(util.schemas.digest, reply.patchsetHash, 'Apply patchsetHash', Err.RPC_ILLEGAL)
    const patchsetHash = utilm.asBuffer(reply.patchsetHash)
    if (receipt.seq === 0n) {
      if (!utilm.asBuffer(receipt.local_digest).equals(Buffer.alloc(util.HASH_BYTES))) {
        throw failure('Apply setup receipt digest is not zero', Err.MONSTER_CORRUPT)
      }
      if (!patchsetHash.equals(Buffer.alloc(util.HASH_BYTES))) {
        throw failure('Apply setup patchset hash is not zero', Err.MONSTER_CORRUPT)
      }
    }
    if (receipt.seq !== pending.seq) {
      throw failure('Apply receipt sequence does not match execution', Err.MONSTER_ILLEGAL)
    }
    if (!utilm.asBuffer(receipt.entry_hash).equals(pending.hash)) {
      throw failure('Apply receipt entry hash does not match execution', Err.MONSTER_ILLEGAL)
    }
    util.validate(utilm.monsterSchemas.outcomes, reply.outcomes, 'Apply outcomes', Err.RPC_ILLEGAL)
    if (reply.outcomes.length !== pending.count) {
      throw failure('Apply outcome count does not match execution', Err.MONSTER_ILLEGAL)
    }
    if (receipt.seq > 0n) {
      if ((pending.scrub || pending.repairComplete !== null) &&
          !patchsetHash.equals(utilm.EMPTY_PATCHSET_HASH)) {
        throw failure('Apply internal command patchset hash is not empty', Err.MONSTER_ILLEGAL)
      }
      const expected = utilm.digestWireCmd(pending.term, receipt.seq, patchsetHash, reply.outcomes)
      if (!utilm.asBuffer(receipt.local_digest).equals(expected)) {
        throw failure('Apply receipt digest does not match execution outcomes', Err.MONSTER_ILLEGAL)
      }
    }
    if (pending.replay) {
      this.pendingApply = null
      if (!this.pendingCommand || this.pendingCommand.cmdSeq !== receipt.seq ||
          !utilm.asBuffer(receipt.local_digest).equals(this.pendingCommand.localDigest)) {
        this.rollbackApply({ cmdSeq: receipt.seq, entryHash: pending.hash, staged: true, committed: false })
        throw failure('replayed CMD digest differs from pending CMD', Err.MONSTER_CORRUPT)
      }
      this.pendingCommand.staged = true
      this.applyNextReady()
      return
    }
    if (receipt.seq === 0n) {
      this.recordApply(receipt, reply.outcomes)
      this.appliedSeq = receipt.seq
      this.pendingApply = null
    } else {
      this.recordStagedApply(receipt, reply.outcomes)
      this.appliedSeq = receipt.seq
      this.pendingApply = null
      const isInternal = pending.scrub !== null || pending.repairComplete !== null
      this.pendingCommand = {
        cmdSeq: receipt.seq, entryHash: pending.hash,
        localDigest: utilm.asBuffer(receipt.local_digest), scrub: pending.scrub,
        repairComplete: pending.repairComplete,
        outcomes: isInternal ? null : reply.outcomes,
        staged: true, committed: false,
      }
      if (this.leaderCommand?.cmdSeq === receipt.seq) { this.leaderCommand.outcomes = reply.outcomes }
      this.event('cmd', { cmdSeq: receipt.seq, cmdCount: pending.scrub || pending.repairComplete ? 0 : pending.count })
      this.announceOutcome()
    }
    this.prune()
    this.applyNextReady()
  }

  receiveApplyCommit(reply) {
    const pending = this.pendingCommit
    if (!pending || reply.cid !== pending.cid || reply.tickCount !== pending.tickCount) {
      throw failure('Apply commit reply has no matching request', Err.MONSTER_ILLEGAL)
    }
    if (reply.type === 'err') {
      const error = errorFromWire(reply.error ?? reply)
      this.pendingCommit = null
      if (pending.reply) { this.reply(pending.reply.request, error) }
      throw error
    }
    const receipt = {
      seq: pending.seq,
      entry_hash: pending.entryHash,
      local_digest: pending.localDigest,
    }
    this.recordCommitReceipt(receipt)
    if (this.pendingCommand?.cmdSeq === pending.seq) {
      this.pendingCommand.staged = false
      this.pendingCommand.committed = true
    }
    this.pendingCommit = null
    if (pending.reply) {
      this.reply(pending.reply.request, null, pending.reply.cmdSeq, pending.reply.outcomes)
    }
    this.prune()
    this.applyNextReady()
    this.pumpLeader()
    this.finishDrain()
  }

  receiveApplyRollback(reply) {
    if (reply.type === 'err') {
      throw errorFromWire(reply.error ?? reply)
    }
  }

  submit(clientId, items) {
    const request = { to: 'gate', clientId, items, replied: false }
    try {
      this.available()
      if (utilm.commandBytes(items, this.nodes) > maxFrameBytes()) {
        throw failure('command items are illegal', Err.RPC_ILLEGAL)
      }
      if (this.state !== LEADER && this.leader === null) {
        throw failure('forward no leader', Err.NO_LEADER)
      }
    } catch (err) { this.reply(request, err); return }
    if (this.state === LEADER) {
      if (this.commands.length >= this.maxCommands) {
        this.reply(request, failure('leader command queue is full', Err.SEND_ERROR))
        return
      }
      this.commands.push(request)
      this.pumpLeader()
    } else {
      if (this._forwarded >= this.maxRequests) {
        this.reply(request, failure('forwarded command request queue is full', Err.SEND_ERROR))
        return
      }
      this._forwarded++
      let settled = false
      const onReply = (err, reply) => {
        if (!settled) { settled = true; this._forwarded = Math.max(0, this._forwarded - 1) }
        if (err) {
          // This stack came from another node.
          if (!request.replied) {
            request.replied = true
            this.output('gate', { type: 'err', clientId: request.clientId, ...errorToWire(err, typeof reply?.stack === 'string') })
          }
        } else { this.reply(request, null, reply.cmdSeq, reply.results) }
      }
      const validateReply = (reply) => {
        if (reply.type === 'err') { return true }
        utilm.validateCommandResult(reply, items.length, Err.RPC_ILLEGAL)
        return true
      }
      this.request(this.leader, { type: 'fwd_cmd', term: this.term, items },
        this.opts.appendTimeout, onReply, validateReply,
        failure('fwd_cmd timeout', Err.APPEND_TIMEOUT))
    }
  }

  receive(from, msg) {
    if (super.receive(from, msg)) { return }
    if (msg.type === 'fwd_cmd') {
      if (!util.isCid(msg.cid)) {
        this.warn(failure(`fwd_cmd from ${from} cid is illegal`, Err.RPC_ILLEGAL))
        return
      }
      const request = { to: from, cid: msg.cid, items: msg.items, replied: false }
      try {
        util.validate(utilm.monsterSchemas.forwarded, msg, 'forward CMD')
        if (utilm.commandBytes(msg.items, this.nodes) > maxFrameBytes()) {
          throw failure('forward CMD illegal', Err.RPC_ILLEGAL)
        }
        if (this.state !== LEADER) { throw failure('node not leader', Err.NOT_LEADER) }
        if (msg.term !== this.term) { throw failure('node term different', Err.TERM_DIFF) }
        this.available()
        if (this.commands.length >= this.maxCommands) {
          throw failure('leader command queue is full', Err.SEND_ERROR)
        }
      } catch (err) { this.reply(request, err); this.warn(err); return }
      this.commands.push(request)
      this.pumpLeader()
    } else if (msg.type === MONSTER_OUTCOME_REQUEST) {
      try { utilm.validateOutcomeRequestMsg(msg) } catch (err) { this.warn(err); return }
      if (this.pendingCommand?.cmdSeq === msg.cmdSeq) {
        this.send(from, { type: MONSTER_OUTCOME, cmdSeq: msg.cmdSeq, digest: this.pendingCommand.localDigest })
      }
    } else if (msg.type === MONSTER_OUTCOME) {
      try { utilm.validateOutcomeMsg(msg) } catch (err) { this.warn(err); return }
      if (this.state === LEADER &&
          (this.pendingCommand?.cmdSeq === msg.cmdSeq || this.pendingApply?.seq === msg.cmdSeq)) {
        this.rememberReport(from, msg.digest)
      }
    } else {
      this.warn(failure(`unknown message type '${msg.type}' from ${from}`, Err.RPC_ILLEGAL))
    }
  }
}

export { MonsterEngine }

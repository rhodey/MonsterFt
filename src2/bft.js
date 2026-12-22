import crypto from 'node:crypto'
import * as Err from './error.js'
import * as util from './util.js'
import * as C from './crypto.js'

const REPLICA = 'replica'
const VIEW_CHANGE = 'view_change'
const LEADER = 'leader'

function randomCid() {
  return (crypto.randomBytes(8).readBigUInt64BE(0) % util.MAX_UINT64) + 1n
}

function sameHighQcRef(a, b) {
  if (a === null && b === null) { return true }
  if (a === null || b === null) { return false }
  return a[0] === b[0] && a[1] === b[1] && util.asBuffer(a[2]).equals(util.asBuffer(b[2]))
}

function sameQcSignatures(a, b) {
  if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) { return false }
  for (let i = 0; i < a.length; i++) {
    const ai = a[i]
    const bi = b[i]
    if (!Array.isArray(ai) || !Array.isArray(bi) || ai.length !== 2 || bi.length !== 2) { return false }
    if (ai[0] !== bi[0] || !(ai[1] instanceof Uint8Array) || !(bi[1] instanceof Uint8Array)) { return false }
    if (!util.asBuffer(ai[1]).equals(util.asBuffer(bi[1]))) { return false }
  }
  return true
}

// Layer 1: 2-round Ed25519 Quorum-Certificate BFT consensus & log replication.
// Synchronous inside a single Executor turn + DB1 SQLite transaction.
// Upper layers (MonsterEngine, RepairEngine) extend this class and override
// hooks (`onPrepared`, `onCommitted`, `onCaughtUp`, `onNoQuorum`, `onLeaderChanged`).
class BftEngine {
  constructor(host, opts = {}) {
    this.host = host
    this.id = host.id
    this.nodes = host.nodes
    this.pubKeys = host.pubKeys
    this.clusterId = C.clusterId(this.pubKeys)
    this.secretKey = host.secretKey
    this.store = host.store
    this.log = host.store.log
    this.executor = host.executor
    this.opts = util.normalizeBftOptions(opts)
    this.quorum = util.validateQuorum(this.nodes.length, opts.quorum ?? util.defaultQuorum(this.nodes.length))
    this.f = util.crashTolerance(this.nodes.length, this.quorum)
    this.b = util.byzantineTolerance(this.nodes.length, this.quorum)

    const st = this.log.state
    if (st.lockedQc !== null && !C.verifyPrepareQc(st.lockedQc, this.pubKeys, this.quorum)) {
      throw new Err.ErrorWithCode('stored locked_qc failed verification', Err.LOG_CORRUPT)
    }
    if (st.commitSeq >= 0n) {
      if (!st.commitQc || st.commitQc.seq !== st.commitSeq || st.commitQc.view !== st.commitView ||
          !C.verifySyncQc(st.commitQc, this.pubKeys, this.quorum)) {
        throw new Err.ErrorWithCode('stored commit_qc failed verification', Err.LOG_CORRUPT)
      }
    } else if (st.commitQc !== null) {
      throw new Err.ErrorWithCode('stored commit_qc present with commitSeq -1', Err.LOG_CORRUPT)
    }
    if (st.lastTimeoutQc !== null && !C.verifyTimeoutQc(st.lastTimeoutQc, this.pubKeys, this.quorum)) {
      throw new Err.ErrorWithCode('stored last_timeout_qc failed verification', Err.LOG_CORRUPT)
    }
    if (st.highestCommitQc !== null && st.highestCommitQc !== undefined &&
        !C.verifySyncQc(st.highestCommitQc, this.pubKeys, this.quorum)) {
      throw new Err.ErrorWithCode('stored highest_commit_qc failed verification', Err.LOG_CORRUPT)
    }
    if (st.timeoutVote !== null && st.timeoutVote !== undefined) {
      const tv = st.timeoutVote
      const selfPk = this.pubKeys.get(this.id)
      const validHigh = tv.highQc === null ||
        (C.verifyPrepareQc(tv.highQc, this.pubKeys, this.quorum) && tv.highQc.view <= tv.view)
      if (!validHigh || !selfPk ||
          !C.verifyTimeoutVote(tv.view, C.highQcRef(tv.highQc), tv.sig, selfPk, this.clusterId)) {
        throw new Err.ErrorWithCode('stored timeout_vote failed verification', Err.LOG_CORRUPT)
      }
    }

    this.view = st.currentView
    this.commitSeq = st.commitSeq
    this.commitView = st.commitView
    this.commitQc = st.commitQc
    this.highestSeenCommitQc = (st.highestCommitQc &&
      (!st.commitQc || st.highestCommitQc.seq > st.commitQc.seq ||
        (st.highestCommitQc.seq === st.commitQc.seq && st.highestCommitQc.view > st.commitQc.view)))
      ? st.highestCommitQc
      : st.commitQc
    this.lockedQc = st.lockedQc
    this.allowNullDigest = true

    const initialLeader = util.leaderOf(this.nodes, this.view)
    if (st.timeoutView >= this.view) {
      this.state = VIEW_CHANGE
      this.leader = null
    } else {
      this.state = initialLeader === this.id ? LEADER : REPLICA
      this.leader = initialLeader
    }

    this.activeProposal = null // leader's in-flight slot { view, seq, entryView, prevHash, prevDigest, entry, entryHash, parentQc, newView, sig, prepareSigs, prepareQc, syncVotes, syncByDigest, retryTimer }
    this.lastTimeoutQc = st.lastTimeoutQc ?? null // persisted TimeoutQC (gossiped & restored across restarts)
    this.lastHighEntry = null
    if (st.lastHighEntry !== null && st.lastHighEntry !== undefined) {
      // F-12: Fail closed with LOG_CORRUPT on corrupt persisted last_high_entry (matching Db1Scrubber).
      const hqc = this.lastTimeoutQc?.highQc ?? null
      if (!hqc || !util.isView(st.lastHighEntry.entryView) || !(st.lastHighEntry.entry instanceof Uint8Array)) {
        throw new Err.ErrorWithCode('stored last_high_entry is corrupt', Err.LOG_CORRUPT)
      }
      const buf = util.asBuffer(st.lastHighEntry.entry)
      const h = C.entryHash(hqc.seq, st.lastHighEntry.entryView, hqc.prevHash, hqc.prevDigest, buf)
      if (!h.equals(util.asBuffer(hqc.entryHash))) {
        throw new Err.ErrorWithCode('stored last_high_entry hash mismatch', Err.LOG_CORRUPT)
      }
      this.lastHighEntry = { entryView: st.lastHighEntry.entryView, entry: Buffer.from(buf) }
    }
    this.pendingNewView = (this.state === LEADER && this.commitView < this.view &&
      this.lastTimeoutQc && this.lastTimeoutQc.view + 1n === this.view)
      ? { view: this.view, timeoutQc: this.lastTimeoutQc, highEntry: this.lastHighEntry }
      : null
    this.lastSyncVote = null // { view, seq, entryHash, localDigest, sig } for idempotent retry
    // S-4: Restore persisted immutable TimeoutVote(v) so crash-restart in VIEW_CHANGE(v) can never equivocate!
    this._sentTimeoutVote = (st.timeoutVote && st.timeoutVote.view === this.view)
      ? { view: st.timeoutVote.view, highQc: st.timeoutVote.highQc ?? null, sig: Buffer.from(util.asBuffer(st.timeoutVote.sig)) }
      : null
    this._pendingPrepareQc = null // S-1 + P-3: verified PrepareQC waiting for pulled Propose / async Apply
    this._lastProposeReq = null // S-1: per-(view, seq, entryHash) throttle timestamp for propose_req
    this.currentViewTimeouts = new Map() // from -> { ref, sig, highQc, highEntry } for this.view (<= N entries)
    this.futureTimeouts = new Map() // from -> { view, ref, sig, highQc, highEntry } highest future view per peer (<= N entries)
    this.timeoutRetryTimer = null
    this.viewTimer = null
    this.heartbeatTimer = null
    this._exileAdvanceTimer = null
    this._exileAdvanceDueMs = null // S-7: earliest scheduled exile-advance deadline (rescheduled if earlier peer arrives)
    this._exiledPeers = new Map() // peerId -> { firstSeenMs, lastSeenMs, count }
    this._peerExileBackoff = new Map() // P-2: cluster-wide per-peer backoff { count, nextAllowedMs }
    this._pendingExileAdvance = false
    this._pendingExilePeer = null
    this.heartbeatAcks = new Map() // S-10: peerId -> { ts, applying } of last heartbeat_ack in current view
    this._lockedPrepareAt = 0
    this._lockedApplyDoneAt = null
    this.peerSeen = new Map() // peerId -> timems of last valid signed message
    this.catchup = null // backward hash-chain catch-up state
    this.nextCid = randomCid()
    this.lastChange = null
    this.stopped = false
  }

  get now() { return this.executor.timems }
  get seq() { return this.log.seq }
  get replicas() {
    if (this.state !== LEADER) { return [] }
    return this.nodes.filter((id) =>
      id !== this.id && this.now - (this.peerSeen.get(id) ?? -Infinity) < this.opts.viewTimeout,
    )
  }

  nextRpcCid() {
    const cid = this.nextCid
    this.nextCid = cid === util.MAX_UINT64 ? 1n : cid + 1n
    return cid
  }

  send(to, message) {
    this.host.output(to, { ...message, from: this.id })
  }

  broadcast(message) {
    const framed = { ...message, from: this.id }
    for (const peer of this.nodes) {
      if (peer !== this.id) { this.host.output(peer, framed) }
    }
  }

  warn(err) { this.host.warn(Err.wrapError(err)) }

  _warnRpc(message, code = Err.RPC_ILLEGAL) {
    this.warn(new Err.ErrorWithCode(message, code))
  }

  status() {
    return {
      state: this.state,
      leader: this.leader,
      view: this.view,
      seq: this.seq,
      commitSeq: this.commitSeq,
      commitView: this.commitView,
      replicas: this.replicas,
    }
  }

  emitChange() {
    const st = this.status()
    const prev = this.lastChange
    if (prev && prev.state === st.state && prev.leader === st.leader &&
        prev.view === st.view && prev.seq === st.seq &&
        prev.commitSeq === st.commitSeq && prev.commitView === st.commitView &&
        prev.replicas.length === st.replicas.length &&
        prev.replicas.every((id, i) => id === st.replicas[i])) {
      return
    }
    this.lastChange = st
    this.host.emitEvent('change', st)
  }

  // --- Overridable hooks for Layer 2 (MonsterEngine) & Layer 3 (RepairEngine) ---
  onPrepared(row, prepareQc) {
    // Standalone Layer 1 default: immediately sign Commit/SyncVote with localDigest = null.
    this.submitSyncVote(prepareQc.view, row.seq, row.entryHash, null)
  }

  onCommitted(_row, _syncQc, _disagree) {}
  onCaughtUp(_targetQc) {}
  onNoQuorum(_proof) {}
  onReplicationForgotten() {}
  onLeaderChanged() {}
  nextEntryToPropose() { return null }
  onProposeRejected() {}
  isValidProposedEntry(_msg, _entryBuf, _isLockedReproposal) { return true }
  canAcceptPreparePull() { return true }
  hasStalledClientWork() { return false }
  isApplyingPrepared() { return false }
  canVoluntaryViewAdvance() { return true }

  // --- Lifecycle ---
  start() {
    if (this.stopped) { return }
    // C-11: Resume backward catch-up on restart if persisted highest_commit_qc is ahead of commitSeq.
    const pendingCatchupQc = (this.highestSeenCommitQc && this.highestSeenCommitQc.seq > this.commitSeq &&
      (this.allowNullDigest || this.highestSeenCommitQc.localDigest !== null))
      ? this.highestSeenCommitQc
      : null
    if (this.log.state.timeoutView >= this.view) {
      this._triggerTimeout(this.view)
      if (!this.stopped && pendingCatchupQc && this.commitSeq < pendingCatchupQc.seq) {
        this._startCatchup(pendingCatchupQc, null)
      }
      return
    }
    this._armViewTimer(this.opts.viewTimeout)
    if (this.state === LEADER) {
      this._armHeartbeatTimer()
      this.onLeaderChanged()
      if (pendingCatchupQc) { this._startCatchup(pendingCatchupQc, null) }
      this.pumpLeader()
    } else {
      this.onLeaderChanged()
      if (pendingCatchupQc) { this._startCatchup(pendingCatchupQc, null) }
    }
    this.emitChange()
  }

  stop() {
    this.stopped = true
    this._cancelActiveProposal()
    this._cancelCatchup()
    this.executor.cancel(this.viewTimer)
    this.executor.cancel(this.heartbeatTimer)
    this.executor.cancel(this.timeoutRetryTimer)
    this.executor.cancel(this._exileAdvanceTimer)
    this.viewTimer = null
    this.heartbeatTimer = null
    this.timeoutRetryTimer = null
    this._exileAdvanceTimer = null
    this._exileAdvanceDueMs = null
    this._exiledPeers.clear()
    this._peerExileBackoff.clear()
    this._pendingExileAdvance = false
    this._pendingExilePeer = null
    this._sentTimeoutVote = null
    this._pendingPrepareQc = null
    this._lastProposeReq = null
  }

  _armViewTimer(delay) {
    this.executor.cancel(this.viewTimer)
    this.viewTimer = this.executor.after(delay, () => {
      this.viewTimer = null
      if (!this.stopped) { this._triggerTimeout(this.view) }
    })
  }

  _armHeartbeatTimer() {
    this.executor.cancel(this.heartbeatTimer)
    if (this.state !== LEADER || this.stopped) {
      this.heartbeatTimer = null
      return
    }
    this.heartbeatTimer = this.executor.after(this.opts.heartbeatInterval, () => {
      if (this.stopped || this.state !== LEADER) { return }
      this._sendHeartbeat()
    }, this.opts.heartbeatInterval)
  }

  _cancelActiveProposal() {
    if (this.activeProposal?.retryTimer) {
      this.executor.cancel(this.activeProposal.retryTimer)
    }
    this.activeProposal = null
  }

  _cancelCatchup() {
    if (this.catchup?.timer) { this.executor.cancel(this.catchup.timer) }
    this.catchup = null
  }

  // --- Leader Proposal & Pumping ---
  canPropose() {
    return !this.stopped && this.state === LEADER &&
      this.activeProposal === null && this.catchup === null &&
      this.log.state.timeoutView < this.view
  }

  pumpLeader() {
    if (!this.canPropose()) { return }

    // 1. Respect the highest uncommitted locked PrepareQC from either pendingNewView or local lockedQc.
    const nv = this.pendingNewView
    const nvHighQc = nv?.timeoutQc?.highQc ?? null
    let highestQc = nvHighQc
    if (this.lockedQc && C.qcRankCompare(this.lockedQc, highestQc) > 0) {
      highestQc = this.lockedQc
    }
    if (highestQc && highestQc.seq > this.commitSeq) {
      if (highestQc.seq > this.commitSeq + 1n) {
        // Leader itself is behind the locked slot; wait for catchup/timeout.
        return
      }
      // S-2: If leader restarted quickly in the same view after persisting lockedQc = PrepareQC(v, s),
      // never send an illegal lockQc with view === this.view; cleanly step down to view + 1 in 1 RTT
      // so the next leader finishes the locked entry via TimeoutQC(v).highQc with zero QC_INVALID warnings.
      if (highestQc.view >= this.view) {
        this.broadcast({ type: 'view_advance', view: this.view })
        this._triggerTimeout(this.view)
        return
      }
      const localRow = this.log.get(highestQc.seq)
      const hqcHash = util.asBuffer(highestQc.entryHash)
      let src = (localRow && localRow.entryHash.equals(hqcHash)) ? localRow : null
      if (!src && nv?.highEntry && nvHighQc && util.asBuffer(nvHighQc.entryHash).equals(hqcHash)) {
        src = nv.highEntry
      }
      if (!src) { return }
      const lockQc = (nvHighQc && C.qcRankCompare(highestQc, nvHighQc) === 0) ? null : highestQc
      this._proposeSlot(highestQc.seq, src.entryView, src.entry, nv?.timeoutQc ?? null, lockQc)
      return
    }

    // 2. Genesis (seq === 0n) or post-view-change no-op so commitView === view.
    //    These payloads are deterministic (empty Buffer), so a fast-restarted leader that
    //    persisted voted_* for this exact no-op can safely re-propose it; only rotate if
    //    voted_* recorded a different (unrecoverable) hash for that slot.
    if (this.commitSeq < 0n) {
      if (this._proposeSlot(0n, this.view, Buffer.alloc(0), nv?.timeoutQc ?? null) === null) {
        this._triggerTimeout(this.view)
      }
      return
    }
    if (this.commitView < this.view) {
      if (this._proposeSlot(this.commitSeq + 1n, this.view, Buffer.alloc(0), nv?.timeoutQc ?? null) === null) {
        this._triggerTimeout(this.view)
      }
      return
    }

    // H-1: If leader crashed and restarted quickly after persisting voted_* in this view
    // before PrepareQC formed (for a non-noop command/scrub/repair_begin lost in RAM),
    // cleanly step down to view + 1 in 1 RTT instead of stalling writes forever.
    const st = this.log.state
    if (st.votedView === this.view && st.votedSeq > this.commitSeq) {
      this.broadcast({ type: 'view_advance', view: this.view })
      this._triggerTimeout(this.view)
      return
    }

    // P-2 Option A: If an exiled peer persisted timeout_view === this.view past grace,
    // step down cleanly between slots so it rejoins view + 1 as a full voter.
    if (this._pendingExileAdvance && this.canVoluntaryViewAdvance()) {
      this._executeExileAdvance()
      return
    }

    // 3. Upper-layer queued entry (CMD, scrub, repair_begin).
    const next = this.nextEntryToPropose()
    if (next !== null) {
      const proposed = this._proposeSlot(this.commitSeq + 1n, this.view, next, nv?.timeoutQc ?? null)
      if (proposed === null) {
        this.onProposeRejected()
      }
    }
  }

  proposeEntry(entryBuffer) {
    if (!this.canPropose()) {
      throw new Err.ErrorWithCode('leader cannot propose right now', Err.NOT_LEADER)
    }
    if (this.commitView < this.view) {
      throw new Err.ErrorWithCode('leader has not committed in current view', Err.NOT_COMMIT)
    }
    return this._proposeSlot(
      this.commitSeq + 1n, this.view, util.asBuffer(entryBuffer), this.pendingNewView?.timeoutQc ?? null,
    )
  }

  _proposeSlot(seq, entryView, entry, newViewQc, lockQc = null) {
    const prevRow = seq === 0n ? null : this.log.get(seq - 1n)
    if (seq > 0n && !prevRow) {
      throw new Err.ErrorWithCode(`missing predecessor row at ${seq - 1n}`, Err.LOG_CORRUPT)
    }
    const prevHash = prevRow ? prevRow.entryHash : util.ZERO_HASH
    const prevDigest = seq === 0n
      ? util.ZERO_HASH
      : (this.commitQc?.localDigest ?? util.ZERO_HASH)
    const entryBuf = Buffer.from(util.asBuffer(entry))
    const hashOfEntry = C.entryHash(seq, entryView, prevHash, prevDigest, entryBuf)

    // Non-equivocation and lock self-check before signing.
    const st = this.log.state
    if (st.timeoutView >= this.view) { return null }
    let unlockQc = null
    if (this.lockedQc !== null && this.lockedQc.seq === seq) {
      const matchesLock = hashOfEntry.equals(util.asBuffer(this.lockedQc.entryHash))
      const unlocked = Boolean(
        newViewQc?.highQc &&
        newViewQc.highQc.seq === seq &&
        newViewQc.highQc.view > this.lockedQc.view &&
        hashOfEntry.equals(util.asBuffer(newViewQc.highQc.entryHash)),
      )
      if (!matchesLock && !unlocked) { return null }
      if (unlocked) { unlockQc = newViewQc.highQc }
    }
    if (st.votedView === this.view && st.votedSeq === seq &&
        st.votedHash && !st.votedHash.equals(hashOfEntry)) {
      return null
    }

    this.log.putEntry({
      seq, entryView, prevHash, prevDigest, entry: entryBuf, entryHash: hashOfEntry,
    })
    const myPrepSig = C.signPrepareVote(this.view, seq, prevHash, prevDigest, hashOfEntry, this.secretKey, this.clusterId)
    const statePatch = { votedView: this.view, votedSeq: seq, votedHash: hashOfEntry }
    if (unlockQc !== null) {
      // B1: Atomically advance lockedQc when overwriting bft_log[seq] with a higher-view unlock QC.
      this.lockedQc = unlockQc
      statePatch.lockedQc = unlockQc
    }
    this.log.saveState(statePatch)

    const parentQc = seq === 0n ? null : this.commitQc
    const proposal = {
      view: this.view,
      seq,
      entryView,
      prevHash,
      prevDigest,
      entry: entryBuf,
      entryHash: hashOfEntry,
      parentQc,
      newView: newViewQc ?? null,
      lockQc: (lockQc && lockQc.view < this.view) ? lockQc : null,
      prepareSigs: new Map([[this.id, myPrepSig]]),
      prepareQc: null,
      syncVotes: new Map(), // id -> { digestKey, localDigest, sig }
      syncByDigest: new Map(), // digestKey -> Map(id -> sig)
      noQuorumSent: false,
      retryTimer: null,
    }
    this.activeProposal = proposal
    this._broadcastProposal(proposal)
    proposal.retryTimer = this.executor.after(this.opts.retryMs, () => {
      if (this.stopped || this.activeProposal !== proposal) { return }
      if (proposal.prepareQc === null) {
        this._broadcastProposal(proposal)
      } else {
        this.broadcast({ type: 'prepare', prepareQc: proposal.prepareQc })
      }
    }, this.opts.retryMs)
    this.emitChange()
    return seq
  }

  _proposalMessage(p) {
    return {
      type: 'propose',
      view: p.view,
      seq: p.seq,
      entryView: p.entryView,
      prevHash: p.prevHash,
      prevDigest: p.prevDigest,
      entry: p.entry,
      entryHash: p.entryHash,
      parentQc: p.parentQc,
      newView: p.newView,
      ...(p.lockQc ? { lockQc: p.lockQc } : {}),
    }
  }

  _broadcastProposal(p) {
    this.broadcast(this._proposalMessage(p))
  }

  _sendHeartbeat() {
    this.broadcast({
      type: 'heartbeat',
      view: this.view,
      commitSeq: this.commitSeq,
      commitQc: this.commitQc,
    })
  }

  // --- Inbound Cluster Message Dispatch ---
  onMessage(msg) {
    if (this.stopped) { return }
    if (!msg || typeof msg !== 'object' || typeof msg.type !== 'string' || typeof msg.from !== 'string') {
      this._warnRpc('cluster message envelope is illegal')
      return
    }
    if (msg.from === this.id || !this.pubKeys.has(msg.from)) {
      this._warnRpc(`cluster message from unknown or self sender '${msg.from}'`)
      return
    }
    switch (msg.type) {
      case 'propose': return this._onPropose(msg)
      case 'propose_req': return this._onProposeReq(msg)
      case 'prepare_vote': return this._onPrepareVote(msg)
      case 'prepare': return this._onPrepare(msg)
      case 'sync_vote': return this._onSyncVote(msg)
      case 'commit': return this._onCommit(msg)
      case 'no_quorum': return this._onNoQuorum(msg)
      case 'timeout': return this._onTimeout(msg)
      case 'new_view': return this._onNewView(msg)
      case 'view_advance': return this._onViewAdvance(msg)
      case 'heartbeat': return this._onHeartbeat(msg)
      case 'heartbeat_ack': return this._onHeartbeatAck(msg)
      case 'catchup_req': return this._onCatchupReq(msg)
      case 'catchup_res': return this._onCatchupRes(msg)
      default: return this.onExtensionMessage(msg)
    }
  }

  onExtensionMessage(msg) {
    this._warnRpc(`unknown message type '${msg.type}' from ${msg.from}`)
  }

  _markSeen(from) {
    this.peerSeen.set(from, this.now)
  }

  // --- Round 1: Propose & PrepareVote ---
  _onPropose(msg) {
    if (!util.isView(msg.view) || msg.view >= util.MAX_INT || !util.isNonNegSeq(msg.seq) ||
        !util.isView(msg.entryView) ||
        !util.isHash(msg.prevHash) || !util.isHash(msg.prevDigest) || !util.isHash(msg.entryHash) ||
        !(msg.entry instanceof Uint8Array)) {
      this._warnRpc(`propose from ${msg.from} has illegal fields`)
      return
    }
    if (msg.entryView > msg.view) {
      this._warnRpc(`propose from ${msg.from} has entryView ${msg.entryView} > view ${msg.view}`)
      return
    }
    if (msg.from !== util.leaderOf(this.nodes, msg.view)) {
      this._warnRpc(`propose from non-leader ${msg.from} for view ${msg.view}`)
      return
    }

    const entryBuf = util.asBuffer(msg.entry)
    const computed = C.entryHash(msg.seq, msg.entryView, msg.prevHash, msg.prevDigest, entryBuf)
    if (!computed.equals(util.asBuffer(msg.entryHash))) {
      this._warnRpc(`propose entryHash mismatch from ${msg.from}`)
      return
    }

    // Validate newView TimeoutQC if supplied or required for view > 0.
    let validNewView = null
    if (msg.newView !== null && msg.newView !== undefined) {
      if (msg.view === 0n || msg.newView.view !== msg.view - 1n ||
          !C.verifyTimeoutQc(msg.newView, this.pubKeys, this.quorum)) {
        this._warnRpc(`invalid newView TimeoutQC in propose from ${msg.from}`, Err.QC_INVALID)
        return
      }
      validNewView = msg.newView
    }

    // Validate parentQc for seq > 0 (S-13: require exact kind + signatures match before skipping Ed25519 verify).
    if (msg.seq > 0n) {
      const pqc = msg.parentQc
      const matchesLocalCommit = Boolean(
        pqc && this.commitQc &&
        pqc.kind === 'sync' &&
        pqc.seq === this.commitSeq &&
        pqc.view === this.commitQc.view &&
        util.isHash(pqc.entryHash) &&
        util.asBuffer(pqc.entryHash).equals(util.asBuffer(this.commitQc.entryHash)) &&
        ((pqc.localDigest === null && this.commitQc.localDigest === null) ||
          (util.isHash(pqc.localDigest) && this.commitQc.localDigest !== null &&
            util.asBuffer(pqc.localDigest).equals(util.asBuffer(this.commitQc.localDigest)))) &&
        sameQcSignatures(pqc.signatures, this.commitQc.signatures),
      )
      if (!pqc || pqc.seq !== msg.seq - 1n || pqc.view > msg.view ||
          (!this.allowNullDigest && pqc.localDigest === null) ||
          (!matchesLocalCommit && !C.verifySyncQc(pqc, this.pubKeys, this.quorum))) {
        this._warnRpc(`invalid parentQc in propose from ${msg.from}`, Err.QC_INVALID)
        return
      }
    } else if (entryBuf.length !== 0) {
      this._warnRpc(`genesis propose from ${msg.from} must have empty payload`)
      return
    }

    // Validate optional lockQc (used when leader re-proposes its own lockedQc that outranks newView.highQc).
    let validLockQc = null
    if (msg.lockQc !== null && msg.lockQc !== undefined) {
      if (!C.verifyPrepareQc(msg.lockQc, this.pubKeys, this.quorum) ||
          msg.lockQc.view >= msg.view ||
          msg.lockQc.seq !== msg.seq ||
          !util.asBuffer(msg.lockQc.entryHash).equals(util.asBuffer(msg.entryHash))) {
        this._warnRpc(`invalid lockQc in propose from ${msg.from}`, Err.QC_INVALID)
        return
      }
      validLockQc = msg.lockQc
    }

    const matchingPendingPrepare = (this._pendingPrepareQc &&
      this._pendingPrepareQc.view === msg.view &&
      this._pendingPrepareQc.seq === msg.seq &&
      util.asBuffer(this._pendingPrepareQc.entryHash).equals(computed))
      ? this._pendingPrepareQc
      : null

    // Re-proposals of a locked PrepareQC preserve original entryView; fresh proposals must use msg.view.
    const isLockedReproposal = Boolean(
      (validNewView?.highQc && validNewView.highQc.seq === msg.seq &&
        util.asBuffer(msg.entryHash).equals(util.asBuffer(validNewView.highQc.entryHash))) ||
      (validLockQc !== null) ||
      (matchingPendingPrepare !== null) ||
      (this.lockedQc && this.lockedQc.seq === msg.seq &&
        util.asBuffer(msg.entryHash).equals(util.asBuffer(this.lockedQc.entryHash))),
    )
    if (!isLockedReproposal && msg.entryView !== msg.view) {
      this._warnRpc(`propose from ${msg.from} has entryView ${msg.entryView} !== view ${msg.view}`)
      return
    }

    // Adopt higher view only with cryptographic justification (newView TimeoutQC or parentQc in msg.view).
    if (msg.view > this.view) {
      const justified = validNewView !== null || (msg.parentQc && msg.parentQc.view >= msg.view)
      if (!justified) { return }
      // M-5 + S-13 + F-02: Validate uncommitted newView.highQc entry availability before entering/gossiping new_view,
      // while allowing an honest leader's strictly higher lockQc (seq === hqc.seq && view > hqc.view) to supersede hqc!
      const hqc = validNewView?.highQc ?? null
      const matchedEntry = (hqc &&
        hqc.seq === msg.seq &&
        util.asBuffer(hqc.entryHash).equals(computed))
        ? { entryView: msg.entryView, entry: Buffer.from(entryBuf) }
        : null
      const supersededByLockQc = Boolean(
        validLockQc && hqc && validLockQc.seq === hqc.seq && validLockQc.view > hqc.view,
      )
      let skipNewViewGossip = false
      if (hqc) {
        if (hqc.seq === msg.seq && !util.asBuffer(hqc.entryHash).equals(computed) && !supersededByLockQc) {
          return
        }
        const resolved = matchedEntry ?? this._resolveVerifiedEntry(hqc, null)
        const coveredByParent = Boolean(msg.parentQc && msg.parentQc.seq >= hqc.seq)
        if (hqc.seq > this.commitSeq && !resolved && !coveredByParent && !supersededByLockQc) {
          this._warnRpc(`propose from ${msg.from} withheld highEntry for uncommitted newView highQc`)
          return
        }
        if (supersededByLockQc && !resolved) { skipNewViewGossip = true }
      }
      // S-06: Record verified parentQc BEFORE _enterView so gossiped new_view carries fresh commitQc!
      if (msg.seq > 0n) { this._noteVerifiedCommitQc(msg.parentQc) }
      this._enterView(msg.view, validNewView, matchedEntry, { skipGossip: skipNewViewGossip })
    } else if (msg.view < this.view) {
      return
    } else if (this.state === VIEW_CHANGE) {
      // Never exit VIEW_CHANGE or cancel timeoutRetryTimer for a view we already timed out of.
      if (this.log.state.timeoutView >= msg.view) { return }
      if (msg.view > 0n && validNewView === null && !(msg.parentQc && msg.parentQc.view >= msg.view)) {
        return
      }
      this.state = REPLICA
      this.leader = msg.from
      this.executor.cancel(this.timeoutRetryTimer)
      this.timeoutRetryTimer = null
    }

    this._markSeen(msg.from)

    // Advance commitSeq if parentQc proves seq - 1 is committed.
    if (msg.seq > 0n && msg.parentQc.seq > this.commitSeq) {
      const applied = this._tryApplyCommitQc(msg.parentQc, msg.from)
      if (!applied) { return } // Catching up; wait for catchup to finish.
    }

    // C-1: Already committed this slot? Ignore WITHOUT resetting viewTimer so a faulty leader
    // replaying old Propose messages cannot permanently freeze the cluster view.
    if (msg.seq <= this.commitSeq) {
      return
    }

    // Must extend commitSeq + 1 directly.
    if (msg.seq !== this.commitSeq + 1n) { return }

    // Never vote in a view we already timed out of.
    const st = this.log.state
    if (st.timeoutView >= msg.view) { return }

    // M-5: Also consult persisted lastTimeoutQc.highQc for this view when a leader omits msg.newView.
    const knownNewView = validNewView ??
      (this.lastTimeoutQc && this.lastTimeoutQc.view + 1n === msg.view ? this.lastTimeoutQc : null)

    // Reject proposals below knownNewView.highQc.seq (that QC proves this slot is already superseded/committed).
    if (knownNewView?.highQc && msg.seq < knownNewView.highQc.seq) { return }

    // Verify hash-chain continuity with committed predecessor.
    let expectedPrevHash = util.ZERO_HASH
    let expectedPrevDigest = util.ZERO_HASH
    if (this.commitSeq >= 0n) {
      const predRow = this.log.get(this.commitSeq)
      if (!predRow) {
        throw new Err.ErrorWithCode(`missing committed log row at ${this.commitSeq}`, Err.LOG_CORRUPT)
      }
      expectedPrevHash = predRow.entryHash
      expectedPrevDigest = this.commitQc.localDigest ?? util.ZERO_HASH
    }
    if (!util.asBuffer(msg.prevHash).equals(expectedPrevHash) ||
        !util.asBuffer(msg.prevDigest).equals(expectedPrevDigest)) {
      return
    }

    // Effective highest justified PrepareQC for this slot: prefer validLockQc when it outranks knownNewView.highQc (C-3, M-5).
    const bestQc = (validLockQc && (!knownNewView?.highQc || C.qcRankCompare(validLockQc, knownNewView.highQc) > 0))
      ? validLockQc
      : (knownNewView?.highQc ?? null)
    if (bestQc && bestQc.seq === msg.seq) {
      if (!util.asBuffer(msg.entryHash).equals(util.asBuffer(bestQc.entryHash))) {
        return
      }
    }

    // Safe locking rule: if locked on this slot, accept only matching entryHash OR
    // a valid higher-view unlock proof for the EXACT same slot (bestQc or verified same-view PrepareQC).
    let unlockQc = null
    if (this.lockedQc !== null && this.lockedQc.seq === msg.seq) {
      const matchesLock = util.asBuffer(msg.entryHash).equals(util.asBuffer(this.lockedQc.entryHash))
      const unlockedByBest = Boolean(
        bestQc &&
        bestQc.seq === msg.seq &&
        bestQc.view > this.lockedQc.view &&
        util.asBuffer(msg.entryHash).equals(util.asBuffer(bestQc.entryHash)),
      )
      const unlockedByPrepare = Boolean(
        matchingPendingPrepare &&
        matchingPendingPrepare.view > this.lockedQc.view,
      )
      if (!matchesLock && !unlockedByBest && !unlockedByPrepare) { return }
      if (unlockedByBest) { unlockQc = bestQc }
    } else if (bestQc && bestQc.seq === msg.seq && C.qcRankCompare(bestQc, this.lockedQc) > 0 &&
        computed.equals(util.asBuffer(bestQc.entryHash))) {
      unlockQc = bestQc
    }

    // Upper-layer payload validation BEFORE storing or signing PrepareVote (prevents 1-RTT crash!).
    if (!this.isValidProposedEntry(msg, entryBuf, isLockedReproposal)) {
      return
    }

    // Non-equivocation: never sign two distinct entryHashes for the same (view, seq).
    if (st.votedView === msg.view && st.votedSeq === msg.seq) {
      if (!st.votedHash || !st.votedHash.equals(computed)) {
        // P-2 Option A: Surface verified leader equivocation for external monitoring / quarantine.
        this._warnRpc(
          `equivocation: leader ${msg.from} proposed conflicting entries for (${msg.view}, ${msg.seq})`,
          Err.BFT_ILLEGAL,
        )
        return
      }
      // Idempotent retry of already-persisted vote (C-1: do NOT reset viewTimer on duplicate vote).
      const sig = C.signPrepareVote(msg.view, msg.seq, msg.prevHash, msg.prevDigest, computed, this.secretKey, this.clusterId)
      this.send(msg.from, { type: 'prepare_vote', view: msg.view, seq: msg.seq, entryHash: computed, sig })
      if (matchingPendingPrepare) {
        this._pendingPrepareQc = null
        this._applyPrepareQc(matchingPendingPrepare)
      }
      return
    }

    this.log.putEntry({
      seq: msg.seq,
      entryView: msg.entryView,
      prevHash: expectedPrevHash,
      prevDigest: expectedPrevDigest,
      entry: entryBuf,
      entryHash: computed,
    })
    const statePatch = { votedView: msg.view, votedSeq: msg.seq, votedHash: computed }
    if (unlockQc !== null) {
      // B1: Atomically advance lockedQc when overwriting bft_log[seq] with a higher-view bestQc.
      this.lockedQc = unlockQc
      statePatch.lockedQc = unlockQc
    }
    this.log.saveState(statePatch)
    const sig = C.signPrepareVote(msg.view, msg.seq, expectedPrevHash, expectedPrevDigest, computed, this.secretKey, this.clusterId)
    this.send(msg.from, { type: 'prepare_vote', view: msg.view, seq: msg.seq, entryHash: computed, sig })
    this._armViewTimer(this.opts.viewTimeout)
    this.emitChange()
    if (matchingPendingPrepare) {
      this._pendingPrepareQc = null
      this._applyPrepareQc(matchingPendingPrepare)
    }
  }

  _onPrepareVote(msg) {
    if (!util.isView(msg.view) || !util.isNonNegSeq(msg.seq) || !util.isHash(msg.entryHash)) {
      this._warnRpc(`prepare_vote from ${msg.from} has illegal fields`)
      return
    }
    const p = this.activeProposal
    if (!p || this.state !== LEADER) { return }
    if (msg.view !== p.view || msg.seq !== p.seq) { return }
    const pk = this.pubKeys.get(msg.from)
    const voteHash = util.asBuffer(msg.entryHash)
    if (!voteHash.equals(p.entryHash)) {
      // P-2 Option A: Surface peer equivocation / corrupted prepare_vote signed for a conflicting hash.
      if (C.verifyPrepareVote(p.view, p.seq, p.prevHash, p.prevDigest, voteHash, msg.sig, pk, this.clusterId)) {
        this._warnRpc(
          `equivocation: peer ${msg.from} signed conflicting prepare_vote for (${p.view}, ${p.seq})`,
          Err.BFT_ILLEGAL,
        )
      }
      return
    }
    if (p.prepareQc !== null || p.prepareSigs.has(msg.from)) { return }

    if (!C.verifyPrepareVote(p.view, p.seq, p.prevHash, p.prevDigest, p.entryHash, msg.sig, pk, this.clusterId)) {
      this._warnRpc(`invalid prepare_vote signature from ${msg.from}`, Err.SIG_INVALID)
      return
    }
    this._markSeen(msg.from)
    p.prepareSigs.set(msg.from, Buffer.from(util.asBuffer(msg.sig)))
    if (p.prepareSigs.size < this.quorum) { return }

    p.prepareQc = C.buildPrepareQc(p.view, p.seq, p.prevHash, p.prevDigest, p.entryHash, p.prepareSigs)
    p.prepareQcAt = this.now
    this.broadcast({ type: 'prepare', prepareQc: p.prepareQc })
    this._applyPrepareQc(p.prepareQc)
  }

  _onProposeReq(msg) {
    if (!util.isView(msg.view) || !util.isNonNegSeq(msg.seq) || !util.isHash(msg.entryHash)) {
      this._warnRpc(`propose_req from ${msg.from} has illegal fields`)
      return
    }
    const p = this.activeProposal
    if (!p || this.state !== LEADER || p.view !== msg.view || p.seq !== msg.seq ||
        !p.entryHash.equals(util.asBuffer(msg.entryHash))) {
      return
    }
    this._markSeen(msg.from)
    // S-1: Reply with Propose ONLY (never re-send Prepare) so rejected proposals can never create a ping-pong storm!
    this.send(msg.from, this._proposalMessage(p))
  }

  _onPrepare(msg) {
    const qc = msg.prepareQc
    if (!C.verifyPrepareQc(qc, this.pubKeys, this.quorum)) {
      this._warnRpc(`invalid PrepareQC from ${msg.from}`, Err.QC_INVALID)
      return
    }
    if (qc.view !== this.view || this.log.state.timeoutView >= qc.view) { return }
    this._applyPrepareQc(qc)
  }

  _applyPrepareQc(prepareQc) {
    if (prepareQc.seq <= this.commitSeq || this.log.state.timeoutView >= prepareQc.view) { return }
    const qcHash = util.asBuffer(prepareQc.entryHash)
    const row = this.log.get(prepareQc.seq)
    if (!row || !row.entryHash.equals(qcHash)) {
      // S-1 + P-3 Option A: Cache verified PrepareQC and pull active Propose from leader (throttled & guarded).
      const ldr = util.leaderOf(this.nodes, prepareQc.view)
      if (ldr !== this.id && prepareQc.view === this.view && prepareQc.seq === this.commitSeq + 1n) {
        this._pendingPrepareQc = prepareQc
        const st = this.log.state
        if (st.votedView === prepareQc.view && st.votedSeq === prepareQc.seq &&
            st.votedHash && !st.votedHash.equals(qcHash)) {
          return
        }
        if (!this.canAcceptPreparePull()) { return }
        const last = this._lastProposeReq
        if (last && last.view === prepareQc.view && last.seq === prepareQc.seq &&
            last.entryHash.equals(qcHash) && this.now - last.atMs < this.opts.retryMs) {
          return
        }
        this._lastProposeReq = {
          view: prepareQc.view,
          seq: prepareQc.seq,
          entryHash: Buffer.from(qcHash),
          atMs: this.now,
        }
        this.send(ldr, {
          type: 'propose_req',
          view: prepareQc.view,
          seq: prepareQc.seq,
          entryHash: Buffer.from(qcHash),
        })
      }
      return
    }

    if (this._pendingPrepareQc && this._pendingPrepareQc.seq === prepareQc.seq) {
      this._pendingPrepareQc = null
    }

    const isNewLock = C.qcRankCompare(prepareQc, this.lockedQc) > 0
    if (isNewLock) {
      this.lockedQc = prepareQc
      this._lockedPrepareAt = this.now
      this._lockedApplyDoneAt = null
      this.log.saveState({ lockedQc: prepareQc })
      // C-1: Only reset viewTimer on genuine NEW PrepareQC lock, never on duplicate Prepare retries!
      this._armViewTimer(this.opts.viewTimeout)
    }

    // Avoid firing onPrepared twice for the exact same (view, seq, entryHash).
    if (this.lastSyncVote && this.lastSyncVote.view === prepareQc.view &&
        this.lastSyncVote.seq === prepareQc.seq &&
        this.lastSyncVote.entryHash.equals(row.entryHash)) {
      const ldr = util.leaderOf(this.nodes, prepareQc.view)
      if (ldr !== this.id) {
        this.send(ldr, { type: 'sync_vote', ...this.lastSyncVote })
      }
      return
    }
    this.onPrepared(row, prepareQc)
  }

  // --- Round 2: SyncVote & Commit (SyncQC) ---
  _withinLockedApplyGrace() {
    if (this.lockedQc === null || this.lockedQc.view !== this.view ||
        this.lockedQc.seq !== this.commitSeq + 1n) {
      return false
    }
    if (this.isApplyingPrepared()) { return true }
    const grace = this.opts.applyTimeout === undefined ? this.opts.viewTimeout : this.opts.applyTimeout
    if (grace === null) {
      // I-01 Option A: Under applyTimeout: null, wait indefinitely only while local apply() runs;
      // once finished, bound post-apply peer skew to a finite proportional window so a faulty leader cannot deadlock.
      const doneAt = this._lockedApplyDoneAt ?? this._lockedPrepareAt
      const applyElapsed = Math.max(0, doneAt - this._lockedPrepareAt)
      const skewGrace = Math.max(this.opts.viewTimeout * 2, applyElapsed)
      return (this.now - doneAt) < skewGrace
    }
    return (this.now - this._lockedPrepareAt) < grace
  }

  submitSyncVote(view, seq, hashOfEntry, localDigest) {
    if (this.stopped || view !== this.view || this.log.state.timeoutView >= view || seq <= this.commitSeq) { return }
    if (this.lockedQc && this.lockedQc.view === view && this.lockedQc.seq === seq &&
        this._lockedApplyDoneAt === null) {
      this._lockedApplyDoneAt = this.now
    }
    const digestBuf = localDigest === null ? null : Buffer.from(util.asBuffer(localDigest))
    const entryHashBuf = Buffer.from(util.asBuffer(hashOfEntry))
    const sig = C.signSyncVote(view, seq, entryHashBuf, digestBuf, this.secretKey, this.clusterId)
    this.lastSyncVote = { view, seq, entryHash: entryHashBuf, localDigest: digestBuf, sig }

    const ldr = util.leaderOf(this.nodes, view)
    if (ldr === this.id) {
      this._recordSyncVote(this.id, view, seq, entryHashBuf, digestBuf, sig)
    } else {
      this.send(ldr, { type: 'sync_vote', view, seq, entryHash: entryHashBuf, localDigest: digestBuf, sig })
    }
  }

  _onSyncVote(msg) {
    if (!util.isView(msg.view) || !util.isNonNegSeq(msg.seq) || !util.isHash(msg.entryHash) ||
        (msg.localDigest !== null && !util.isHash(msg.localDigest)) ||
        (!this.allowNullDigest && msg.localDigest === null)) {
      this._warnRpc(`sync_vote from ${msg.from} has illegal fields`)
      return
    }
    const p = this.activeProposal
    if (!p || this.state !== LEADER || p.prepareQc === null) { return }
    if (msg.view !== p.view || msg.seq !== p.seq) { return }
    if (!util.asBuffer(msg.entryHash).equals(p.entryHash)) { return }
    const pk = this.pubKeys.get(msg.from)
    const existingVote = p.syncVotes.get(msg.from)
    if (existingVote) {
      const incomingKey = msg.localDigest === null ? 'null' : util.asBuffer(msg.localDigest).toString('hex')
      if (incomingKey !== existingVote.key &&
          C.verifySyncVote(p.view, p.seq, p.entryHash, msg.localDigest, msg.sig, pk, this.clusterId)) {
        // P-2 Option A: Surface verified peer equivocation on SyncVote localDigest.
        this._warnRpc(
          `equivocation: peer ${msg.from} signed conflicting sync_vote for (${p.view}, ${p.seq})`,
          Err.BFT_ILLEGAL,
        )
      }
      return
    }

    if (!C.verifySyncVote(p.view, p.seq, p.entryHash, msg.localDigest, msg.sig, pk, this.clusterId)) {
      this._warnRpc(`invalid sync_vote signature from ${msg.from}`, Err.SIG_INVALID)
      return
    }
    this._markSeen(msg.from)
    this._recordSyncVote(
      msg.from, p.view, p.seq, p.entryHash,
      msg.localDigest === null ? null : Buffer.from(util.asBuffer(msg.localDigest)),
      Buffer.from(util.asBuffer(msg.sig)),
    )
  }

  _recordSyncVote(from, view, seq, entryHashBuf, localDigest, sig) {
    const p = this.activeProposal
    if (!p || p.view !== view || p.seq !== seq || p.syncVotes.has(from)) { return }
    const key = localDigest === null ? 'null' : localDigest.toString('hex')
    p.syncVotes.set(from, { key, localDigest, sig })
    let group = p.syncByDigest.get(key)
    if (!group) {
      group = new Map()
      p.syncByDigest.set(key, group)
    }
    group.set(from, sig)

    // Case 1: Quorum agreement on localDigest -> assemble SyncQC!
    if (group.size >= this.quorum) {
      const syncQc = C.buildSyncQc(view, seq, entryHashBuf, localDigest, group)
      const disagree = [...p.syncVotes.entries()]
        .filter(([, v]) => v.key !== key)
        .map(([id]) => id)
        .sort()
      this.broadcast({ type: 'commit', syncQc })
      this._tryApplyCommitQc(syncQc, this.id, disagree)
      return
    }

    // Case 2: Unforgeable NoQuorumProof bound to PrepareQC (strictly over non-null digest votes).
    if (localDigest !== null && p.prepareQc !== null && !p.noQuorumSent) {
      const nonNullVotes = [...p.syncVotes.entries()].filter(([, v]) => v.localDigest !== null)
      const total = nonNullVotes.length
      let largest = 0
      for (const [k, g] of p.syncByDigest.entries()) {
        if (k !== 'null' && g.size > largest) { largest = g.size }
      }
      const requiredConflicts = this.nodes.length - this.quorum + 1
      if (total - largest >= requiredConflicts) {
        const votes = nonNullVotes
          .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
          .map(([id, v]) => [id, v.localDigest, v.sig])
        const proof = { kind: 'no_quorum', view, seq, entryHash: entryHashBuf, prepareQc: p.prepareQc, votes }
        if (C.verifyNoQuorumProof(proof, this.pubKeys, this.quorum)) {
          p.noQuorumSent = true
          this.broadcast({ type: 'no_quorum', proof })
          this.onNoQuorum(proof)
        }
      }
    }
  }

  _onCommit(msg) {
    const qc = msg.syncQc
    if (!C.verifySyncQc(qc, this.pubKeys, this.quorum) ||
        qc.view >= util.MAX_INT ||
        (!this.allowNullDigest && qc.localDigest === null)) {
      this._warnRpc(`invalid SyncQC in commit from ${msg.from}`, Err.QC_INVALID)
      return
    }
    this._tryApplyCommitQc(qc, msg.from)
  }

  _onNoQuorum(msg) {
    const proof = msg.proof
    if (!C.verifyNoQuorumProof(proof, this.pubKeys, this.quorum)) {
      this._warnRpc(`invalid NoQuorumProof from ${msg.from}`, Err.QC_INVALID)
      return
    }
    if (proof.seq <= this.commitSeq) { return }
    this.onNoQuorum(proof)
  }

  _noteVerifiedCommitQc(qc) {
    if (!qc) { return }
    const cur = this.highestSeenCommitQc
    if (!cur || qc.seq > cur.seq || (qc.seq === cur.seq && qc.view > cur.view)) {
      this.highestSeenCommitQc = qc
      // C-11: Persist highestSeenCommitQc when ahead of local commitSeq so crash-restart preserves gossip/catchup.
      if (qc.seq > this.commitSeq) {
        this.log.saveState({ highestCommitQc: qc })
      }
    }
  }

  _bestCommitQc() {
    if (this.highestSeenCommitQc &&
        (!this.commitQc || this.highestSeenCommitQc.seq > this.commitQc.seq ||
          (this.highestSeenCommitQc.seq === this.commitQc.seq && this.highestSeenCommitQc.view > this.commitQc.view))) {
      return this.highestSeenCommitQc
    }
    return this.commitQc
  }

  _tryApplyCommitQc(syncQc, hintPeer, disagree = []) {
    if (!syncQc || syncQc.view >= util.MAX_INT) { return false }
    this._noteVerifiedCommitQc(syncQc)
    // S-7: Symmetrically clear per-peer exile backoff across all nodes once cooldown elapsed and peer signed a committed SyncQC.
    if (this._peerExileBackoff.size > 0 && Array.isArray(syncQc.signatures)) {
      const now = this.now
      for (const [signer] of syncQc.signatures) {
        const entry = this._peerExileBackoff.get(signer)
        if (entry && now >= entry.nextAllowedMs) {
          this._peerExileBackoff.delete(signer)
        }
      }
    }
    // B9: Clear stale higher-view futureTimeouts for any peer actively signing a newly committed lower-view SyncQC (e.g. post-repair).
    if (syncQc.seq > this.commitSeq && this.futureTimeouts.size > 0 && Array.isArray(syncQc.signatures)) {
      for (const [signer] of syncQc.signatures) {
        const ft = this.futureTimeouts.get(signer)
        if (ft && syncQc.view < ft.view) {
          this.futureTimeouts.delete(signer)
        }
      }
    }
    if (this._pendingPrepareQc && this._pendingPrepareQc.seq <= syncQc.seq) {
      this._pendingPrepareQc = null
    }
    if (syncQc.seq <= this.commitSeq) {
      if (syncQc.view > this.view) {
        this._enterView(syncQc.view, null, null)
      }
      return true
    }
    // Never advance commitSeq inline while backward catchup is staging rows (prevents race!).
    if (this.catchup !== null) {
      if (syncQc.view > this.view) {
        this._enterView(syncQc.view, null, null)
      }
      this._startCatchup(syncQc, hintPeer)
      return false
    }
    const row = this.log.get(syncQc.seq)
    if (syncQc.seq > this.commitSeq + 1n || !row || !row.entryHash.equals(util.asBuffer(syncQc.entryHash))) {
      if (syncQc.view > this.view) {
        this._enterView(syncQc.view, null, null)
      }
      this._startCatchup(syncQc, hintPeer)
      return false
    }

    // C-4: Commit slot `syncQc.seq` and clear any superseded lockedQc BEFORE calling _enterView()
    // so pre-buffered futureTimeouts cannot advertise a stale commitQc or aborted lockedQc!
    this.commitSeq = syncQc.seq
    this.commitView = syncQc.view
    this.commitQc = syncQc
    const statePatch = {
      commitSeq: this.commitSeq,
      commitView: this.commitView,
      commitQc: syncQc,
    }
    if (this.lockedQc && this.lockedQc.seq <= this.commitSeq) {
      const committedRow = this.log.get(this.lockedQc.seq)
      if (!committedRow || !committedRow.entryHash.equals(util.asBuffer(this.lockedQc.entryHash))) {
        this.lockedQc = null
        statePatch.lockedQc = null
      }
    }
    if (!this.highestSeenCommitQc || this.highestSeenCommitQc.seq <= this.commitSeq) {
      statePatch.highestCommitQc = null
    }
    this.log.saveState(statePatch)

    if (this.activeProposal && this.activeProposal.seq === syncQc.seq) {
      this._cancelActiveProposal()
    }
    if (this.pendingNewView && this.commitView >= this.pendingNewView.view) {
      this.pendingNewView = null
    }

    if (syncQc.view > this.view) {
      this._enterView(syncQc.view, null, null)
    }

    if (this.state !== VIEW_CHANGE) {
      this._armViewTimer(this.opts.viewTimeout)
    }
    this.host.emitEvent('commit', syncQc.seq)
    this.onCommitted(row, syncQc, disagree)
    this.emitChange()

    if (this.state === LEADER && !this.stopped) {
      this.executor.enqueue(() => this.pumpLeader())
    }
    return true
  }

  // --- View Changes (Timeout, Bracha Amplification, TimeoutQC, NewView) ---
  _resolveVerifiedEntry(hqc, candidateEntry = null) {
    if (!hqc) { return null }
    const hqcHash = util.asBuffer(hqc.entryHash)
    const localRow = this.log.get(hqc.seq)
    if (localRow && localRow.entryHash.equals(hqcHash)) {
      return { entryView: localRow.entryView, entry: Buffer.from(localRow.entry) }
    }
    if (candidateEntry && util.isView(candidateEntry.entryView) &&
        candidateEntry.entryView <= hqc.view && candidateEntry.entry instanceof Uint8Array) {
      const buf = util.asBuffer(candidateEntry.entry)
      const h = C.entryHash(hqc.seq, candidateEntry.entryView, hqc.prevHash, hqc.prevDigest, buf)
      if (h.equals(hqcHash)) {
        return { entryView: candidateEntry.entryView, entry: Buffer.from(buf) }
      }
    }
    return null
  }

  triggerVoluntaryViewAdvance(expectedView) {
    if (this.stopped || this.view !== expectedView || this.log.state.timeoutView >= expectedView) {
      return
    }
    this._triggerTimeout(expectedView)
  }

  _triggerTimeout(view) {
    if (this.stopped || view < this.view || view >= util.MAX_INT) { return }
    const hasPersistedVote = this._sentTimeoutVote !== null && this._sentTimeoutVote.view === view
    const alreadyInViewChange = this.state === VIEW_CHANGE && this.view === view && this.timeoutRetryTimer !== null

    if (view > this.view) {
      this.view = view
      this.log.saveState({ currentView: view })
    }
    if (!alreadyInViewChange) {
      this._cancelActiveProposal()
      this.pendingNewView = null
      this.state = VIEW_CHANGE
      this.leader = null
      this.executor.cancel(this.viewTimer)
      this.viewTimer = null
      this.executor.cancel(this.heartbeatTimer)
      this.heartbeatTimer = null
      this.executor.cancel(this._exileAdvanceTimer)
      this._exileAdvanceTimer = null
      this._exileAdvanceDueMs = null
      this._exiledPeers.clear()
      this._pendingExileAdvance = false
      this._pendingExilePeer = null
    }

    let highQc
    let sig
    if (hasPersistedVote) {
      // C-3 + S-4: Reuse the persisted immutable TimeoutVote(view) so neither retries nor crash-restarts equivocate!
      highQc = this._sentTimeoutVote.highQc
      sig = this._sentTimeoutVote.sig
    } else {
      highQc = this.lockedQc
      sig = C.signTimeoutVote(view, highQc, this.secretKey, this.clusterId)
      const persisted = { view, highQc, sig }
      this._sentTimeoutVote = persisted
      const patch = { timeoutVote: persisted }
      if (this.log.state.timeoutView < view) { patch.timeoutView = view }
      this.log.saveState(patch)
    }

    const highEntry = (highQc && highQc.seq > this.commitSeq)
      ? this._resolveVerifiedEntry(highQc, null)
      : null
    const msg = { type: 'timeout', view, highQc, highEntry, commitQc: this._bestCommitQc(), sig }

    if (alreadyInViewChange) {
      this.broadcast(msg)
      return
    }

    // Always broadcast our signed timeout vote even if recording it locally
    // immediately completes a TimeoutQC and advances this.view.
    this.broadcast(msg)
    this._recordTimeoutVote(this.id, view, highQc, highEntry, sig)
    if (this.view === view) {
      this.executor.cancel(this.timeoutRetryTimer)
      this.timeoutRetryTimer = this.executor.after(this.opts.retryMs, () => {
        if (this.stopped || this.state !== VIEW_CHANGE || this.view !== view) { return }
        const freshEntry = (highQc && highQc.seq > this.commitSeq)
          ? this._resolveVerifiedEntry(highQc, null)
          : null
        this.broadcast({ type: 'timeout', view, highQc, highEntry: freshEntry, commitQc: this._bestCommitQc(), sig })
      }, this.opts.retryMs)
      // C-3: Do NOT arm viewTimer while in VIEW_CHANGE — timeoutRetryTimer handles rebroadcasting
      // the immutable signed TimeoutVote(view) without re-signing or churning onLeaderChanged()!
      this.onLeaderChanged()
      this.emitChange()
    }
  }

  _onTimeout(msg) {
    if (!util.isView(msg.view) || msg.view >= util.MAX_INT) {
      this._warnRpc(`timeout from ${msg.from} has illegal view`)
      return
    }
    if (msg.commitQc !== null && msg.commitQc !== undefined) {
      if (!C.verifySyncQc(msg.commitQc, this.pubKeys, this.quorum) ||
          (!this.allowNullDigest && msg.commitQc.localDigest === null)) {
        this._warnRpc(`invalid commitQc in timeout from ${msg.from}`, Err.QC_INVALID)
        return
      }
      this._tryApplyCommitQc(msg.commitQc, msg.from)
    }
    if (msg.view < this.view) {
      // Help lagging peer catch up to our view without gossiping uncommitted highQc lacking highEntry (I-08).
      const bestQc = this._bestCommitQc()
      let sentNewView = false
      if (this.lastTimeoutQc && this.lastTimeoutQc.view + 1n === this.view) {
        const hqc = this.lastTimeoutQc.highQc
        const gossipEntry = hqc ? (this.lastHighEntry ?? this._resolveVerifiedEntry(hqc, null)) : null
        const entryAvailable = !hqc || gossipEntry !== null || (bestQc !== null && bestQc.seq >= hqc.seq)
        if (entryAvailable) {
          this.send(msg.from, {
            type: 'new_view',
            view: this.view,
            timeoutQc: this.lastTimeoutQc,
            highEntry: gossipEntry,
            commitQc: bestQc,
          })
          sentNewView = true
        }
      }
      if (!sentNewView && bestQc && bestQc.view >= this.view) {
        this.send(msg.from, { type: 'commit', syncQc: bestQc })
      }
      return
    }
    const pk = this.pubKeys.get(msg.from)
    let highQc = null
    let highEntry = null
    if (msg.highQc !== null && msg.highQc !== undefined) {
      if (!C.verifyPrepareQc(msg.highQc, this.pubKeys, this.quorum) || msg.highQc.view > msg.view) {
        this._warnRpc(`invalid highQc in timeout from ${msg.from}`, Err.QC_INVALID)
        return
      }
      highQc = msg.highQc
      highEntry = this._resolveVerifiedEntry(highQc, msg.highEntry)
      // P-1 + H-4: Never accept an uncommitted highQc whose payload is withheld; enforce non-null digest on commitQc.
      const coveredByCommit = Boolean(
        msg.commitQc && msg.commitQc.seq >= highQc.seq &&
        (this.allowNullDigest || msg.commitQc.localDigest !== null) &&
        C.verifySyncQc(msg.commitQc, this.pubKeys, this.quorum),
      )
      if (highQc.seq > this.commitSeq && !highEntry && !coveredByCommit) {
        this._warnRpc(`timeout from ${msg.from} withheld highEntry for uncommitted highQc`)
        return
      }
    }
    if (!C.verifyTimeoutVote(msg.view, C.highQcRef(highQc), msg.sig, pk, this.clusterId)) {
      this._warnRpc(`invalid timeout signature from ${msg.from}`, Err.SIG_INVALID)
      return
    }
    this._recordTimeoutVote(msg.from, msg.view, highQc, highEntry, Buffer.from(util.asBuffer(msg.sig)))
    // P-2 Option A: If an honest peer is exiled at timeout_view === this.view while this leader is sticky,
    // help it catch up and schedule a rate-limited voluntary view advance so it rejoins view + 1 cleanly.
    if (!this.stopped && this.state === LEADER && msg.view === this.view &&
        msg.from !== this.id && this.commitView >= this.view) {
      this._noteExiledPeer(msg.from, msg.commitQc ?? null)
    }
  }

  _noteExiledPeer(from, peerCommitQc) {
    if (!peerCommitQc || peerCommitQc.seq < this.commitSeq) {
      this.send(from, {
        type: 'heartbeat',
        view: this.view,
        commitSeq: this.commitSeq,
        commitQc: this.commitQc,
      })
    }
    const now = this.now
    const existing = this._exiledPeers.get(from)
    if (existing) {
      existing.lastSeenMs = now
      existing.count++
    } else {
      this._exiledPeers.set(from, { firstSeenMs: now, lastSeenMs: now, count: 1 })
    }
    this._scheduleExileCheck()
  }

  _recordPeerExileBackoff(peer) {
    if (typeof peer !== 'string' || !this.pubKeys.has(peer)) { return }
    const base = this.opts.viewTimeout * 8
    const maxBackoff = Math.max(base, Math.min(60_000, this.opts.viewTimeout * 40))
    const prev = this._peerExileBackoff.get(peer)
    // S-7: Decay backoff count cleanly after a quiet window (nextAllowedMs + maxBackoff) without relying on single heartbeat_ack.
    const count = (prev && this.now < prev.nextAllowedMs + maxBackoff) ? (prev.count + 1) : 1
    const delay = Math.min(maxBackoff, base * (2 ** Math.min(count - 1, 6)))
    this._peerExileBackoff.set(peer, { count, nextAllowedMs: this.now + delay })
  }

  _scheduleExileCheck() {
    if (this.stopped || this.state !== LEADER || this.log.state.timeoutView >= this.view) {
      return
    }
    const grace = this.opts.viewTimeout * 2
    const now = this.now
    let readyAt = Infinity
    for (const [peer, info] of [...this._exiledPeers.entries()]) {
      if (now - info.lastSeenMs >= grace) {
        this._exiledPeers.delete(peer)
        continue
      }
      const backoff = this._peerExileBackoff.get(peer)
      const peerReadyAt = Math.max(info.firstSeenMs + grace, backoff?.nextAllowedMs ?? -Infinity)
      if (peerReadyAt < readyAt) { readyAt = peerReadyAt }
    }
    if (!Number.isFinite(readyAt)) { return }
    // S-7: Reschedule whenever a newly exiled peer becomes eligible earlier than the currently armed timer!
    if (this._exileAdvanceTimer !== null) {
      if (this._exileAdvanceDueMs !== null && readyAt >= this._exileAdvanceDueMs) { return }
      this.executor.cancel(this._exileAdvanceTimer)
      this._exileAdvanceTimer = null
      this._exileAdvanceDueMs = null
    }
    const delay = Math.max(1, readyAt - now)
    this._exileAdvanceDueMs = now + delay
    this._exileAdvanceTimer = this.executor.after(delay, () => {
      this._exileAdvanceTimer = null
      this._exileAdvanceDueMs = null
      this._checkExileAdvance()
    })
  }

  _checkExileAdvance() {
    if (this.stopped || this.state !== LEADER || this.log.state.timeoutView >= this.view) { return }
    const grace = this.opts.viewTimeout * 2
    const now = this.now
    let readyPeer = null
    for (const [peer, info] of [...this._exiledPeers.entries()]) {
      if (now - info.lastSeenMs >= grace) {
        this._exiledPeers.delete(peer)
        continue
      }
      const backoff = this._peerExileBackoff.get(peer)
      if (info.count >= 2 && now - info.firstSeenMs >= grace &&
          now >= (backoff?.nextAllowedMs ?? -Infinity)) {
        readyPeer = peer
        break
      }
    }
    if (readyPeer === null) {
      // S-13: Clear any deferred exile advance if the exiled peer went silent during repair.
      this._pendingExileAdvance = false
      this._pendingExilePeer = null
      this._scheduleExileCheck()
      return
    }
    if (this.commitView < this.view || this.activeProposal !== null || !this.canVoluntaryViewAdvance()) {
      this._pendingExileAdvance = true
      this._pendingExilePeer = readyPeer
      this._exileAdvanceDueMs = now + this.opts.retryMs
      this._exileAdvanceTimer = this.executor.after(this.opts.retryMs, () => {
        this._exileAdvanceTimer = null
        this._exileAdvanceDueMs = null
        this._checkExileAdvance()
      })
      return
    }
    this._executeExileAdvance(readyPeer)
  }

  _executeExileAdvance(peer = this._pendingExilePeer) {
    this._pendingExileAdvance = false
    this._pendingExilePeer = null
    this._exiledPeers.clear()
    if (peer) { this._recordPeerExileBackoff(peer) }
    const view = this.view
    this.broadcast({ type: 'view_advance', view, ...(peer ? { peer } : {}) })
    this.triggerVoluntaryViewAdvance(view)
  }

  _onViewAdvance(msg) {
    if (!util.isView(msg.view) || msg.view >= util.MAX_INT) {
      this._warnRpc(`view_advance from ${msg.from} has illegal view`)
      return
    }
    if (msg.from !== util.leaderOf(this.nodes, msg.view)) {
      this._warnRpc(`view_advance from non-leader ${msg.from} for view ${msg.view}`)
      return
    }
    if (msg.view === this.view && this.log.state.timeoutView < this.view) {
      // P-2 Option A + F-07: Propagate cluster-wide per-peer backoff ONLY for the active view from its real leader!
      if (typeof msg.peer === 'string' && this.pubKeys.has(msg.peer)) {
        this._recordPeerExileBackoff(msg.peer)
      }
      this.triggerVoluntaryViewAdvance(msg.view)
    }
  }

  _recordTimeoutVote(from, view, highQc, highEntry, sig) {
    if (view < this.view || view >= util.MAX_INT) { return }
    const ampThreshold = 2 * this.quorum - this.nodes.length // b + 1 (UpRight-safe!)
    const newRef = C.highQcRef(highQc)
    // S-07 + P-04: Compare against highest known verified commitSeq (including attached commitQc)
    // so even lagging peers suppress false-positive equivocation alarms on post-repair TimeoutVote(v, null).
    const knownCommitSeq = (this.highestSeenCommitQc && this.highestSeenCommitQc.seq > this.commitSeq)
      ? this.highestSeenCommitQc.seq
      : this.commitSeq

    if (view === this.view) {
      const existing = this.currentViewTimeouts.get(from)
      if (existing) {
        if (!sameHighQcRef(existing.ref, newRef)) {
          // P-2 Option A + F-04: Suppress false-positive equivocation alarms on benign post-repair
          // TimeoutVote(v, null) when the previously cached highQc is already committed (<= knownCommitSeq).
          const benignPostRepairNull = newRef === null && existing.ref !== null && existing.ref[1] <= knownCommitSeq
          if (!benignPostRepairNull) {
            this._warnRpc(
              `equivocation: peer ${from} signed conflicting timeout vote for view ${view}`,
              Err.BFT_ILLEGAL,
            )
          }
          return
        }
        if (!existing.highEntry && highEntry) { existing.highEntry = highEntry }
        return
      }
      this.currentViewTimeouts.set(from, { ref: newRef, sig, highQc, highEntry })

      if (this.currentViewTimeouts.size >= ampThreshold && this.log.state.timeoutView < view) {
        this._triggerTimeout(view)
        if (this.view > view) { return }
      }
      if (this.currentViewTimeouts.size < this.quorum) { return }
      this._completeTimeoutQc(view, this.currentViewTimeouts)
      return
    }

    // Future view (> this.view): bound memory strictly to O(N) by storing at most
    // one highest future timeout vote per peer (prevents Byzantine future-view spam!).
    const futureTtl = Math.max(this.opts.viewTimeout * 4, 10_000)
    const prev = this.futureTimeouts.get(from)
    if (prev && prev.view >= view) {
      if (prev.view === view) {
        if (!sameHighQcRef(prev.ref, newRef)) {
          const benignPostRepairNull = newRef === null && prev.ref !== null && prev.ref[1] <= knownCommitSeq
          if (!benignPostRepairNull) {
            this._warnRpc(
              `equivocation: peer ${from} signed conflicting timeout vote for view ${view}`,
              Err.BFT_ILLEGAL,
            )
          }
        } else {
          // B9: Honest peers stuck in a future view rebroadcast periodically; keep their TTL fresh.
          prev.ts = this.now
        }
      }
      return
    }
    this.futureTimeouts.set(from, { view, ref: newRef, sig, highQc, highEntry, ts: this.now })

    // B9: Expire stale ghost futureTimeouts from previously faulted/repaired peers before Bracha amplification.
    for (const [id, entry] of [...this.futureTimeouts.entries()]) {
      if (entry.ts !== undefined && this.now - entry.ts > futureTtl) {
        this.futureTimeouts.delete(id)
      }
    }

    // Check if >= b+1 distinct peers have timed out at views > this.view (Bracha amplification).
    const futureViews = [...this.futureTimeouts.values()].map((v) => v.view)
    if (futureViews.length >= ampThreshold) {
      // Pick the largest view v > this.view such that >= b+1 peers are at >= v.
      futureViews.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
      const targetView = futureViews[futureViews.length - ampThreshold]
      if (targetView > this.view && targetView < util.MAX_INT) {
        this._jumpToTimeoutView(targetView)
        if (this.view > targetView) { return }
      }
    }

    // Check if we now have Q votes at this exact view (e.g. if we jumped straight into it).
    if (this.view === view && this.currentViewTimeouts.size >= this.quorum) {
      this._completeTimeoutQc(view, this.currentViewTimeouts)
    }
  }

  _jumpToTimeoutView(targetView) {
    // S-14.1: Reset transient view state and stale lastTimeoutQc/lastHighEntry on Bracha view jump.
    this._pendingPrepareQc = null
    this._lastProposeReq = null
    this.heartbeatAcks.clear()
    if (this.lastTimeoutQc !== null || this.lastHighEntry !== null) {
      this.lastTimeoutQc = null
      this.lastHighEntry = null
      this.log.saveState({ lastTimeoutQc: null, lastHighEntry: null })
    }
    this.currentViewTimeouts.clear()
    for (const [id, v] of [...this.futureTimeouts.entries()]) {
      if (v.view < targetView) {
        this.futureTimeouts.delete(id)
      } else if (v.view === targetView) {
        this.futureTimeouts.delete(id)
        this.currentViewTimeouts.set(id, { ref: v.ref, sig: v.sig, highQc: v.highQc, highEntry: v.highEntry })
      }
    }
    this._triggerTimeout(targetView)
  }

  _completeTimeoutQc(view, bucket) {
    if (view >= util.MAX_INT) { return }
    let highestQc = null
    let bestEntry = null
    const voteEntries = []
    for (const [id, v] of bucket.entries()) {
      voteEntries.push([id, v.ref, v.sig])
      if (v.highQc !== null) {
        const cmp = C.qcRankCompare(v.highQc, highestQc)
        if (cmp > 0) {
          highestQc = v.highQc
          bestEntry = v.highEntry
        } else if (cmp === 0 && bestEntry === null && v.highEntry !== null) {
          bestEntry = v.highEntry
        }
      }
    }
    const timeoutQc = C.buildTimeoutQc(view, voteEntries, highestQc)
    this._enterView(view + 1n, timeoutQc, bestEntry)
  }

  _onNewView(msg) {
    if (!util.isView(msg.view) || msg.view === 0n || msg.view >= util.MAX_INT) {
      this._warnRpc(`new_view from ${msg.from} has illegal view`)
      return
    }
    if (msg.commitQc !== null && msg.commitQc !== undefined) {
      if (!C.verifySyncQc(msg.commitQc, this.pubKeys, this.quorum) ||
          (!this.allowNullDigest && msg.commitQc.localDigest === null)) {
        this._warnRpc(`invalid commitQc in new_view from ${msg.from}`, Err.QC_INVALID)
        return
      }
      this._tryApplyCommitQc(msg.commitQc, msg.from)
    }
    if (msg.view < this.view) { return }
    if (msg.view === this.view) {
      // Allow a leader that lacks highEntry to recover it from a same-view new_view.
      const hqc = this.pendingNewView?.timeoutQc?.highQc
      if (this.pendingNewView && !this.pendingNewView.highEntry && hqc) {
        const verified = this._resolveVerifiedEntry(hqc, msg.highEntry)
        if (verified) {
          this.pendingNewView.highEntry = verified
          this.lastHighEntry = verified
          this.log.saveState({ lastHighEntry: verified })
          this.executor.enqueue(() => this.pumpLeader())
        }
      }
      return
    }
    if (!msg.timeoutQc || msg.timeoutQc.view !== msg.view - 1n ||
        !C.verifyTimeoutQc(msg.timeoutQc, this.pubKeys, this.quorum)) {
      this._warnRpc(`invalid TimeoutQC in new_view from ${msg.from}`, Err.QC_INVALID)
      return
    }
    const hqc = msg.timeoutQc.highQc
    const highEntry = hqc ? this._resolveVerifiedEntry(hqc, msg.highEntry) : null
    // P-1 + H-4: Never enter a new view on an uncommitted highQc whose payload was withheld!
    const coveredByCommit = Boolean(
      hqc && msg.commitQc && msg.commitQc.seq >= hqc.seq &&
      (this.allowNullDigest || msg.commitQc.localDigest !== null) &&
      C.verifySyncQc(msg.commitQc, this.pubKeys, this.quorum),
    )
    if (hqc && hqc.seq > this.commitSeq && !highEntry && !coveredByCommit) {
      this._warnRpc(`new_view from ${msg.from} withheld highEntry for uncommitted highQc`)
      return
    }
    this._enterView(msg.view, msg.timeoutQc, highEntry)
  }

  _enterView(nextView, timeoutQc, highEntry, { skipGossip = false } = {}) {
    if (nextView <= this.view || nextView >= util.MAX_INT) { return }
    this._cancelActiveProposal()
    this.executor.cancel(this.timeoutRetryTimer)
    this.timeoutRetryTimer = null
    this.executor.cancel(this._exileAdvanceTimer)
    this._exileAdvanceTimer = null
    this._exileAdvanceDueMs = null
    this._exiledPeers.clear()
    this._pendingExileAdvance = false
    this._pendingExilePeer = null
    this._sentTimeoutVote = null
    this._pendingPrepareQc = null
    this._lastProposeReq = null
    this.heartbeatAcks.clear()
    this.currentViewTimeouts.clear()
    for (const [id, v] of [...this.futureTimeouts.entries()]) {
      if (v.view < nextView) {
        this.futureTimeouts.delete(id)
      } else if (v.view === nextView) {
        this.futureTimeouts.delete(id)
        this.currentViewTimeouts.set(id, { ref: v.ref, sig: v.sig, highQc: v.highQc, highEntry: v.highEntry })
      }
    }

    this.view = nextView
    const statePatch = { currentView: nextView, timeoutVote: null }
    let resolvedEntry = highEntry ?? null
    if (timeoutQc) {
      if (!resolvedEntry && timeoutQc.highQc) {
        resolvedEntry = this._resolveVerifiedEntry(timeoutQc.highQc, null)
      }
      this.lastTimeoutQc = timeoutQc
      this.lastHighEntry = resolvedEntry
      statePatch.lastTimeoutQc = timeoutQc
      statePatch.lastHighEntry = this.lastHighEntry
    } else {
      // F-13: Clear stale lastTimeoutQc/lastHighEntry when advancing via commit/heartbeat so old payloads don't linger.
      this.lastTimeoutQc = null
      this.lastHighEntry = null
      statePatch.lastTimeoutQc = null
      statePatch.lastHighEntry = null
    }
    this.log.saveState(statePatch)
    if (timeoutQc && !skipGossip) {
      // Gossip TimeoutQC + resolved highEntry + highest verified commitQc (H-4) to all peers.
      this.broadcast({
        type: 'new_view',
        view: nextView,
        timeoutQc,
        highEntry: this.lastHighEntry,
        commitQc: this._bestCommitQc(),
      })
    }

    const newLeader = util.leaderOf(this.nodes, nextView)
    this.leader = newLeader
    if (newLeader === this.id) {
      this.state = LEADER
      this.pendingNewView = timeoutQc ? { view: nextView, timeoutQc, highEntry: resolvedEntry } : null
      this._armHeartbeatTimer()
      this._armViewTimer(this.opts.viewTimeout)
      this.onLeaderChanged()
      this.emitChange()
      this.executor.enqueue(() => this.pumpLeader())
    } else {
      this.state = REPLICA
      this.pendingNewView = null
      this.executor.cancel(this.heartbeatTimer)
      this.heartbeatTimer = null
      // Use faster viewChangeTimeout until new leader sends a valid message.
      this._armViewTimer(this.opts.viewChangeTimeout)
      this.onLeaderChanged()
      this.emitChange()
    }

    // Act immediately if pre-buffered futureTimeouts already satisfy amplification or quorum.
    const ampThreshold = 2 * this.quorum - this.nodes.length
    if (this.currentViewTimeouts.size >= ampThreshold && this.log.state.timeoutView < nextView) {
      this._triggerTimeout(nextView)
    } else if (this.currentViewTimeouts.size >= this.quorum) {
      this._completeTimeoutQc(nextView, this.currentViewTimeouts)
    }
  }

  // --- Heartbeat & HeartbeatAck ---
  _onHeartbeat(msg) {
    if (!util.isView(msg.view) || msg.view >= util.MAX_INT || !util.isSeq(msg.commitSeq)) {
      this._warnRpc(`heartbeat from ${msg.from} has illegal fields`)
      return
    }
    if (msg.from !== util.leaderOf(this.nodes, msg.view)) {
      this._warnRpc(`heartbeat from non-leader ${msg.from} for view ${msg.view}`)
      return
    }
    // C-1: Never allow an unverified commitQc to slip past commitSeq === -1n!
    if (msg.commitSeq < 0n) {
      if (msg.commitQc !== null && msg.commitQc !== undefined) {
        this._warnRpc(`heartbeat from ${msg.from} supplied commitQc with negative commitSeq`)
        return
      }
    } else {
      if (!msg.commitQc || msg.commitQc.seq !== msg.commitSeq ||
          msg.commitQc.view > msg.view ||
          (!this.allowNullDigest && msg.commitQc.localDigest === null) ||
          !C.verifySyncQc(msg.commitQc, this.pubKeys, this.quorum)) {
        this._warnRpc(`invalid commitQc in heartbeat from ${msg.from}`, Err.QC_INVALID)
        return
      }
      this._noteVerifiedCommitQc(msg.commitQc)
    }

    if (msg.view > this.view) {
      // Only jump ahead on heartbeat if it carries a verified commitQc proving this exact higher view (C-1, C-7).
      if (msg.commitSeq >= 0n && msg.commitQc.view === msg.view) {
        // C-4: Apply inline commit before entering higher view when commitQc advances commitSeq.
        if (msg.commitQc.seq > this.commitSeq) {
          this._tryApplyCommitQc(msg.commitQc, msg.from)
        } else {
          this._enterView(msg.view, null, null)
        }
      } else {
        return
      }
    } else if (msg.view < this.view) {
      return
    }

    this._markSeen(msg.from)
    if (msg.commitSeq >= 0n && msg.commitQc.seq > this.commitSeq) {
      this._tryApplyCommitQc(msg.commitQc, msg.from)
    }
    // Reply with heartbeat_ack so an idle honest leader stays sticky and tracks live replicas.
    if (this.state === REPLICA && this.view === msg.view) {
      this.send(msg.from, {
        type: 'heartbeat_ack',
        view: msg.view,
        commitSeq: this.commitSeq,
        applying: this.isApplyingPrepared(),
      })
      // B5 + I-01 Option A: Reset viewTimer only when idle in this.view (no unresolved Round-1 vote,
      // locked PrepareQC, or pending PrepareQC pull ahead of commitSeq) OR within bounded locked-apply grace!
      const st = this.log.state
      const unresolvedInView =
        (st.votedView === this.view && st.votedSeq > this.commitSeq) ||
        (this.lockedQc !== null && this.lockedQc.view === this.view && this.lockedQc.seq > this.commitSeq) ||
        (this._pendingPrepareQc !== null && this._pendingPrepareQc.view === this.view && this._pendingPrepareQc.seq > this.commitSeq)
      const applyingInView = this._withinLockedApplyGrace()
      if (((this.commitView >= this.view && !unresolvedInView) || applyingInView) && !this.hasStalledClientWork()) {
        this._armViewTimer(this.opts.viewTimeout)
      }
    }
  }

  _onHeartbeatAck(msg) {
    if (!util.isView(msg.view) || !util.isSeq(msg.commitSeq) ||
        (msg.applying !== undefined && typeof msg.applying !== 'boolean')) {
      this._warnRpc(`heartbeat_ack from ${msg.from} has illegal fields`)
      return
    }
    if (this.state !== LEADER || msg.view !== this.view) { return }
    this._markSeen(msg.from)
    // S-10: Track per-peer heartbeat_ack timestamps over the full viewTimeout window (not cleared
    // every heartbeatInterval) so WAN RTTs straddling heartbeatInterval never cause spurious step-downs.
    this.heartbeatAcks.set(msg.from, { ts: this.now, applying: Boolean(msg.applying) })
    let recentAcks = 0
    for (const entry of this.heartbeatAcks.values()) {
      if (this.now - entry.ts < this.opts.viewTimeout) { recentAcks++ }
    }
    // Keep healthy idle leader (or leader awaiting Apply on a PrepareQC-locked CMD within applyTimeout)
    // sticky once a quorum of peers confirms liveness; never mask stalled Round-1 proposals or post-applyTimeout hangs!
    let applyingPrepared = false
    const p = this.activeProposal
    if (p !== null && p.prepareQc !== null) {
      // B5: Preserve explicit applyTimeout: null (unlimited) instead of collapsing via ??.
      const grace = this.opts.applyTimeout === undefined ? (this.opts.viewTimeout * 2) : this.opts.applyTimeout
      const withinGrace = grace === null || (this.now - (p.prepareQcAt ?? this.now)) < grace
      if (withinGrace) {
        if (this.isApplyingPrepared()) {
          applyingPrepared = true
        } else {
          let maxAgreeBucket = 0
          for (const bucket of p.syncByDigest.values()) {
            if (bucket.size > maxAgreeBucket) { maxAgreeBucket = bucket.size }
          }
          let activeApplying = 0
          for (const id of this.nodes) {
            if (id === this.id || p.syncVotes.has(id)) { continue }
            const hb = this.heartbeatAcks.get(id)
            if (hb && this.now - hb.ts < this.opts.viewTimeout && hb.applying) {
              activeApplying++
            }
          }
          if (activeApplying > 0 && maxAgreeBucket + activeApplying >= this.quorum) {
            applyingPrepared = true
          }
        }
      }
    }
    if (recentAcks >= this.quorum - 1 &&
        ((this.commitView >= this.view && p === null) || applyingPrepared)) {
      this._armViewTimer(this.opts.viewTimeout)
    }
    this.emitChange()
  }

  // --- Backward Hash-Chain Catch-Up (Option A: Zero Per-Row QCs in bft_log) ---
  _startCatchup(targetQc, hintPeer) {
    if (this.catchup) {
      // Never cancel an in-flight backward catch-up on newer commits (prevents livelock
      // under sustained write load); remember the highest targetQc to chain right after.
      if (targetQc.seq > this.catchup.targetQc.seq &&
          (!this.catchup.nextTargetQc || targetQc.seq > this.catchup.nextTargetQc.seq)) {
        this.catchup.nextTargetQc = targetQc
        this.catchup.nextHintPeer = hintPeer
      }
      return
    }
    const peers = this.nodes.filter((id) => id !== this.id)
    if (hintPeer && peers.includes(hintPeer)) {
      peers.splice(peers.indexOf(hintPeer), 1)
      peers.unshift(hintPeer)
    }
    this.log.clearCatchupStage()
    this.catchup = {
      targetQc,
      nextTargetQc: null,
      nextHintPeer: null,
      expectedSeq: targetQc.seq,
      expectedHash: Buffer.from(util.asBuffer(targetQc.entryHash)),
      peers,
      peerIndex: 0,
      failedInRound: 0,
      forgotPeers: new Set(),
      cid: null,
      timer: null,
    }
    // S-4: Give multi-page backward catch-up a full viewTimeout window before timing out view.
    if (targetQc.view >= this.view && this.log.state.timeoutView < this.view) {
      this._armViewTimer(this.opts.viewTimeout)
    }
    this._requestNextCatchupPage()
  }

  _requestNextCatchupPage() {
    const cu = this.catchup
    if (!cu || this.stopped) { return }
    const peer = cu.peers[cu.peerIndex % cu.peers.length]
    const cid = this.nextRpcCid()
    cu.cid = cid
    this.executor.cancel(cu.timer)
    cu.timer = this.executor.after(this.opts.rpcTimeout, () => {
      if (this.catchup !== cu || cu.cid !== cid) { return }
      cu.peerIndex++
      this._requestNextCatchupPage()
    })
    this.send(peer, {
      type: 'catchup_req',
      cid,
      toSeq: cu.expectedSeq,
      maxEntries: this.opts.rpcMax,
      maxBytes: this.opts.rpcMaxBytes,
    })
  }

  _onCatchupReq(msg) {
    if (!util.isCid(msg.cid) || !util.isNonNegSeq(msg.toSeq)) {
      this._warnRpc(`catchup_req from ${msg.from} has illegal fields`)
      return
    }
    const maxEntries = Math.min(
      Number.isSafeInteger(msg.maxEntries) && msg.maxEntries > 0 ? msg.maxEntries : this.opts.rpcMax,
      this.opts.rpcMax,
    )
    const maxBytes = Math.min(
      Number.isSafeInteger(msg.maxBytes) && msg.maxBytes > 0 ? msg.maxBytes : this.opts.rpcMaxBytes,
      this.opts.rpcMaxBytes,
    )
    if (this.commitSeq < msg.toSeq) {
      this.send(msg.from, { type: 'catchup_res', cid: msg.cid, entries: [], forgot: false })
      return
    }
    if (this.log.begin < 0n || msg.toSeq < this.log.begin) {
      this.send(msg.from, { type: 'catchup_res', cid: msg.cid, entries: [], forgot: true })
      return
    }
    const rows = this.log.rangeReverse(msg.toSeq, maxEntries, maxBytes)
    const forgot = rows.length === 0
    this.send(msg.from, {
      type: 'catchup_res',
      cid: msg.cid,
      entries: rows,
      forgot,
    })
  }

  _onCatchupRes(msg) {
    const cu = this.catchup
    if (!cu || msg.cid !== cu.cid) { return }
    const expectedPeer = cu.peers[cu.peerIndex % cu.peers.length]
    if (msg.from !== expectedPeer) { return }

    this.executor.cancel(cu.timer)
    cu.timer = null
    cu.cid = null

    if (msg.forgot) {
      cu.forgotPeers.add(msg.from)
      // Require >= b+1 (2Q - N) distinct authenticated peers claiming forgot (UpRight-safe!).
      if (cu.forgotPeers.size >= 2 * this.quorum - this.nodes.length) {
        this._cancelCatchup()
        this.log.clearCatchupStage()
        this.onReplicationForgotten()
        return
      }
      // S-14.6: Route through _retryNextCatchupPeer so full-round retries apply retryMs backoff.
      this._retryNextCatchupPeer(cu, false)
      return
    }

    if (!Array.isArray(msg.entries) || msg.entries.length === 0) {
      this._retryNextCatchupPeer(cu, false)
      return
    }

    // Verify backward hash chain on arrival; reject any Byzantine tampering immediately.
    let expSeq = cu.expectedSeq
    let expHash = cu.expectedHash
    const accepted = []
    for (const raw of msg.entries) {
      if (!raw || !util.isNonNegSeq(raw.seq) || !util.isView(raw.entryView) ||
          !util.isHash(raw.prevHash) || !util.isHash(raw.prevDigest) ||
          !(raw.entry instanceof Uint8Array) || !util.isHash(raw.entryHash)) {
        this._warnRpc(`catchup_res from ${msg.from} contains malformed entry`)
        this._retryNextCatchupPeer(cu, true)
        return
      }
      if (raw.seq !== expSeq) {
        this._warnRpc(`catchup_res from ${msg.from} returned out-of-order seq ${raw.seq}`, Err.RPC_ILLEGAL)
        this._retryNextCatchupPeer(cu, true)
        return
      }
      const entryBuf = Buffer.from(util.asBuffer(raw.entry))
      const prevHash = Buffer.from(util.asBuffer(raw.prevHash))
      const prevDigest = Buffer.from(util.asBuffer(raw.prevDigest))
      const computed = C.entryHash(raw.seq, raw.entryView, prevHash, prevDigest, entryBuf)
      if (!computed.equals(expHash)) {
        this._warnRpc(`catchup_res from ${msg.from} failed entryHash check at seq ${raw.seq}`, Err.QC_INVALID)
        this._retryNextCatchupPeer(cu, true)
        return
      }
      accepted.push({
        seq: raw.seq,
        entryView: raw.entryView,
        prevHash,
        prevDigest,
        entry: entryBuf,
        entryHash: computed,
      })
      expSeq = raw.seq - 1n
      expHash = prevHash
      if (expSeq === this.commitSeq) { break }
    }

    // Stream verified backward page straight into DB1's bft_catchup_stage table
    // so catch-up RAM stays strictly bounded at O(rpcMaxBytes) regardless of gap size!
    this.log.stageCatchupRows(accepted)
    cu.failedInRound = 0
    // S-10: Progress disproves prior forgot claims for earlier seq positions.
    cu.forgotPeers.clear()
    // S-4: Keep viewTimer alive while verified backward catch-up pages continue arriving.
    if (this.log.state.timeoutView < this.view) {
      this._armViewTimer(this.opts.viewTimeout)
    }
    cu.expectedSeq = expSeq
    cu.expectedHash = expHash

    if (cu.expectedSeq > this.commitSeq) {
      this._requestNextCatchupPage()
      return
    }

    // Link verified backward chain to our local committed head.
    if (this.commitSeq >= 0n) {
      const localHead = this.log.get(this.commitSeq)
      if (!localHead || !localHead.entryHash.equals(cu.expectedHash)) {
        this._cancelCatchup()
        this.log.clearCatchupStage()
        throw new Err.ErrorWithCode('local committed head disagrees with verified SyncQC chain', Err.LOG_CORRUPT)
      }
    } else if (!cu.expectedHash.equals(util.ZERO_HASH)) {
      this._cancelCatchup()
      this.log.clearCatchupStage()
      throw new Err.ErrorWithCode('genesis prevHash mismatch', Err.LOG_CORRUPT)
    }

    const targetQc = cu.targetQc
    const nextTargetQc = cu.nextTargetQc
    const nextHintPeer = cu.nextHintPeer
    this._cancelCatchup()

    // C-4: Promote staged rows, advance commitSeq/commitQc, and clear superseded lockedQc
    // BEFORE calling _enterView() so pre-buffered futureTimeouts never advertise aborted locks!
    this.log.promoteCatchupStage(this.commitSeq)
    this.commitSeq = targetQc.seq
    this.commitView = targetQc.view
    this.commitQc = targetQc
    this._noteVerifiedCommitQc(targetQc)
    if (this._peerExileBackoff.size > 0 && Array.isArray(targetQc.signatures)) {
      const now = this.now
      for (const [signer] of targetQc.signatures) {
        const entry = this._peerExileBackoff.get(signer)
        if (entry && now >= entry.nextAllowedMs) {
          this._peerExileBackoff.delete(signer)
        }
      }
    }
    if (this._pendingPrepareQc && this._pendingPrepareQc.seq <= this.commitSeq) {
      this._pendingPrepareQc = null
    }
    // M-5: Clear stale pendingNewView and any superseded lockedQc after catch-up completes.
    if (this.pendingNewView && this.commitView >= this.pendingNewView.view) {
      this.pendingNewView = null
    }
    const statePatch = {
      commitSeq: this.commitSeq,
      commitView: this.commitView,
      commitQc: targetQc,
    }
    if (this.lockedQc && this.lockedQc.seq <= this.commitSeq) {
      const committedRow = this.log.get(this.lockedQc.seq)
      if (!committedRow || !committedRow.entryHash.equals(util.asBuffer(this.lockedQc.entryHash))) {
        this.lockedQc = null
        statePatch.lockedQc = null
      }
    }
    if (!this.highestSeenCommitQc || this.highestSeenCommitQc.seq <= this.commitSeq) {
      statePatch.highestCommitQc = null
    }
    this.log.saveState(statePatch)
    if (targetQc.view > this.view) {
      this._enterView(targetQc.view, null, null)
    }
    if (this.state !== VIEW_CHANGE) {
      this._armViewTimer(this.opts.viewTimeout)
    }
    this.host.emitEvent('commit', targetQc.seq)
    this.onCaughtUp(targetQc)
    this.emitChange()
    if (!this.stopped && nextTargetQc && nextTargetQc.seq > this.commitSeq) {
      this._tryApplyCommitQc(nextTargetQc, nextHintPeer)
    }
    if (this.state === LEADER && !this.stopped) {
      this.executor.enqueue(() => this.pumpLeader())
    }
  }

  _retryNextCatchupPeer(cu, _backoffNow) {
    cu.peerIndex++
    cu.failedInRound++
    // C-10: Immediately fail over to untried peers, then back off by retryMs once a full rotation
    // across all peers yields no progress (prevents zero-delay catchup_req/catchup_res packet storms).
    if (cu.failedInRound >= cu.peers.length) {
      cu.failedInRound = 0
      this.executor.cancel(cu.timer)
      cu.timer = this.executor.after(this.opts.retryMs, () => {
        if (this.catchup !== cu || this.stopped) { return }
        cu.timer = null
        this._requestNextCatchupPage()
      })
      return
    }
    this._requestNextCatchupPage()
  }
}

export { BftEngine, REPLICA, VIEW_CHANGE, LEADER }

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

    this.view = st.currentView
    this.commitSeq = st.commitSeq
    this.commitView = st.commitView
    this.commitQc = st.commitQc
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
    if (this.lastTimeoutQc?.highQc && st.lastHighEntry &&
        util.isView(st.lastHighEntry.entryView) && st.lastHighEntry.entry instanceof Uint8Array) {
      const hqc = this.lastTimeoutQc.highQc
      const buf = util.asBuffer(st.lastHighEntry.entry)
      const h = C.entryHash(hqc.seq, st.lastHighEntry.entryView, hqc.prevHash, hqc.prevDigest, buf)
      if (h.equals(util.asBuffer(hqc.entryHash))) {
        this.lastHighEntry = { entryView: st.lastHighEntry.entryView, entry: Buffer.from(buf) }
      }
    }
    this.pendingNewView = (this.state === LEADER && this.commitView < this.view &&
      this.lastTimeoutQc && this.lastTimeoutQc.view + 1n === this.view)
      ? { view: this.view, timeoutQc: this.lastTimeoutQc, highEntry: this.lastHighEntry }
      : null
    this.lastSyncVote = null // { view, seq, entryHash, localDigest, sig } for idempotent retry
    this.currentViewTimeouts = new Map() // from -> { ref, sig, highQc, highEntry } for this.view (<= N entries)
    this.futureTimeouts = new Map() // from -> { view, ref, sig, highQc, highEntry } highest future view per peer (<= N entries)
    this.timeoutRetryTimer = null
    this.viewTimer = null
    this.heartbeatTimer = null
    this.heartbeatAcks = new Set() // peers that signed heartbeat_ack in current idle heartbeat window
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
    for (const peer of this.nodes) {
      if (peer !== this.id) { this.send(peer, message) }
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
  isValidProposedEntry(_msg, _entryBuf, _isLockedReproposal) { return true }
  hasStalledClientWork() { return false }

  // --- Lifecycle ---
  start() {
    if (this.stopped) { return }
    if (this.log.state.timeoutView >= this.view) {
      this._triggerTimeout(this.view)
      return
    }
    this._armViewTimer(this.opts.viewTimeout)
    if (this.state === LEADER) {
      this._armHeartbeatTimer()
      this.onLeaderChanged()
      this.pumpLeader()
    } else {
      this.onLeaderChanged()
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
    this.viewTimer = null
    this.heartbeatTimer = null
    this.timeoutRetryTimer = null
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
    if (this.commitSeq < 0n) {
      this._proposeSlot(0n, this.view, Buffer.alloc(0), nv?.timeoutQc ?? null)
      return
    }
    if (this.commitView < this.view) {
      this._proposeSlot(this.commitSeq + 1n, this.view, Buffer.alloc(0), nv?.timeoutQc ?? null)
      return
    }

    // 3. Upper-layer queued entry (CMD, scrub, repair_begin).
    const next = this.nextEntryToPropose()
    if (next !== null) {
      this._proposeSlot(this.commitSeq + 1n, this.view, next, nv?.timeoutQc ?? null)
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
    if (this.lockedQc !== null && this.lockedQc.seq === seq) {
      const matchesLock = hashOfEntry.equals(util.asBuffer(this.lockedQc.entryHash))
      const unlocked = Boolean(
        newViewQc?.highQc &&
        newViewQc.highQc.seq === seq &&
        newViewQc.highQc.view > this.lockedQc.view &&
        hashOfEntry.equals(util.asBuffer(newViewQc.highQc.entryHash)),
      )
      if (!matchesLock && !unlocked) { return null }
    }
    if (st.votedView === this.view && st.votedSeq === seq &&
        st.votedHash && !st.votedHash.equals(hashOfEntry)) {
      return null
    }

    this.log.putEntry({
      seq, entryView, prevHash, prevDigest, entry: entryBuf, entryHash: hashOfEntry,
    })
    const myPrepSig = C.signPrepareVote(this.view, seq, prevHash, prevDigest, hashOfEntry, this.secretKey)
    this.log.saveState({ votedView: this.view, votedSeq: seq, votedHash: hashOfEntry })

    const sig = C.signPropose(this.view, seq, entryView, prevHash, prevDigest, hashOfEntry, this.secretKey)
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
      lockQc: lockQc ?? null,
      sig,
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

  _broadcastProposal(p) {
    this.broadcast({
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
      sig: p.sig,
    })
  }

  _sendHeartbeat() {
    this.heartbeatAcks.clear()
    const commitHash = this.commitSeq < 0n ? null : this.commitQc.entryHash
    const sig = C.signHeartbeat(this.view, this.commitSeq, commitHash, this.secretKey)
    this.broadcast({
      type: 'heartbeat',
      view: this.view,
      commitSeq: this.commitSeq,
      commitQc: this.commitQc,
      sig,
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
      case 'prepare_vote': return this._onPrepareVote(msg)
      case 'prepare': return this._onPrepare(msg)
      case 'sync_vote': return this._onSyncVote(msg)
      case 'commit': return this._onCommit(msg)
      case 'no_quorum': return this._onNoQuorum(msg)
      case 'timeout': return this._onTimeout(msg)
      case 'new_view': return this._onNewView(msg)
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
    if (!util.isView(msg.view) || !util.isNonNegSeq(msg.seq) || !util.isView(msg.entryView) ||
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

    const pk = this.pubKeys.get(msg.from)
    if (!C.verifyPropose(
      msg.view, msg.seq, msg.entryView, msg.prevHash, msg.prevDigest, msg.entryHash, msg.sig, pk,
    )) {
      this._warnRpc(`invalid propose signature from ${msg.from}`, Err.SIG_INVALID)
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

    // Validate parentQc for seq > 0.
    if (msg.seq > 0n) {
      if (!msg.parentQc || msg.parentQc.seq !== msg.seq - 1n || msg.parentQc.view > msg.view ||
          (!this.allowNullDigest && msg.parentQc.localDigest === null) ||
          !C.verifySyncQc(msg.parentQc, this.pubKeys, this.quorum)) {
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

    // Re-proposals of a locked PrepareQC preserve original entryView; fresh proposals must use msg.view.
    const isLockedReproposal = Boolean(
      (validNewView?.highQc && validNewView.highQc.seq === msg.seq &&
        util.asBuffer(msg.entryHash).equals(util.asBuffer(validNewView.highQc.entryHash))) ||
      (validLockQc !== null) ||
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
      this._enterView(msg.view, validNewView, null)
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

    // Already committed this slot? Ignore (still reset view timer since leader is live).
    if (msg.seq <= this.commitSeq) {
      this._armViewTimer(this.opts.viewTimeout)
      return
    }

    // Must extend commitSeq + 1 directly.
    if (msg.seq !== this.commitSeq + 1n) { return }

    // Never vote in a view we already timed out of.
    const st = this.log.state
    if (st.timeoutView >= msg.view) { return }

    // Reject proposals below validNewView.highQc.seq (that QC proves this slot is already superseded/committed).
    if (validNewView?.highQc && msg.seq < validNewView.highQc.seq) { return }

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

    // If newView carries an uncommitted highQC for this slot, leader MUST re-propose it.
    if (validNewView?.highQc && validNewView.highQc.seq === msg.seq) {
      if (!util.asBuffer(msg.entryHash).equals(util.asBuffer(validNewView.highQc.entryHash))) {
        return
      }
    }

    // Safe locking rule: if locked on this slot, accept only matching entryHash OR
    // a valid higher-view unlock proof for the EXACT same slot (highQc.seq === msg.seq).
    if (this.lockedQc !== null && this.lockedQc.seq === msg.seq) {
      const matchesLock = util.asBuffer(msg.entryHash).equals(util.asBuffer(this.lockedQc.entryHash))
      const unlockQc = (validLockQc && (!validNewView?.highQc || C.qcRankCompare(validLockQc, validNewView.highQc) > 0))
        ? validLockQc
        : validNewView?.highQc ?? null
      const unlocked = Boolean(
        unlockQc &&
        unlockQc.seq === msg.seq &&
        unlockQc.view > this.lockedQc.view &&
        util.asBuffer(msg.entryHash).equals(util.asBuffer(unlockQc.entryHash)),
      )
      if (!matchesLock && !unlocked) { return }
    }

    // Upper-layer payload validation BEFORE storing or signing PrepareVote (prevents 1-RTT crash!).
    if (!this.isValidProposedEntry(msg, entryBuf, isLockedReproposal)) {
      return
    }

    // Non-equivocation: never sign two distinct entryHashes for the same (view, seq).
    if (st.votedView === msg.view && st.votedSeq === msg.seq) {
      if (!st.votedHash || !st.votedHash.equals(computed)) { return }
      // Idempotent retry of already-persisted vote.
      const sig = C.signPrepareVote(msg.view, msg.seq, msg.prevHash, msg.prevDigest, computed, this.secretKey)
      this.send(msg.from, { type: 'prepare_vote', view: msg.view, seq: msg.seq, entryHash: computed, sig })
      this._armViewTimer(this.opts.viewTimeout)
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
    this.log.saveState({ votedView: msg.view, votedSeq: msg.seq, votedHash: computed })
    const sig = C.signPrepareVote(msg.view, msg.seq, expectedPrevHash, expectedPrevDigest, computed, this.secretKey)
    this.send(msg.from, { type: 'prepare_vote', view: msg.view, seq: msg.seq, entryHash: computed, sig })
    this._armViewTimer(this.opts.viewTimeout)
    this.emitChange()
  }

  _onPrepareVote(msg) {
    if (!util.isView(msg.view) || !util.isNonNegSeq(msg.seq) || !util.isHash(msg.entryHash)) {
      this._warnRpc(`prepare_vote from ${msg.from} has illegal fields`)
      return
    }
    const p = this.activeProposal
    if (!p || this.state !== LEADER || p.prepareQc !== null) { return }
    if (msg.view !== p.view || msg.seq !== p.seq) { return }
    if (!util.asBuffer(msg.entryHash).equals(p.entryHash)) { return }
    if (p.prepareSigs.has(msg.from)) { return }

    const pk = this.pubKeys.get(msg.from)
    if (!C.verifyPrepareVote(p.view, p.seq, p.prevHash, p.prevDigest, p.entryHash, msg.sig, pk)) {
      this._warnRpc(`invalid prepare_vote signature from ${msg.from}`, Err.SIG_INVALID)
      return
    }
    this._markSeen(msg.from)
    p.prepareSigs.set(msg.from, Buffer.from(util.asBuffer(msg.sig)))
    if (p.prepareSigs.size < this.quorum) { return }

    p.prepareQc = C.buildPrepareQc(p.view, p.seq, p.prevHash, p.prevDigest, p.entryHash, p.prepareSigs)
    this.broadcast({ type: 'prepare', prepareQc: p.prepareQc })
    this._applyPrepareQc(p.prepareQc)
  }

  _onPrepare(msg) {
    const qc = msg.prepareQc
    if (!C.verifyPrepareQc(qc, this.pubKeys, this.quorum)) {
      this._warnRpc(`invalid PrepareQC from ${msg.from}`, Err.QC_INVALID)
      return
    }
    if (qc.view < this.view) { return }
    if (qc.view > this.view) { return } // Wait for propose/newView to advance view & deliver entry.
    this._markSeen(msg.from)
    this._applyPrepareQc(qc)
  }

  _applyPrepareQc(prepareQc) {
    if (prepareQc.seq <= this.commitSeq) { return }
    const row = this.log.get(prepareQc.seq)
    if (!row || !row.entryHash.equals(util.asBuffer(prepareQc.entryHash))) { return }

    const isNewLock = C.qcRankCompare(prepareQc, this.lockedQc) > 0
    if (isNewLock) {
      this.lockedQc = prepareQc
      this.log.saveState({ lockedQc: prepareQc })
    }
    this._armViewTimer(this.opts.viewTimeout)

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
  submitSyncVote(view, seq, hashOfEntry, localDigest) {
    if (this.stopped || view !== this.view || seq <= this.commitSeq) { return }
    const digestBuf = localDigest === null ? null : Buffer.from(util.asBuffer(localDigest))
    const entryHashBuf = Buffer.from(util.asBuffer(hashOfEntry))
    const sig = C.signSyncVote(view, seq, entryHashBuf, digestBuf, this.secretKey)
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
    if (p.syncVotes.has(msg.from)) { return }

    const pk = this.pubKeys.get(msg.from)
    if (!C.verifySyncVote(p.view, p.seq, p.entryHash, msg.localDigest, msg.sig, pk)) {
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

    // Case 2: Unforgeable NoQuorumProof (strictly over non-null digest votes, self-verified).
    if (localDigest !== null && !p.noQuorumSent) {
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
        const proof = { kind: 'no_quorum', view, seq, entryHash: entryHashBuf, votes }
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
        (!this.allowNullDigest && qc.localDigest === null)) {
      this._warnRpc(`invalid SyncQC in commit from ${msg.from}`, Err.QC_INVALID)
      return
    }
    this._markSeen(msg.from)
    if (qc.view > this.view) {
      this._enterView(qc.view, null, null)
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
    this._markSeen(msg.from)
    this.onNoQuorum(proof)
  }

  _tryApplyCommitQc(syncQc, hintPeer, disagree = []) {
    if (syncQc.seq <= this.commitSeq) { return true }
    // Never advance commitSeq inline while backward catchup is staging rows (prevents race!).
    if (this.catchup !== null) {
      this._startCatchup(syncQc, hintPeer)
      return false
    }
    const row = this.log.get(syncQc.seq)
    if (syncQc.seq > this.commitSeq + 1n || !row || !row.entryHash.equals(util.asBuffer(syncQc.entryHash))) {
      this._startCatchup(syncQc, hintPeer)
      return false
    }

    // Commit slot `syncQc.seq`.
    this.commitSeq = syncQc.seq
    this.commitView = syncQc.view
    this.commitQc = syncQc
    this.log.saveState({
      commitSeq: this.commitSeq,
      commitView: this.commitView,
      commitQc: syncQc,
    })

    if (this.activeProposal && this.activeProposal.seq === syncQc.seq) {
      this._cancelActiveProposal()
    }
    if (this.pendingNewView && this.commitView >= this.pendingNewView.view) {
      this.pendingNewView = null
    }

    this._armViewTimer(this.opts.viewTimeout)
    this.host.emitEvent('commit', syncQc.seq)
    this.onCommitted(row, syncQc, disagree)
    this.emitChange()

    if (this.state === LEADER && !this.stopped) {
      this.executor.enqueue(() => this.pumpLeader())
    }
    return true
  }

  // --- View Changes (Timeout, Bracha Amplification, TimeoutQC, NewView) ---
  _triggerTimeout(view) {
    if (this.stopped || view < this.view || view >= util.MAX_INT) { return }
    if (view > this.view) {
      this.view = view
      this.log.saveState({ currentView: view })
    }
    this._cancelActiveProposal()
    this.pendingNewView = null
    this.state = VIEW_CHANGE
    this.leader = null
    this.executor.cancel(this.heartbeatTimer)
    this.heartbeatTimer = null

    if (this.log.state.timeoutView < view) {
      this.log.saveState({ timeoutView: view })
    }

    const highQc = this.lockedQc
    const highEntry = (highQc && highQc.seq > this.commitSeq)
      ? (() => {
        const r = this.log.get(highQc.seq)
        return r && r.entryHash.equals(util.asBuffer(highQc.entryHash))
          ? { entryView: r.entryView, entry: r.entry }
          : null
      })()
      : null
    const sig = C.signTimeoutVote(view, highQc, this.secretKey)
    const msg = { type: 'timeout', view, highQc, highEntry, commitQc: this.commitQc, sig }

    // Always broadcast our signed timeout vote even if recording it locally
    // immediately completes a TimeoutQC and advances this.view.
    this.broadcast(msg)
    this._recordTimeoutVote(this.id, view, highQc, highEntry, sig)
    if (this.view === view) {
      this.executor.cancel(this.timeoutRetryTimer)
      this.timeoutRetryTimer = this.executor.after(this.opts.retryMs, () => {
        if (this.stopped || this.state !== VIEW_CHANGE || this.view !== view) { return }
        this.broadcast(msg)
      }, this.opts.retryMs)
      this._armViewTimer(this.opts.viewChangeTimeout)
      this.emitChange()
    }
  }

  _onTimeout(msg) {
    if (!util.isView(msg.view) || msg.view >= util.MAX_INT) {
      this._warnRpc(`timeout from ${msg.from} has illegal view`)
      return
    }
    if (msg.commitQc && C.verifySyncQc(msg.commitQc, this.pubKeys, this.quorum) &&
        (this.allowNullDigest || msg.commitQc.localDigest !== null) &&
        msg.commitQc.seq > this.commitSeq) {
      this._tryApplyCommitQc(msg.commitQc, msg.from)
    }
    if (msg.view < this.view) {
      // Help lagging peer catch up to our view!
      if (this.lastTimeoutQc && this.lastTimeoutQc.view + 1n === this.view) {
        this.send(msg.from, {
          type: 'new_view',
          view: this.view,
          timeoutQc: this.lastTimeoutQc,
          highEntry: this.lastHighEntry,
          commitQc: this.commitQc,
        })
      } else if (this.commitQc && this.commitQc.view >= this.view) {
        this.send(msg.from, { type: 'commit', syncQc: this.commitQc })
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
      if (msg.highEntry && util.isView(msg.highEntry.entryView) && msg.highEntry.entry instanceof Uint8Array) {
        const buf = util.asBuffer(msg.highEntry.entry)
        const h = C.entryHash(highQc.seq, msg.highEntry.entryView, highQc.prevHash, highQc.prevDigest, buf)
        if (h.equals(util.asBuffer(highQc.entryHash))) {
          highEntry = { entryView: msg.highEntry.entryView, entry: Buffer.from(buf) }
        }
      }
    }
    if (!C.verifyTimeoutVote(msg.view, C.highQcRef(highQc), msg.sig, pk)) {
      this._warnRpc(`invalid timeout signature from ${msg.from}`, Err.SIG_INVALID)
      return
    }
    this._markSeen(msg.from)
    this._recordTimeoutVote(msg.from, msg.view, highQc, highEntry, Buffer.from(util.asBuffer(msg.sig)))
  }

  _recordTimeoutVote(from, view, highQc, highEntry, sig) {
    if (view < this.view || view >= util.MAX_INT) { return }
    const ampThreshold = 2 * this.quorum - this.nodes.length // b + 1 (UpRight-safe!)

    if (view === this.view) {
      const existing = this.currentViewTimeouts.get(from)
      if (existing) {
        if (!existing.highEntry && highEntry) { existing.highEntry = highEntry }
        return
      }
      this.currentViewTimeouts.set(from, { ref: C.highQcRef(highQc), sig, highQc, highEntry })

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
    const prev = this.futureTimeouts.get(from)
    if (prev && prev.view >= view) { return }
    this.futureTimeouts.set(from, { view, ref: C.highQcRef(highQc), sig, highQc, highEntry })

    // Check if >= b+1 distinct peers have timed out at views > this.view (Bracha amplification).
    const futureViews = [...this.futureTimeouts.values()].map((v) => v.view)
    if (futureViews.length >= ampThreshold) {
      // Pick the smallest view v > this.view such that >= b+1 peers are at >= v.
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
    if (!util.isView(msg.view) || msg.view === 0n) {
      this._warnRpc(`new_view from ${msg.from} has illegal view`)
      return
    }
    if (msg.commitQc && C.verifySyncQc(msg.commitQc, this.pubKeys, this.quorum) &&
        (this.allowNullDigest || msg.commitQc.localDigest !== null) &&
        msg.commitQc.seq > this.commitSeq) {
      this._tryApplyCommitQc(msg.commitQc, msg.from)
    }
    if (msg.view < this.view) { return }
    if (msg.view === this.view) {
      // Allow a leader that first received a new_view with highEntry: null to recover highEntry!
      const hqc = this.pendingNewView?.timeoutQc?.highQc
      if (this.pendingNewView && !this.pendingNewView.highEntry && hqc &&
          msg.highEntry && util.isView(msg.highEntry.entryView) && msg.highEntry.entry instanceof Uint8Array) {
        const buf = util.asBuffer(msg.highEntry.entry)
        const h = C.entryHash(hqc.seq, msg.highEntry.entryView, hqc.prevHash, hqc.prevDigest, buf)
        if (h.equals(util.asBuffer(hqc.entryHash))) {
          const verified = { entryView: msg.highEntry.entryView, entry: Buffer.from(buf) }
          this.pendingNewView.highEntry = verified
          this.lastHighEntry = verified
          this.log.saveState({ lastHighEntry: verified })
          this._markSeen(msg.from)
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
    let highEntry = null
    const hqc = msg.timeoutQc.highQc
    if (hqc && msg.highEntry && util.isView(msg.highEntry.entryView) && msg.highEntry.entry instanceof Uint8Array) {
      const buf = util.asBuffer(msg.highEntry.entry)
      const h = C.entryHash(hqc.seq, msg.highEntry.entryView, hqc.prevHash, hqc.prevDigest, buf)
      if (h.equals(util.asBuffer(hqc.entryHash))) {
        highEntry = { entryView: msg.highEntry.entryView, entry: Buffer.from(buf) }
      }
    }
    this._markSeen(msg.from)
    this._enterView(msg.view, msg.timeoutQc, highEntry)
  }

  _enterView(nextView, timeoutQc, highEntry) {
    if (nextView <= this.view || nextView > util.MAX_INT) { return }
    this._cancelActiveProposal()
    this.executor.cancel(this.timeoutRetryTimer)
    this.timeoutRetryTimer = null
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
    const statePatch = { currentView: nextView }
    if (timeoutQc) {
      this.lastTimeoutQc = timeoutQc
      this.lastHighEntry = highEntry ?? null
      statePatch.lastTimeoutQc = timeoutQc
      statePatch.lastHighEntry = this.lastHighEntry
    }
    this.log.saveState(statePatch)
    if (timeoutQc) {
      // Gossip TimeoutQC + commitQc to all peers for view synchronization and leader catch-up.
      this.broadcast({
        type: 'new_view',
        view: nextView,
        timeoutQc,
        highEntry: this.lastHighEntry,
        commitQc: this.commitQc,
      })
    }

    const newLeader = util.leaderOf(this.nodes, nextView)
    this.leader = newLeader
    if (newLeader === this.id) {
      this.state = LEADER
      this.pendingNewView = timeoutQc ? { view: nextView, timeoutQc, highEntry } : null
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
    if (!util.isView(msg.view) || !util.isSeq(msg.commitSeq)) {
      this._warnRpc(`heartbeat from ${msg.from} has illegal fields`)
      return
    }
    if (msg.from !== util.leaderOf(this.nodes, msg.view)) {
      this._warnRpc(`heartbeat from non-leader ${msg.from} for view ${msg.view}`)
      return
    }
    let commitHash = null
    if (msg.commitSeq >= 0n) {
      if (!msg.commitQc || msg.commitQc.seq !== msg.commitSeq ||
          (!this.allowNullDigest && msg.commitQc.localDigest === null) ||
          !C.verifySyncQc(msg.commitQc, this.pubKeys, this.quorum)) {
        this._warnRpc(`invalid commitQc in heartbeat from ${msg.from}`, Err.QC_INVALID)
        return
      }
      commitHash = msg.commitQc.entryHash
    }
    const pk = this.pubKeys.get(msg.from)
    if (!C.verifyHeartbeat(msg.view, msg.commitSeq, commitHash, msg.sig, pk)) {
      this._warnRpc(`invalid heartbeat signature from ${msg.from}`, Err.SIG_INVALID)
      return
    }

    if (msg.view > this.view) {
      // Only jump ahead on heartbeat if it carries a valid commitQc proving the higher view.
      if (msg.commitQc && msg.commitQc.view >= msg.view) {
        this._enterView(msg.view, null, null)
      } else {
        return
      }
    } else if (msg.view < this.view) {
      return
    }

    this._markSeen(msg.from)
    if (msg.commitQc && msg.commitQc.seq > this.commitSeq) {
      this._tryApplyCommitQc(msg.commitQc, msg.from)
    }
    // Reply with signed heartbeat_ack so an idle honest leader stays sticky and tracks live replicas.
    if (this.state === REPLICA && this.view === msg.view) {
      const ackSig = C.signHeartbeatAck(msg.view, this.commitSeq, this.secretKey)
      this.send(msg.from, { type: 'heartbeat_ack', view: msg.view, commitSeq: this.commitSeq, sig: ackSig })
      // Only reset viewTimer if leader has actually committed in this view AND no client work is stalled!
      if (this.commitView >= this.view && !this.hasStalledClientWork()) {
        this._armViewTimer(this.opts.viewTimeout)
      }
    }
  }

  _onHeartbeatAck(msg) {
    if (!util.isView(msg.view) || !util.isSeq(msg.commitSeq)) {
      this._warnRpc(`heartbeat_ack from ${msg.from} has illegal fields`)
      return
    }
    const pk = this.pubKeys.get(msg.from)
    if (!C.verifyHeartbeatAck(msg.view, msg.commitSeq, msg.sig, pk)) {
      this._warnRpc(`invalid heartbeat_ack signature from ${msg.from}`, Err.SIG_INVALID)
      return
    }
    if (this.state !== LEADER || msg.view !== this.view) { return }
    this._markSeen(msg.from)
    this.heartbeatAcks.add(msg.from)
    // Keep healthy idle leader sticky once a quorum of peers confirms liveness; never mask stalled proposals.
    if (this.heartbeatAcks.size >= this.quorum - 1 &&
        this.commitView >= this.view && this.activeProposal === null) {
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
      forgotPeers: new Set(),
      cid: null,
      timer: null,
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
      const sig = C.signCatchupForgot(msg.cid, msg.toSeq, this.secretKey)
      this.send(msg.from, { type: 'catchup_res', cid: msg.cid, entries: [], forgot: true, sig })
      return
    }
    const rows = this.log.rangeReverse(msg.toSeq, maxEntries, maxBytes)
    const forgot = rows.length === 0
    this.send(msg.from, {
      type: 'catchup_res',
      cid: msg.cid,
      entries: rows,
      forgot,
      ...(forgot ? { sig: C.signCatchupForgot(msg.cid, msg.toSeq, this.secretKey) } : {}),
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
      const pk = this.pubKeys.get(msg.from)
      if (!C.verifyCatchupForgot(msg.cid, cu.expectedSeq, msg.sig, pk)) {
        this._warnRpc(`invalid catchup_res forgot signature from ${msg.from}`, Err.SIG_INVALID)
        cu.peerIndex++
        this._requestNextCatchupPage()
        return
      }
      cu.forgotPeers.add(msg.from)
      // Require >= b+1 (2Q - N) distinct signed peers claiming forgot (UpRight-safe!).
      if (cu.forgotPeers.size >= 2 * this.quorum - this.nodes.length) {
        this._cancelCatchup()
        this.log.clearCatchupStage()
        this.onReplicationForgotten()
        return
      }
      cu.peerIndex++
      this._requestNextCatchupPage()
      return
    }

    if (!Array.isArray(msg.entries) || msg.entries.length === 0) {
      cu.peerIndex++
      this._requestNextCatchupPage()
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
        cu.peerIndex++
        this._requestNextCatchupPage()
        return
      }
      if (raw.seq !== expSeq) {
        this._warnRpc(`catchup_res from ${msg.from} returned out-of-order seq ${raw.seq}`, Err.RPC_ILLEGAL)
        cu.peerIndex++
        this._requestNextCatchupPage()
        return
      }
      const entryBuf = Buffer.from(util.asBuffer(raw.entry))
      const prevHash = Buffer.from(util.asBuffer(raw.prevHash))
      const prevDigest = Buffer.from(util.asBuffer(raw.prevDigest))
      const computed = C.entryHash(raw.seq, raw.entryView, prevHash, prevDigest, entryBuf)
      if (!computed.equals(expHash)) {
        this._warnRpc(`catchup_res from ${msg.from} failed entryHash check at seq ${raw.seq}`, Err.QC_INVALID)
        cu.peerIndex++
        this._requestNextCatchupPage()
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

    this.log.promoteCatchupStage(this.commitSeq)
    this.commitSeq = targetQc.seq
    this.commitView = targetQc.view
    this.commitQc = targetQc
    this.log.saveState({
      commitSeq: this.commitSeq,
      commitView: this.commitView,
      commitQc: targetQc,
    })
    this._armViewTimer(this.opts.viewTimeout)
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
}

export { BftEngine, REPLICA, VIEW_CHANGE, LEADER }

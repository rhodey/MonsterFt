import crypto from 'node:crypto'
import * as Err from '../error.js'
import * as util from '../util.js'
import * as wire from '../wire.js'
import * as C from '../crypto.js'
import * as utilr from './utilr.js'
import { databasePaths } from '../storage.js'
import {
  pinRepairImage,
  repairGroupDigest,
  openRepairWriter,
  openDb1LogWriter,
  writeRepairMarker,
  removeRepairMarker,
  writeInstalledMarker,
  removeInstalledMarker,
  readPreservedBftState,
  finalizeRepair,
} from './repair-pages.js'

const fail = (message, code) => new Err.ErrorWithCode(message, code)
const noop = () => {}
const randomRpcCid = () => {
  const v = crypto.randomBytes(8).readBigUInt64LE(0)
  return v === 0n ? 1n : v
}

// Offline BFT RepairTarget:
// 1. Discovers view leader using verified QCs (never trusts a single Byzantine peer).
// 2. Receives deduplicated RepairManifestQC from leader and independently verifies
//    >= f+1 signed RepairReports + Q-signed boundarySyncQc before touching disk.
// 3. Reconstructs DB1 logically by fetching hash-chained bft_log slices backwards
//    from boundarySyncQc.entryHash directly from survivors (immune to physical DB1
//    freelist/B-tree differences across honest peers, with per-batch donor failover!).
// 4. Fetches differing DB2 page groups directly from agreeing donors (with per-group
//    XXH3-128 verification & automatic failover if any Byzantine donor serves bad bytes!).
class RepairTarget {
  constructor(node, settings) {
    this.node = node
    this.settings = settings
    this.attempt = crypto.randomUUID()
    this.session = null
    this.admission = null
    this.installing = false
    this.finalizing = false // S-11: once all donor fetches finish, pure-local finalizeRepair ignores VIEW_DIFF
    this._viewAborted = false
    this.blankDisk = false
    this.observedView = -1n
    this.active = true
    this.requests = new Map()
    this.waiters = new Set()
    this.writers = []
    this._stalledSinceByView = new Map() // S-6 + C-5: persists across re-admission retries
    this._repairFailedCountByView = new Map() // S-2: escalates repeated REPAIR_FAILED from a faulty sticky leader
    this._onRetiredAck = null // I-02: tracks >= b+1 replica confirmations that attempt was retired in view
    this.failure = null
    this.nextCid = randomRpcCid()
    this.rpcTimeout = settings.rpcTimeout ?? 500
    this.retryMs = settings.retryMs ?? Math.max(10, Math.min(200, Math.floor(this.rpcTimeout / 3)))
    this.bulkTimeout = this.rpcTimeout * 20
    this.timer = setTimeout(() => this.close(
      fail('online repair deadline expired', Err.REPAIR_TIMEOUT),
    ), Math.max(0, settings.deadline - Date.now()))
  }

  nextRpcCid() {
    const cid = this.nextCid
    this.nextCid = cid === util.MAX_UINT64 ? 1n : cid + 1n
    return cid
  }

  checkActive = () => {
    if (!this.active) { throw this.failure ?? fail('repair is retired', Err.NODE_NOT_OPEN) }
    if (this._viewAborted) { throw fail('repair view changed', Err.VIEW_DIFF) }
    if (Date.now() >= this.settings.deadline) {
      const err = fail('online repair deadline expired', Err.REPAIR_TIMEOUT)
      this.close(err)
      throw err
    }
  }

  close(reason = null) {
    if (!this.active) { return }
    this.active = false
    this.failure = reason ?? fail('repair is retired', Err.NODE_NOT_OPEN)
    clearTimeout(this.timer)
    for (const req of [...this.requests.values()]) { req.finish(this.failure) }
    for (const finish of [...this.waiters]) { finish(this.failure) }
    for (const writer of this.writers.splice(0)) {
      try { writer.close() } catch (err) { this.node._emitSafe('warn', Err.wrapError(err)) }
    }
  }

  wait(ms = this.retryMs) {
    this.checkActive()
    return new Promise((resolve, reject) => {
      const finish = (err) => {
        if (!this.waiters.delete(finish)) { return }
        clearTimeout(timer)
        err ? reject(err) : resolve()
      }
      const timer = setTimeout(finish, ms)
      this.waiters.add(finish)
    })
  }

  receive(frame) {
    if (!this.active) { return }
    let msg
    try { msg = C.decodeSignedFrame(frame, this.node.pubKeys) }
    catch (err) { this.node._emitSafe('warn', Err.wrapError(err)); return }
    if (msg.from === this.node.id) { return }
    // C-6: Observe higher views from commit, new_view, heartbeat, AND propose QCs!
    if (msg.type === 'commit' && C.verifySyncQc(msg.syncQc, this.node.pubKeys, this.node.quorum)) {
      if (msg.syncQc.view > this.observedView) { this.observedView = msg.syncQc.view }
    } else if (msg.type === 'heartbeat' && msg.commitQc &&
        C.verifySyncQc(msg.commitQc, this.node.pubKeys, this.node.quorum)) {
      if (msg.commitQc.view > this.observedView) { this.observedView = msg.commitQc.view }
    } else if (msg.type === 'propose') {
      if (msg.parentQc && C.verifySyncQc(msg.parentQc, this.node.pubKeys, this.node.quorum)) {
        if (msg.parentQc.view > this.observedView) { this.observedView = msg.parentQc.view }
      }
      if (msg.newView && C.verifyTimeoutQc(msg.newView, this.node.pubKeys, this.node.quorum)) {
        const v = msg.newView.view + 1n
        if (v > this.observedView) { this.observedView = v }
      }
    } else if (msg.type === 'new_view' && C.verifyTimeoutQc(msg.timeoutQc, this.node.pubKeys, this.node.quorum)) {
      const v = msg.timeoutQc.view + 1n
      if (v > this.observedView) { this.observedView = v }
    }
    const session = this.session ?? this.admission
    if (!this.finalizing && session && this.observedView > session.view) {
      // B3 Option A: Cancel in-flight requests & waiters with VIEW_DIFF without closing this.active,
      // so run() automatically retries in the new view (falling back to full DB2 rebuild if DB2 was touched).
      if (this.installing) { this._viewAborted = true }
      const viewErr = fail('repair view changed', Err.VIEW_DIFF)
      for (const req of [...this.requests.values()]) { req.finish(viewErr) }
      for (const finish of [...this.waiters]) { finish(viewErr) }
      return
    }
    if (msg.type === 'repair_ack' && msg.retired === true && this._onRetiredAck &&
        this.admission && msg.view === this.admission.view &&
        msg.attempt === this.attempt && msg.from !== this.admission.leader) {
      this._onRetiredAck(msg.from)
      return
    }
    if (!util.isCid(msg.cid)) { return }
    const req = this.requests.get(msg.cid)
    if (!req || req.to !== msg.from) { return }
    if (msg.type === 'repair_ack') {
      req.finish(null, msg)
    } else if (msg.type === 'repair_err') {
      req.finish(wire.errorFromWire(msg.error ?? msg))
    }
  }

  async requestOnce(to, type, fields, timeoutMs = null) {
    this.checkActive()
    const timeout = timeoutMs ?? this.rpcTimeout
    return new Promise((resolve, reject) => {
      const cid = this.nextRpcCid()
      const finish = (err, reply) => {
        const pending = this.requests.get(cid)
        if (!pending) { return }
        this.requests.delete(cid)
        clearTimeout(pending.timer)
        err ? reject(err) : resolve(reply)
      }
      const timer = setTimeout(
        () => finish(fail(`${type} timeout`, Err.RPC_TIMEOUT)),
        Math.max(1, Math.min(timeout, this.settings.deadline - Date.now())),
      )
      this.requests.set(cid, { to, finish, timer })
      try {
        const frame = C.encodeSignedFrame(
          { from: this.node.id, type, cid, ...fields },
          this.node.secretKey,
          this.node.clusterId,
        )
        Promise.resolve(this.node._send(to, frame)).catch((err) => finish(Err.wrapError(err, Err.SEND_ERROR)))
      } catch (err) {
        finish(Err.wrapError(err, Err.SEND_ERROR))
      }
    })
  }

  async request(to, type, fields, retry = true) {
    while (true) {
      this.checkActive()
      try {
        return await this.requestOnce(to, type, fields)
      } catch (err) {
        if (!retry || ![Err.RPC_TIMEOUT, Err.SEND_ERROR].includes(err.code)) { throw err }
        await this.wait()
      }
    }
  }

  async localInventory() {
    let image = null
    try {
      image = pinRepairImage(databasePaths(this.settings.databasePath).db2)
      // S-03: Register temporary pinRepairImage in writers so close() aborts & closes it deterministically.
      this.writers.push(image)
      const result = await image.inventory(this.settings.repairPages, { checkActive: this.checkActive })
      return { ...result, pageSize: image.pageSize, autoVacuum: image.autoVacuum }
    } catch {
      this.checkActive()
      return null
    } finally {
      if (image) {
        const idx = this.writers.indexOf(image)
        if (idx >= 0) { this.writers.splice(idx, 1) }
        image.close()
      }
    }
  }

  async _discoverPeers(peers) {
    // C-6: Collect repair_discover replies until >= quorum arrive (or all peers settle),
    // only arming a scaled grace timer once >= b+1 replies exist so 1 fast stale peer cannot win alone!
    return new Promise((resolve) => {
      const results = []
      let settled = 0
      let done = false
      let graceTimer = null
      const finish = () => {
        if (done) { return }
        done = true
        if (graceTimer !== null) { clearTimeout(graceTimer); graceTimer = null }
        resolve(results)
      }
      if (peers.length === 0) { finish(); return }
      const targetCount = Math.min(peers.length, this.node.quorum)
      const minGraceCount = Math.min(targetCount, 2 * this.node.quorum - this.node.nodes.length)
      const graceMs = Math.max(this.retryMs, Math.min(this.rpcTimeout, 250))
      for (const id of peers) {
        this.requestOnce(id, 'repair_discover', {}).then(
          (value) => {
            results.push(value)
            settled++
            if (results.length >= targetCount || settled === peers.length) {
              finish()
            } else if (graceTimer === null && results.length >= minGraceCount) {
              graceTimer = setTimeout(finish, graceMs)
            }
          },
          () => {
            settled++
            if (settled === peers.length) { finish() }
          },
        )
      }
    })
  }

  _escalateRepairRequest(view, leader, pendingStatus = false, statusError = false) {
    const sig = C.signRepairRequest(view, this.attempt, this.settings.repairPages, this.node.secretKey, this.node.clusterId)
    for (const peer of this.node.nodes) {
      if (peer === this.node.id || peer === leader) { continue }
      try {
        const frame = C.encodeSignedFrame({
          from: this.node.id,
          type: 'repair_request',
          cid: this.nextRpcCid(),
          view,
          attempt: this.attempt,
          repairPages: this.settings.repairPages,
          sig,
          escalate: true,
          pendingStatus,
          ...(statusError ? { statusError: true } : {}),
        }, this.node.secretKey, this.node.clusterId)
        Promise.resolve(this.node._send(peer, frame)).catch(noop)
      } catch {}
    }
  }

  async admit() {
    const peers = this.node.nodes.filter((id) => id !== this.node.id)
    const escalateDelay = Math.max(this.rpcTimeout * 2, this.node.opts.viewTimeout ?? 1_500)
    const stalledSinceByView = this._stalledSinceByView
    while (true) {
      this.checkActive()
      const responses = await this._discoverPeers(peers)
      this.checkActive()
      const candidates = new Map()
      for (const r of responses) {
        let view = null
        let verified = false
        if (r.commitQc && C.verifySyncQc(r.commitQc, this.node.pubKeys, this.node.quorum)) {
          view = r.commitQc.view
          verified = true
        }
        if (r.timeoutQc && C.verifyTimeoutQc(r.timeoutQc, this.node.pubKeys, this.node.quorum)) {
          const tv = r.timeoutQc.view + 1n
          if (view === null || tv > view) { view = tv; verified = true }
        }
        // F-01: Never accept unverified repair_discover views (every repairable cluster has a verified
        // commitQc or timeoutQc); prevents 1 faulty peer from blackholing repair for repairTimeout (1 hr)!
        if (!verified || view === null) { continue }
        if (view > this.observedView) { this.observedView = view }
        const leader = util.leaderOf(this.node.nodes, view)
        if (leader === this.node.id) { continue }
        const key = `${view}`
        const existing = candidates.get(key)
        if (!existing) {
          candidates.set(key, { view, leader, verified, votes: 1 })
        } else {
          existing.verified = existing.verified || verified
          existing.votes++
        }
      }

      const sorted = [...candidates.values()].sort((a, b) => {
        if (a.verified !== b.verified) { return a.verified ? -1 : 1 }
        if (a.view !== b.view) { return a.view > b.view ? -1 : 1 }
        return b.votes - a.votes
      })

      for (const { view, leader } of sorted) {
        if (view < this.observedView) { continue }
        if (!stalledSinceByView.has(view)) {
          stalledSinceByView.set(view, Date.now())
        }
        try {
          const sig = C.signRepairRequest(view, this.attempt, this.settings.repairPages, this.node.secretKey, this.node.clusterId)
          const reply = await this.requestOnce(leader, 'repair_request', {
            view,
            attempt: this.attempt,
            repairPages: this.settings.repairPages,
            sig,
          })
          this.checkActive()
          if (reply.accepted === true && reply.attempt === this.attempt &&
              reply.leader === leader && reply.view === view) {
            this.admission = { target: this.node.id, attempt: this.attempt, leader, view }
            return this.admission
          }
          // C-6: Non-accepted or malformed repair_ack from leader -> warn and escalate past grace!
          this.node._emitSafe('warn', fail(`leader ${leader} returned unaccepted repair_ack`, Err.RPC_ILLEGAL))
          if (Date.now() - stalledSinceByView.get(view) >= escalateDelay) {
            this._escalateRepairRequest(view, leader, false)
          }
        } catch (err) {
          this.checkActive()
          const explicitBad = [Err.REPAIR_FAILED, Err.SIG_INVALID, Err.QC_INVALID, Err.RPC_ILLEGAL].includes(err?.code)
          const retryable = explicitBad || [
            Err.NOT_LEADER, Err.VIEW_DIFF, Err.NOT_COMMIT, Err.REPAIR_BUSY, Err.RPC_TIMEOUT, Err.SEND_ERROR,
          ].includes(err?.code)
          if (!retryable) { throw err }
          if (explicitBad) { this.node._emitSafe('warn', Err.wrapError(err)) }
          // C-6: Escalate past grace on ALL stall/rejection signals (including REPAIR_BUSY, NOT_LEADER,
          // REPAIR_FAILED, SIG_INVALID) — honest replicas ignore pendingRepairStalls while localRepair !== null!
          if (explicitBad || Date.now() - stalledSinceByView.get(view) >= escalateDelay) {
            this._escalateRepairRequest(view, leader, false)
          }
        }
      }
      await this.wait()
    }
  }

  async awaitManifest(admission) {
    const peers = this.node.nodes.filter((id) => id !== this.node.id && id !== admission.leader)
    const viewTimeout = this.node.opts.viewTimeout ?? 1_500
    const rediscoverInterval = Math.max(this.rpcTimeout * 2, Math.min(viewTimeout, 2_000))
    const escalateDelay = Math.max(this.rpcTimeout * 2, viewTimeout)
    const startedAt = Date.now()
    let lastRediscover = startedAt
    let lastEscalate = 0
    let forceEscalate = false
    let hadStatusError = false
    let probing = false
    let manifestDone = false
    let retiredErr = null
    const retiredPeers = new Set()
    const minRetired = 2 * this.node.quorum - this.node.nodes.length
    this._onRetiredAck = (from) => {
      if (!this.active || manifestDone || retiredErr !== null) { return }
      retiredPeers.add(from)
      if (retiredPeers.size >= minRetired) {
        retiredErr = fail('repair attempt retired by replicas', Err.REPAIR_FAILED)
        this.attempt = crypto.randomUUID()
        for (const req of [...this.requests.values()]) { req.finish(retiredErr) }
        for (const finish of [...this.waiters]) { finish(retiredErr) }
      }
    }

    const probeAndEscalate = async (immediate = false, isError = false) => {
      if (!this.active || manifestDone || peers.length === 0 || probing) { return }
      if (isError) { hadStatusError = true }
      const now = Date.now()
      const shouldEscalate = (immediate || forceEscalate || now - startedAt >= escalateDelay) &&
        (immediate || now - lastEscalate >= rediscoverInterval)
      if (shouldEscalate) {
        lastEscalate = now
        this._escalateRepairRequest(admission.view, admission.leader, true, hadStatusError || isError)
      }
      if (!immediate && now - lastRediscover < rediscoverInterval) { return }
      lastRediscover = now
      probing = true
      try {
        const responses = await this._discoverPeers(peers)
        if (!this.active || manifestDone) { return }
        for (const r of responses) {
          if (r.commitQc && C.verifySyncQc(r.commitQc, this.node.pubKeys, this.node.quorum) &&
              r.commitQc.view > this.observedView) {
            this.observedView = r.commitQc.view
          }
          if (r.timeoutQc && C.verifyTimeoutQc(r.timeoutQc, this.node.pubKeys, this.node.quorum) &&
              r.timeoutQc.view + 1n > this.observedView) {
            this.observedView = r.timeoutQc.view + 1n
          }
        }
        if (this.observedView > admission.view && !this.installing) {
          const viewErr = fail('repair view changed', Err.VIEW_DIFF)
          for (const req of [...this.requests.values()]) { req.finish(viewErr) }
          for (const finish of [...this.waiters]) { finish(viewErr) }
        }
      } catch {
        // Ignore probe failures while active loop handles lifecycle errors.
      } finally {
        probing = false
      }
    }

    // S-6 + P-6 + P-4: Run background escalation/rediscovery while requestOnce uses bulkTimeout for large manifests,
    // distinguishing explicit status errors (statusError: true) from legitimate multi-GiB pending: true inventory scans!
    const watchdog = setInterval(() => { void probeAndEscalate(false, hadStatusError) }, Math.max(50, Math.min(rediscoverInterval, 250)))
    try {
      while (true) {
        this.checkActive()
        if (retiredErr !== null) { throw retiredErr }
        if (this.observedView > admission.view) {
          throw fail('repair view changed', Err.VIEW_DIFF)
        }
        let reply
        try {
          reply = await this.requestOnce(admission.leader, 'repair_status', {
            attempt: this.attempt,
            view: admission.view,
          }, this.bulkTimeout)
        } catch (err) {
          this.checkActive()
          if ([Err.VIEW_DIFF, Err.NOT_LEADER].includes(err?.code)) { throw err }
          // C-5 + S-2 + S-01: Escalate with the FAILED attempt (pendingStatus=true, statusError=true) BEFORE
          // rotating this.attempt so replicas already pinned to attempt_1 immediately mark statusStalled!
          if (err?.code === Err.REPAIR_FAILED) {
            this.node._emitSafe('warn', Err.wrapError(err))
            if (retiredErr === null) {
              const now = Date.now()
              if (!this._stalledSinceByView.has(admission.view)) {
                this._stalledSinceByView.set(admission.view, now)
              }
              const failCount = (this._repairFailedCountByView.get(admission.view) ?? 0) + 1
              this._repairFailedCountByView.set(admission.view, failCount)
              if (failCount >= 1 || now - this._stalledSinceByView.get(admission.view) >= escalateDelay) {
                this._escalateRepairRequest(admission.view, admission.leader, true, true)
              }
              this.attempt = crypto.randomUUID()
            }
            throw err
          }
          if ([Err.RPC_TIMEOUT, Err.SEND_ERROR].includes(err?.code)) {
            this.node._emitSafe('warn', Err.wrapError(err))
            hadStatusError = true
            await probeAndEscalate(false, true)
            await this.wait()
            continue
          }
          if ([Err.QC_INVALID, Err.RPC_ILLEGAL].includes(err?.code)) {
            this.node._emitSafe('warn', Err.wrapError(err))
            forceEscalate = true
            hadStatusError = true
            await probeAndEscalate(true, true)
            await this.wait()
            continue
          }
          throw err
        }
        if (reply.pending === true) {
          // F-06: Clear sticky error flags once leader replies cleanly with pending: true so a single
          // transient packet drop cannot collapse scaled multi-minute 100 GiB DB2 inventory grace!
          hadStatusError = false
          forceEscalate = false
          await probeAndEscalate(false, false)
          await this.wait()
          continue
        }
        const { session, boundary, boundarySyncQc, manifestQc } = reply
        let badErr = null
        let verified = null
        if (!session || !utilr.sameAttempt(session, admission) ||
            !util.isNonNegSeq(session.seq) || !util.isHash(session.hash) ||
            !boundary || boundary.seq !== session.seq ||
            !util.asBuffer(boundary.hash)?.equals(util.asBuffer(session.hash))) {
          badErr = fail('repair_status session or boundary is illegal', Err.RPC_ILLEGAL)
        } else {
          // Independently verify deduplicated RepairManifestQC (>= b+1 sigs) + Q-signed boundarySyncQc!
          verified = C.verifyRepairManifestQc(
            manifestQc,
            session,
            boundarySyncQc,
            this.node.pubKeys,
            this.node.quorum,
          )
          if (!verified) {
            badErr = fail('RepairManifestQC failed cryptographic >= b+1 verification', Err.QC_INVALID)
          } else if (verified.db2.repairPages !== this.settings.repairPages) {
            badErr = fail('RepairManifestQC repairPages mismatch', Err.RPC_ILLEGAL)
          }
        }
        if (badErr !== null) {
          // P-5 / S-6: Faulty sticky leader returned an illegal or forged manifest — warn and escalate
          // immediately with statusError: true so replicas rotate cleanly off this leader!
          this.node._emitSafe('warn', badErr)
          forceEscalate = true
          hadStatusError = true
          await probeAndEscalate(true, true)
          await this.wait()
          continue
        }
        this.session = session
        return {
          session,
          boundary: { ...boundary, receipt: verified.receipt },
          boundarySyncQc,
          scrubMeta: verified.scrubMeta,
          db1Donors: verified.db1Donors,
          db2: verified.db2,
        }
      }
    } finally {
      manifestDone = true
      this._onRetiredAck = null
      clearInterval(watchdog)
    }
  }

  // Stream hash-chained logical bft_log slices backwards from boundarySyncQc.entryHash
  // straight into the new DB1 SQLite file as each verified page arrives (O(rpcMaxBytes) RAM!).
  async fetchAndInstallDb1Log(db1Donors, boundary, db1Writer) {
    const donors = [...db1Donors]
    for (const peer of this.node.nodes) {
      if (peer !== this.node.id && !donors.includes(peer)) { donors.push(peer) }
    }
    const keepTarget = this.node.opts.keepTarget ?? 400_000
    const maxRows = keepTarget === 0 ? Infinity : keepTarget
    const maxEntries = this.node.opts.rpcMax ?? util.DEFAULT_RPL_MAX
    const maxBytes = this.node.opts.rpcMaxBytes ?? util.DEFAULT_RPL_MAX_BYTES
    const requiredDone = 2 * this.node.quorum - this.node.nodes.length // b + 1 (UpRight-safe!)

    let expectedSeq = boundary.seq
    let expectedHash = Buffer.from(util.asBuffer(boundary.hash))
    let writtenCount = 0
    let donorCursor = 0
    let donePeers = new Set()

    while (expectedSeq >= 0n && writtenCount < maxRows) {
      this.checkActive()
      const remaining = maxRows === Infinity ? maxEntries : Math.min(maxEntries, maxRows - writtenCount)
      let progressed = false
      let sawRetryable = false
      let lastErr = null

      for (let attempt = 0; attempt < donors.length; attempt++) {
        this.checkActive()
        const donor = donors[(donorCursor + attempt) % donors.length]
        try {
          const reply = await this.requestOnce(donor, 'repair_read_db1_log', {
            session: this.session,
            toSeq: expectedSeq,
            maxEntries: remaining,
            maxBytes,
          }, this.bulkTimeout)
          if (!utilr.sameSession(reply.session, this.session) || !Array.isArray(reply.entries)) {
            throw fail(`donor ${donor} returned invalid DB1 log response`, Err.RPC_ILLEGAL)
          }

          let expSeq = expectedSeq
          let expHash = expectedHash
          const batch = []
          for (const raw of reply.entries) {
            if (!raw || !util.isNonNegSeq(raw.seq) || !util.isView(raw.entryView) ||
                !util.isHash(raw.prevHash) || !util.isHash(raw.prevDigest) ||
                !(raw.entry instanceof Uint8Array) || !util.isHash(raw.entryHash)) {
              throw fail(`donor ${donor} returned malformed bft_log row`, Err.RPC_ILLEGAL)
            }
            if (raw.seq !== expSeq) {
              throw fail(`donor ${donor} returned out-of-order bft_log seq ${raw.seq}`, Err.RPC_ILLEGAL)
            }
            const entry = Buffer.from(util.asBuffer(raw.entry))
            const prevHash = Buffer.from(util.asBuffer(raw.prevHash))
            const prevDigest = Buffer.from(util.asBuffer(raw.prevDigest))
            const computed = C.entryHash(raw.seq, raw.entryView, prevHash, prevDigest, entry)
            if (!computed.equals(expHash)) {
              throw fail(`donor ${donor} served tampered bft_log row at seq ${raw.seq}`, Err.QC_INVALID)
            }
            batch.push({
              seq: raw.seq,
              entryView: raw.entryView,
              prevHash,
              prevDigest,
              entry,
              entryHash: computed,
            })
            expSeq = raw.seq - 1n
            expHash = prevHash
            if (writtenCount + batch.length >= maxRows || expSeq < 0n) { break }
          }

          if (batch.length > 0) {
            db1Writer.writeBatch(batch)
            writtenCount += batch.length
            expectedSeq = expSeq
            expectedHash = expHash
            donePeers = new Set()
            donorCursor = (donorCursor + attempt + 1) % donors.length
            progressed = true
            if (reply.done && expectedSeq >= 0n) { donePeers.add(donor) }
            break
          }

          if (reply.done && writtenCount > 0) {
            donePeers.add(donor)
            if (donePeers.size >= requiredDone) {
              db1Writer.finish()
              return
            }
            continue
          }
          throw fail(`donor ${donor} returned empty bft_log slice at seq ${expectedSeq}`, Err.RPC_ILLEGAL)
        } catch (err) {
          this.checkActive()
          lastErr = Err.wrapError(err)
          if (lastErr.code === Err.VIEW_DIFF) { throw lastErr }
          if (lastErr.code === Err.RPC_TIMEOUT || lastErr.code === Err.SEND_ERROR) {
            sawRetryable = true
          }
          this.node._emitSafe('warn', lastErr)
        }
      }

      if (!progressed) {
        if (writtenCount > 0 && donePeers.size >= requiredDone) {
          break
        }
        if (sawRetryable) {
          await this.wait()
          continue
        }
        throw lastErr ?? fail('all DB1 log donors failed', Err.REPAIR_FAILED)
      }
    }

    if (writtenCount === 0) {
      throw fail('failed to fetch boundary row for DB1', Err.REPAIR_FAILED)
    }
    if (expectedSeq < 0n && !expectedHash.equals(util.ZERO_HASH)) {
      throw fail('DB1 genesis prevHash mismatch', Err.QC_INVALID)
    }
    db1Writer.finish()
  }

  // Direct Target -> Agreeing Donor DB2 group fetch with per-group XXH3-128 verification, failover & transient retry!
  async fetchDb2Group(db2, group, donorOffset) {
    const donors = db2.groupDonors[group]
    const start = group * db2.repairPages + 1
    const count = Math.min(db2.repairPages, db2.pageCount - start + 1)
    const expectedHash = utilr.hashSlice(db2.hashes, group)

    while (true) {
      let lastErr = null
      let sawRetryable = false
      for (let i = 0; i < donors.length; i++) {
        this.checkActive()
        const donor = donors[(donorOffset + i) % donors.length]
        try {
          const reply = await this.requestOnce(donor, 'repair_read_db2', {
            session: this.session, group,
          }, this.bulkTimeout)
          if (!utilr.sameSession(reply.session, this.session) ||
              !utilr.isValidPageTupleList(reply.pages, start, count, db2.pageSize)) {
            throw fail(`donor ${donor} returned invalid DB2 group ${group} pages`, Err.RPC_ILLEGAL)
          }
          const computed = repairGroupDigest(start, reply.pages)
          if (!computed.equals(expectedHash)) {
            throw fail(`donor ${donor} served corrupted DB2 group ${group} (hash mismatch)`, Err.QC_INVALID)
          }
          return reply.pages
        } catch (err) {
          this.checkActive()
          lastErr = Err.wrapError(err)
          if (lastErr.code === Err.VIEW_DIFF) { throw lastErr }
          if (lastErr.code === Err.RPC_TIMEOUT || lastErr.code === Err.SEND_ERROR) {
            sawRetryable = true
          }
          this.node._emitSafe('warn', lastErr)
        }
      }
      if (sawRetryable) {
        await this.wait()
        continue
      }
      throw lastErr ?? fail(`all agreeing donors failed for DB2 group ${group}`, Err.REPAIR_FAILED)
    }
  }

  async install(inventory, manifest, onDb2Touch = null) {
    const { db1Donors, db2, boundary, boundarySyncQc, scrubMeta } = manifest
    this.checkActive()
    this.installing = true
    // P-1: Always enforce timeout_view >= boundarySyncQc.view and voluntary advanceView on EVERY
    // completed repair (never trusting unauthenticated timeout_view/voted_* from a faulted DB1);
    // preservedState is consulted solely to retain a verified higher current_view > boundarySyncQc.view.
    const preservedState = this.settings.reason?.code === Err.REPAIR_CORRUPT
      ? null
      : readPreservedBftState(this.settings.databasePath, {
        pubKeys: this.node.pubKeys,
        quorum: this.node.quorum,
        boundaryView: boundarySyncQc.view,
      })
    this.blankDisk = true
    writeRepairMarker(this.settings.databasePath, {
      session: this.session,
      boundary,
      preservedState,
    })

    const paths = databasePaths(this.settings.databasePath)
    const options = { checkActive: this.checkActive }

    // 1. Stream verified logical bft_log batches straight into a fresh DB1 SQLite file!
    const db1Writer = openDb1LogWriter(this.settings.databasePath, options)
    this.writers.push(db1Writer)
    await this.fetchAndInstallDb1Log(db1Donors, boundary, db1Writer)

    // 2. Fetch differing DB2 page groups directly from agreeing donors and install!
    const fullDb2 = inventory === null ||
      inventory.pageSize !== db2.pageSize ||
      inventory.autoVacuum !== db2.autoVacuum
    onDb2Touch?.()
    const db2Writer = openRepairWriter(paths.db2, db2, { full: fullDb2, ...options })
    this.writers.push(db2Writer)

    const groupCount = utilr.hashCount(db2.hashes)
    const oldCount = fullDb2 ? 0 : utilr.hashCount(inventory.hashes)
    const neededGroups = []
    for (let g = 0; g < groupCount; g++) {
      if (fullDb2 || g >= oldCount || !utilr.hashEqualsAt(inventory.hashes, db2.hashes, g)) {
        neededGroups.push(g)
      }
    }

    for (let i = 0; i < neededGroups.length; i++) {
      const group = neededGroups[i]
      const pages = await this.fetchDb2Group(db2, group, i)
      db2Writer.write(pages)
    }
    db2Writer.finish(db2.pageCount)
    this.writers.length = 0

    // 3. Stream-verify installed DB1 & DB2 and finalize certified metadata & safe bft_state!
    // S-11: All donor fetches are complete; boundarySyncQc + manifestQc remain permanently valid across view changes.
    this.finalizing = true
    await finalizeRepair(this.settings.databasePath, {
      db2,
      boundary,
      boundarySyncQc,
      scrubMeta,
      preservedState,
      nodeId: this.node.id,
      pubKeys: this.node.pubKeys,
      quorum: this.node.quorum,
    }, options)
    this.checkActive()
    const installedSession = { ...this.session, blankDisk: this.blankDisk }
    // M-4: Persist .installed marker BEFORE removing .repair so a crash before open() still notifies leader!
    writeInstalledMarker(this.settings.databasePath, installedSession)
    this.close()
    removeRepairMarker(this.settings.databasePath)
  }

  _sendCancelBestEffort(session) {
    if (!session) { return }
    try {
      Promise.resolve(this.node._send(session.leader, C.encodeSignedFrame({
        from: this.node.id,
        type: 'repair_cancel',
        cid: this.nextRpcCid(),
        session,
      }, this.node.secretKey, this.node.clusterId))).catch(noop)
    } catch {}
  }

  async run() {
    let invPromise = null
    let db2Touched = false
    try {
      while (true) {
        const admission = await this.admit()
        if (!db2Touched && invPromise === null) { invPromise = this.localInventory() }
        try {
          const [inv, manifest] = await Promise.all([
            db2Touched ? null : invPromise,
            this.awaitManifest(admission),
          ])
          const inventory = db2Touched ? null : inv
          await this.install(inventory, manifest, () => { db2Touched = true })
          return { ...this.session, blankDisk: this.blankDisk }
        } catch (err) {
          for (const writer of this.writers.splice(0)) {
            try { writer.close() } catch (e) { this.node._emitSafe('warn', Err.wrapError(e)) }
          }
          if (this.active && [Err.VIEW_DIFF, Err.NOT_LEADER, Err.REPAIR_FAILED].includes(err?.code)) {
            const wasInstalling = this.installing
            if (wasInstalling && err?.code === Err.REPAIR_FAILED) {
              this._sendCancelBestEffort(this.session ?? this.admission)
            }
            this.installing = false
            this.finalizing = false
            this._viewAborted = false
            this.admission = null
            this.session = null
            if (wasInstalling) { this.attempt = crypto.randomUUID() }
            await this.wait()
            continue
          }
          throw err
        }
      }
    } catch (err) {
      this._sendCancelBestEffort(this.session ?? this.admission)
      this.close(err)
      if (invPromise !== null) { await invPromise.catch(noop) }
      throw err
    }
  }
}

class RepairInstalled {
  constructor(node, session, opts = {}) {
    this.node = node
    this.session = session
    this.rpcTimeout = opts.rpcTimeout ?? 500
    this.retryMs = opts.retryMs ?? 100
    this.cid = null
    this.nextCid = randomRpcCid()
    this.timer = null
    this.active = true
    this._onChange = (st) => {
      if (st.view > session.view || (st.view === session.view && st.leader !== null && st.leader !== session.leader)) {
        this.close(true)
      }
    }
  }

  start() {
    this.node.on('change', this._onChange)
    this._onChange(this.node)
    this.send()
  }

  send() {
    if (!this.active || !this.node.isOpen) { return }
    const cid = this.nextCid
    this.nextCid = cid === util.MAX_UINT64 ? 1n : cid + 1n
    this.cid = cid
    const retry = () => { if (this.cid === cid) { this.retry() } }
    this.timer = setTimeout(retry, this.rpcTimeout)
    try {
      Promise.resolve(this.node._send(this.session.leader, C.encodeSignedFrame({
        from: this.node.id,
        type: 'repair_installed',
        cid,
        session: this.session,
        blankDisk: Boolean(this.session.blankDisk),
      }, this.node.secretKey, this.node.clusterId))).catch(retry)
    } catch { retry() }
  }

  retry() {
    if (!this.active) { return }
    clearTimeout(this.timer)
    this.cid = null
    this.timer = setTimeout(() => this.send(), this.retryMs)
  }

  // S-14.2: Consume an already-decoded signed message from MonsterNode.onReceive() (zero double Ed25519 verify).
  handleMessage(msg) {
    if (!this.active) { return false }
    if (msg.cid !== this.cid || msg.from !== this.session.leader) { return false }
    if (msg.type === 'repair_ack') {
      this.close(true)
      return true
    }
    if (msg.type === 'repair_err') {
      const code = (msg.error ?? msg).code
      if ([Err.NOT_LEADER, Err.VIEW_DIFF, Err.REPAIR_FAILED].includes(code)) { this.close(true) }
      else { this.retry() }
      return true
    }
    return false
  }

  receive(frame) {
    if (!this.active) { return false }
    let msg
    try { msg = C.decodeSignedFrame(frame, this.node.pubKeys) } catch { return false }
    return this.handleMessage(msg)
  }

  close(completed = false) {
    if (!this.active) { return }
    this.active = false
    this.cid = null
    clearTimeout(this.timer)
    this.node.removeListener('change', this._onChange)
    if (completed) {
      try { removeInstalledMarker(this.node.databasePath) } catch {}
    }
  }
}

export { RepairTarget, RepairInstalled }

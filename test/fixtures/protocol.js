import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { pack } from 'msgpackr'
import { MonsterProc } from '../../src/proc.js'
import { openApplyDatabase, readDatabase, readState, databasePaths } from '../../src/storage.js'
import { encodeFrame, decodeFrame, decodePayload } from '../../src/wire.js'
import { EMPTY_PATCHSET_HASH, digestWireCmd } from '../../src/utilm.js'
import { rpcId } from './rpc-id.js'

const roles = ['procA', 'procB', 'procC']
const seed = Buffer.alloc(16, 1)
const record = (term=1n, entry='') => ({ term, entry: Buffer.from(entry) })
const cmd = (items=[Buffer.from('item')], matchIndex=[0n, 0n, 0n]) =>
  pack({ type: 'cmd', items, matchIndex })
const append = (fields={}) => ({
  type: 'append', cid: 1n, term: 1n, termP: -1n, seqP: -1n, commitSeq: -1n,
  ...(fields.data === undefined ? { replCancelled: false } : {}), ...fields,
})
const outputs = (reply) => (reply?.outputs ?? []).map(decodePayload)
const messages = (reply, type, to) => outputs(reply).filter((item) =>
  item.message.type === type && (to === undefined || item.to === to)).map((item) => item.message)

// Each ordered input is delivered to all three real Procs, preserving a
// restartable majority. Tests supply remote cluster and Apply responses.
function protocol(opts={}, nodes=['a', 'b', 'c'], id='a') {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'monsterft-protocol-'))
  const base = path.join(directory, id)
  const paths = databasePaths(base)
  const diagnostics = []
  let procs
  let db2
  let cid = 0
  let sent = []
  let staged = null
  const f = {
    base, paths, nodes, id, diagnostics,
    get proc() { return procs[0] },
    get procs() { return procs },
    get db2() { return db2 },
    get staged() { return staged },
    outputs, messages,
    state() { return readDatabase(paths.procA, readState) },
    rows() { return readDatabase(paths.procA, (db) => db.prepare('SELECT * FROM raft_log ORDER BY seq').all()) },
    request(proc, msg) {
      const request = { cid: rpcId(`local-${++cid}`), ...msg }
      proc.onReceive(encodeFrame(request), 'gate')
      return sent.find((item) => item.role === proc.role && item.reply.cid === request.cid)?.reply
    },
    open() {
      sent = []
      procs = roles.map((role) => {
        const proc = new MonsterProc(role, id, nodes, (to, frame) => {
          const reply = decodeFrame(frame)
          sent.push({ role, reply })
          f.onSend?.(proc, reply)
        }, base, {
          electionTimeout: 150, appendTimeout: 500, localTimeout: 60_000,
          scrubPages: 0, keepTarget: 0, ...opts,
        })
        for (const type of ['warn', 'error']) {
          proc.on(type, (error) => diagnostics.push({ role, type, error }))
        }
        return proc
      })
      for (const proc of procs) f.request(proc, { type: 'hello', seed })
      for (const proc of procs) f.request(proc, { type: 'open' })
      db2 = openApplyDatabase(base, seed)
      for (const type of ['capture', 'adopt', 'reconcile']) {
        for (const proc of procs) {
          if (f.request(proc, { type })?.type !== 'ack') throw proc._fatalError ?? new Error(type)
        }
      }
      f.input('start', { frame: encodeFrame({
        type: 'ack', cid: rpcId('ready'), pageCount: Number(db2.prepare('PRAGMA page_count').get().page_count),
      }) })
      return f
    },
    input(type, fields={}) {
      const request = {
        type, tickCount: f.proc.tickCount + 1n,
        timems: f.proc.executor.timems, ...fields,
      }
      const replies = procs.map((proc) => f.request(proc, request))
      return replies.every((reply) => reply?.type === 'err') ? undefined : replies[0]
    },
    rpc(message, from=nodes.find((peer) => peer !== id), timems=f.proc.executor.timems) {
      return f.input('cluster_message', { timems,
        frame: encodeFrame({ to: id, message: { from, ...message } }),
      })
    },
    tick(timems) { return f.input('tick', { timems }) },
    elect() {
      const election = f.tick(f.proc.executor.timers.get(f.proc.engine.electionTimer).due)
      let reply
      for (const from of nodes.filter((peer) => peer !== id).slice(0, f.proc.engine.quorum - 1)) {
        const { term, termP, seqP } = messages(election, 'vote_request', from)[0]
        reply = f.rpc({ type: 'vote', term, termP, seqP, voteGranted: true }, from)
      }
      return reply
    },
    complete(execute, outcomes=execute.items?.map(() => [0, 'ok']) ?? [], digest, patchsetHash) {
      const zero = Buffer.alloc(16)
      patchsetHash = patchsetHash ?? (execute.seq === 0n ? zero : EMPTY_PATCHSET_HASH)
      digest = digest ?? (execute.seq === 0n
        ? zero
        : digestWireCmd(execute.term, execute.seq, patchsetHash, outcomes))
      const receipt = { seq: execute.seq, entry_hash: execute.entryHash, local_digest: digest }
      const defer = execute.deferCommit ?? (execute.seq > 0n)
      if (defer) {
        staged = { ...receipt }
      } else {
        db2.prepare('UPDATE monsterft_meta_apply SET seq=?, entry_hash=?, local_digest=?')
          .run(receipt.seq, receipt.entry_hash, digest)
        staged = null
      }
      return f.input('apply_result', { frame: encodeFrame({
        type: 'ack', cid: execute.cid, tickCount: execute.tickCount, receipt, outcomes, patchsetHash,
      }) })
    },
    completeCommit(commit) {
      if (!staged || staged.seq !== commit.seq || !Buffer.from(staged.entry_hash).equals(Buffer.from(commit.entryHash))) {
        throw new Error('no matching staged DB2 transaction in protocol fixture')
      }
      db2.prepare('UPDATE monsterft_meta_apply SET seq=?, entry_hash=?, local_digest=?')
        .run(staged.seq, staged.entry_hash, staged.local_digest)
      staged = null
      return f.input('apply_commit_result', { frame: encodeFrame({
        type: 'ack', cid: commit.cid, tickCount: commit.tickCount,
      }) })
    },
    completeRollback(rollback) {
      staged = null
      return f.input('apply_rollback_result', { frame: encodeFrame({
        type: 'ack', cid: rollback.cid, tickCount: rollback.tickCount,
      }) })
    },
    setup() {
      const reply = f.rpc(append({ data: [record()], commitSeq: 0n }))
      f.complete(messages(reply, 'execute', 'apply')[0])
      return f
    },
    leader() {
      const election = f.elect()
      let reply
      for (const to of nodes.filter((peer) => peer !== id).slice(0, f.proc.engine.quorum - 1)) {
        const page = messages(election, 'append', to).find((msg) => msg.data)
        reply = f.rpc({ type: 'ack', term: page.term, cid: page.cid, seq: 0n }, to)
      }
      f.complete(messages(reply, 'execute', 'apply')[0])
      return f
    },
    stop() {
      for (const proc of procs ?? []) proc.close()
      staged = null
      if (db2) { db2.close(); db2 = null }
    },
    reopen() { f.stop(); return f.open() },
    close() { f.stop(); fs.rmSync(directory, { recursive: true, force: true }) },
  }
  try { return f.open() } catch (err) { f.close(); throw err }
}

export { protocol, append, record, cmd, outputs, messages }

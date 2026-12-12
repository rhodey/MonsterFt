import test from 'tape'
import { rpcId } from './fixtures/rpc-id.js'
import { randomUUID } from 'node:crypto'
import { z } from 'zod'
import { schemas, logSchemas, raftSchemas, isCid, isRpcCid, MAX_UINT64, validate, normalizeRaftOptions } from '../src/util.js'
import { SQLiteLog } from '../src/log.js'
import { Random } from '../src/random.js'
import * as Err from '../src/error.js'

const max = 9_223_372_036_854_775_807n
const append = (fields = {}) => ({
  type: 'append', cid: 1n, term: 1n, termP: -1n, seqP: -1n,
  commitSeq: -1n, ...(fields.data === undefined ? { replCancelled: false } : {}), ...fields,
})

test('RPC identifiers require generated lengths while member IDs can be one character', (t) => {
  for (const value of [undefined, null, '', 'a', 'a'.repeat(31), 32]) {
    t.notOk(schemas.cid.validate(value), 'CID schema rejects an invalid or short identifier')
    t.notOk(isCid(value), 'CID predicate rejects the same identifier')
  }
  for (const value of ['a'.repeat(32), new Random(Buffer.alloc(16, 1)).cid(), randomUUID()]) {
    t.ok(schemas.cid.validate(value), 'CID schema accepts generated request formats and the minimum length')
    t.ok(isCid(value), 'CID predicate accepts the same identifier')
  }
  for (const value of [undefined, null, 0n, -1n, MAX_UINT64 + 1n, 1, 'a'.repeat(32)]) {
    t.notOk(schemas.rpcCid.validate(value), 'cluster RPC CID schema rejects zero, overflow, numbers, and strings')
    t.notOk(isRpcCid(value), 'cluster RPC CID predicate rejects the same value')
  }
  for (const value of [1n, MAX_UINT64, new Random(Buffer.alloc(16, 1)).rpcCid()]) {
    t.ok(schemas.rpcCid.validate(value), 'cluster RPC CID schema accepts positive u64 BigInts')
    t.ok(isRpcCid(value), 'cluster RPC CID predicate accepts the same value')
  }
  t.ok(raftSchemas.commit.validate({ type: 'commit', term: 1n, seq: 0n }), 'commit schema accepts valid one-way hint')
  for (const bad of [{ type: 'commit', term: -1n, seq: 0n }, { type: 'commit', term: 1n, seq: -1n }, { type: 'commit', term: 1, seq: 0n }]) {
    t.notOk(raftSchemas.commit.validate(bad), 'commit schema rejects invalid term/seq')
  }
  t.ok(schemas.id.validate('a'), 'a one-character member ID remains valid')
  for (const value of ['', null, 1]) t.notOk(schemas.id.validate(value))
  t.ok(logSchemas.election.validate({ term: 1n, votedFor: 'a' }), 'persisted votes use member IDs')
  t.notOk(logSchemas.election.validate({ term: 1n, votedFor: '' }), 'empty member IDs remain invalid')
  t.end()
})

test('protocol schema validation preserves original objects and byte views', (t) => {
  const payload = Buffer.from([0, 255, 7])
  const extra = { nested: Buffer.from('extension') }
  const msg = append({ extra, data: [{ term: 0n, entry: payload, extra }] })
  const before = Reflect.ownKeys(msg)
  t.equal(validate(raftSchemas.append, msg, 'append'), msg)
  t.equal(msg.data[0].entry, payload, 'payload identity is preserved')
  t.equal(msg.extra, extra, 'additional fields remain intact')
  t.equal(msg.data[0].extra, extra, 'nested additional fields remain intact')
  t.deepEqual(Reflect.ownKeys(msg), before, 'no fields are inserted or removed')
  t.ok(raftSchemas.append.validate(append()), 'heartbeat needs no data field')
  t.ok(raftSchemas.append.validate(append({ data: undefined })), 'undefined remains a heartbeat')
  t.notOk(raftSchemas.append.validate(append({ data: [] })), 'empty records are not a heartbeat')
  for (const replCancelled of [undefined, null, 0, 1, 'true']) {
    t.notOk(raftSchemas.append.validate(append({ replCancelled })), 'heartbeat requires a boolean cancellation flag')
  }
  t.ok(raftSchemas.append.validate(append({ replCancelled: true })), 'true cancellation is valid on a heartbeat')
  for (const replCancelled of [false, true]) {
    t.notOk(raftSchemas.append.validate(append({ data: [{ term: 0n, entry: payload }], replCancelled })),
      'data pages do not carry cancellation notifications')
  }
  t.ok(schemas.bytes.validate(new Uint8Array([1])))
  t.notOk(schemas.buffer.validate(new Uint8Array([1])), 'Buffer-only fields are not broadened')
  t.end()
})

test('protocol schemas retain bigint and hash boundaries without coercion', (t) => {
  for (const [name, good, bad] of [
    ['term', [0n, max], [-1n, max + 1n, 1, '1']],
    ['seq', [-1n, 0n, max], [-2n, max + 1n, 1, '1']],
    ['nonnegativeSeq', [0n, max], [-1n, max + 1n, 1]],
    ['tickCount', [0n, max], [-1n, max + 1n, 1, '1']],
    ['timems', [0, Number.MAX_SAFE_INTEGER], [-1, 1.5, Number.MAX_SAFE_INTEGER + 1, 1n]],
  ]) {
    for (const value of good) t.ok(schemas[name].validate(value), `${name} accepts ${value}`)
    for (const value of bad) t.notOk(schemas[name].validate(value), `${name} rejects ${value}`)
  }
  for (const name of ['hash', 'digest']) {
    t.ok(schemas[name].validate(Buffer.alloc(16)))
    for (const length of [0, 15, 17, 32]) t.notOk(schemas[name].validate(Buffer.alloc(length)))
  }
  t.ok(schemas.digest.validate(new Uint8Array(16)), 'SQLite byte views remain valid digests')
  t.notOk(schemas.hash.validate(new Uint8Array(16)), 'wire hashes remain Buffers')
  t.ok(schemas.seed.validate(Buffer.alloc(16, 1)))
  t.notOk(schemas.seed.validate(Buffer.alloc(16)), 'all-zero seed is rejected')
  t.end()
})

test('protocol validation reports field paths without exposing Zod errors', (t) => {
  t.throws(() => validate(raftSchemas.append,
    append({ data: [{ term: 0n, entry: Buffer.alloc(0) }, { term: -1n, entry: Buffer.alloc(0) }] }),
    'append'), (err) => err instanceof Err.ErrorWithCode &&
      err.code === Err.RPC_ILLEGAL && err.message === 'append data[1].term is illegal')
  const result = z.looseObject({ results: z.array(z.union([
    z.tuple([z.literal(0), z.unknown()]), z.tuple([z.literal(1), z.string()]),
  ])) })
  t.throws(() => validate(result, { results: [[1, 4]] }, 'result', Err.MONSTER_CORRUPT),
    (err) => err instanceof Err.ErrorWithCode && err.code === Err.MONSTER_CORRUPT &&
      err.message === 'result results[0][1] is corrupt', 'nested union keeps its full field path')
  t.end()
})

test('vote replies require both uncoerced candidate log coordinates', (t) => {
  const vote = { type: 'vote', term: 4n, termP: 2n, seqP: 9n, voteGranted: true }
  t.equal(validate(raftSchemas.vote, vote, 'vote'), vote, 'valid replies retain their original fields')
  for (const field of ['termP', 'seqP']) {
    for (const value of [-1n, 0n, max]) {
      t.ok(raftSchemas.vote.validate({ ...vote, [field]: value }), `${field} accepts ${value}`)
    }
    for (const value of [undefined, null, -2n, max + 1n, 1, '1']) {
      t.notOk(raftSchemas.vote.validate({ ...vote, [field]: value }), `${field} rejects ${value}`)
    }
    const missing = { ...vote }
    delete missing[field]
    t.notOk(raftSchemas.vote.validate(missing), `missing ${field} is rejected`)
  }
  t.end()
})

test('Raft ack_err headers leave success fields and error normalization to their owners', (t) => {
  const error = { type: 'err', cid: 1n, term: 9n }
  t.ok(raftSchemas.ack_err.validate(error), 'error body fields may be absent')
  t.ok(raftSchemas.ack_err.validate({ ...error, code: 'native', message: 17, logSeq: 'bad' }),
    'normalization and optional hint fallback remain owner decisions')
  t.ok(raftSchemas.ack_err.validate({ type: 'ack', cid: 1n, term: 9n }),
    'ACK body requirements depend on the outstanding request')
  t.notOk(raftSchemas.ack_err.validate({ ...error, term: max + 1n }))
  t.notOk(raftSchemas.ack_err.validate({ ...error, cid: 0n }))
  t.notOk(raftSchemas.ack_err.validate({ ...error, cid: rpcId('string') }))
  t.notOk(raftSchemas.ack_err.validate({ ...error, type: 'vote' }))
  t.end()
})

test('append schema rejects MAX_INT seqP and undefined options fall back to defaults', (t) => {
  t.throws(() => validate(raftSchemas.append, append({ seqP: max }), 'append'),
    (err) => err.code === Err.RPC_ILLEGAL, 'heartbeat with seqP = MAX_INT is rejected as RPC_ILLEGAL')
  t.throws(() => validate(raftSchemas.append,
    append({ seqP: max - 1n, data: [{ term: 1n, entry: Buffer.alloc(0) }, { term: 1n, entry: Buffer.alloc(0) }] }), 'append'),
  (err) => err.code === Err.RPC_ILLEGAL, 'data append overflowing MAX_INT is rejected as RPC_ILLEGAL')
  t.doesNotThrow(() => validate(raftSchemas.append, append({ seqP: max - 1n }), 'append'))

  const opts = normalizeRaftOptions({
    electionTimeout: undefined, appendTimeout: undefined, rpcMax: undefined, rpcMaxBytes: undefined,
  })
  t.equal(opts.electionTimeout, 1500)
  t.equal(opts.appendTimeout, 1500)
  t.ok(opts.rpcMax > 0)
  t.ok(opts.rpcMaxBytes > 0)
  t.throws(() => normalizeRaftOptions({ electionTimeout: null }), (err) => err.code === Err.ARGUMENT_ILLEGAL)

  const log = new SQLiteLog('/tmp/unused-log-opts.sqlite', { iterStepSize: undefined })
  t.equal(log.iterStepSize, 1024)
  t.throws(() => new SQLiteLog('/tmp/unused-log-opts.sqlite', { iterStepSize: null }),
    (err) => err.code === Err.ARGUMENT_ILLEGAL)
  t.end()
})

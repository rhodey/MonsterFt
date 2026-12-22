import { Packr, Unpackr } from 'msgpackr'
import { RESERVE_START_SPACE } from 'msgpackr/pack'
import * as Err from './error.js'
import { HASH_BYTES, hash as checksum, envPositiveInt } from './util.js'

const MAX_FRAME_BYTES = 64 * 1024 * 1024
const MIN_FRAME_BYTES = 64 // Ed25519 signature header size
const MAX_DEPTH = 128
const MAX_SLAB_BYTES = 64 * 1024
const RESET_SLAB = Buffer.allocUnsafeSlow(8 * 1024)

function maxFrameBytes() {
  const limit = envPositiveInt('FT_MAX_FRAME_BYTES', MAX_FRAME_BYTES)
  if (limit <= MIN_FRAME_BYTES || limit > 0xffff_ffff) {
    throw new Err.ErrorWithCode('FT_MAX_FRAME_BYTES is illegal', Err.ARGUMENT_ILLEGAL)
  }
  return limit
}

const encoder = new Packr({ useRecords: false, sequential: false })
const decoder = new Unpackr({ useRecords: false, int64AsType: 'bigint' })
const copyDecoder = new Unpackr({ useRecords: false, int64AsType: 'bigint', copyBuffers: true })

function assertDepth(value, depth = 0, code = Err.FRAME_CORRUPT) {
  if (depth > MAX_DEPTH) {
    throw new Err.ErrorWithCode('value exceeds maximum nesting depth', code)
  }
  if (value === null || typeof value !== 'object' || value instanceof Uint8Array) { return }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) { assertDepth(value[i], depth + 1, code) }
    return
  }
  if (value instanceof Map) {
    for (const [k, v] of value.entries()) {
      assertDepth(k, depth + 1, code)
      assertDepth(v, depth + 1, code)
    }
    return
  }
  if (value instanceof Set) {
    for (const item of value.values()) { assertDepth(item, depth + 1, code) }
    return
  }
  for (const key of Object.keys(value)) { assertDepth(value[key], depth + 1, code) }
}

const errorFromWire = (value) => Err.wrapError(value)

function errorToWire(error, includeStack = true) {
  const err = Err.wrapError(error)
  const value = { message: err.message, code: err.code, sqlCode: err.sqlCode }
  if (includeStack && typeof err.stack === 'string') { value.stack = err.stack }
  return value
}

function detachEncoded(packed, limit) {
  const oversizeSlab = packed.buffer.byteLength > MAX_SLAB_BYTES
  if (oversizeSlab) {
    encoder.useBuffer(RESET_SLAB)
    encoder.position = RESET_SLAB.length
  }
  if (packed.length === 0 || packed.length > limit) {
    throw new Err.ErrorWithCode('message exceeds frame limit', Err.FRAME_CORRUPT)
  }
  if (oversizeSlab && packed.buffer.byteLength > packed.length * 2) {
    return Buffer.from(packed)
  }
  return packed
}

function encodePayload(value) {
  assertDepth(value, 0, Err.FRAME_CORRUPT)
  const limit = maxFrameBytes() - HASH_BYTES
  return detachEncoded(encoder.pack(value), limit)
}

function decodePayload(payload) {
  try {
    const limit = maxFrameBytes() - HASH_BYTES
    if (!Buffer.isBuffer(payload)) { throw new Error('payload must be Buffer') }
    if (payload.length === 0 || payload.length > limit) {
      throw new Error('payload length is illegal')
    }
    const value = (payload.buffer.byteLength > MAX_SLAB_BYTES ? copyDecoder : decoder).unpack(payload)
    assertDepth(value, 0, Err.FRAME_CORRUPT)
    return value
  } catch (err) {
    if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
    throw Err.wrapError(err, Err.FRAME_CORRUPT, 'message decode ')
  }
}

function encodeFrame(value) {
  assertDepth(value, 0, Err.FRAME_CORRUPT)
  const limit = maxFrameBytes()
  const frame = detachEncoded(encoder.pack(value, RESERVE_START_SPACE | HASH_BYTES), limit)
  checksum(frame.subarray(HASH_BYTES)).copy(frame, 0)
  return frame
}

function verifyFrame(frame) {
  const limit = maxFrameBytes()
  if (!Buffer.isBuffer(frame) || frame.length <= HASH_BYTES) {
    throw new Err.ErrorWithCode('frame is incomplete', Err.FRAME_CORRUPT)
  }
  if (frame.length > limit) {
    throw new Err.ErrorWithCode('frame exceeds maximum length', Err.FRAME_CORRUPT)
  }
  const payload = frame.subarray(HASH_BYTES)
  if (!checksum(payload).equals(frame.subarray(0, HASH_BYTES))) {
    throw new Err.ErrorWithCode('frame checksum differs', Err.FRAME_CORRUPT)
  }
  return payload
}

const decodeFrame = (frame) => decodePayload(verifyFrame(frame))

export {
  MAX_FRAME_BYTES,
  MAX_DEPTH,
  maxFrameBytes,
  assertDepth,
  encodePayload,
  decodePayload,
  checksum,
  encodeFrame,
  verifyFrame,
  decodeFrame,
  errorToWire,
  errorFromWire,
}

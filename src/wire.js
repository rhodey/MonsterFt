import { Packr, Unpackr } from 'msgpackr'
import { RESERVE_START_SPACE } from 'msgpackr/pack'
import * as Err from './error.js'
import { HASH_BYTES, hash as checksum, envPositiveInt } from './util.js'

const MAX_FRAME_BYTES = 64 * 1024 * 1024
const MAX_DEPTH = 128
const MAX_SLAB_BYTES = 64 * 1024
const RESET_SLAB = Buffer.allocUnsafeSlow(8 * 1024)

function maxFrameBytes() {
  const limit = envPositiveInt('FT_MAX_FRAME_BYTES', MAX_FRAME_BYTES)
  if (limit <= HASH_BYTES || limit > 0xffff_ffff) {
    throw new Err.ErrorWithCode('FT_MAX_FRAME_BYTES is illegal', Err.ARGUMENT_ILLEGAL)
  }
  return limit
}

const encoder = new Packr({ useRecords: false, sequential: false })
const decoder = new Unpackr({ useRecords: false, int64AsType: 'bigint' })
const copyDecoder = new Unpackr({ useRecords: false, int64AsType: 'bigint', copyBuffers: true })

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

function validateMsgPack(payload, maxDepth = MAX_DEPTH) {
  const end = payload.length
  if (end === 0) { throw new Error('empty payload') }
  let pos = 0
  const stack = []
  let need = 1
  while (true) {
    if (need === 0) {
      if (stack.length === 0) { break }
      need = stack.pop()
      continue
    }
    if (pos >= end) { throw new Error('unexpected end of input') }
    need--
    const b = payload[pos++]
    if (b <= 0x7f || b >= 0xe0 || b === 0xc0 || b === 0xc2 || b === 0xc3) { continue }
    if (b === 0xc1) { throw new Error('illegal msgpack byte') }
    let skip = 0
    let children = -1
    if (b >= 0x80 && b <= 0x8f) { children = (b & 0x0f) * 2 }
    else if (b >= 0x90 && b <= 0x9f) { children = b & 0x0f }
    else if (b >= 0xa0 && b <= 0xbf) { skip = b & 0x1f }
    else if (b === 0xcc || b === 0xd0) { skip = 1 }
    else if (b === 0xcd || b === 0xd1) { skip = 2 }
    else if (b === 0xce || b === 0xd2 || b === 0xca) { skip = 4 }
    else if (b === 0xcf || b === 0xd3 || b === 0xcb) { skip = 8 }
    else if (b === 0xd4) { skip = 2 }
    else if (b === 0xd5) { skip = 3 }
    else if (b === 0xd6) { skip = 5 }
    else if (b === 0xd7) { skip = 9 }
    else if (b === 0xd8) { skip = 17 }
    else if (b === 0xc4 || b === 0xd9) {
      if (pos + 1 > end) { throw new Error('truncated length') }
      skip = payload[pos++]
    } else if (b === 0xc5 || b === 0xda) {
      if (pos + 2 > end) { throw new Error('truncated length') }
      skip = payload.readUInt16BE(pos); pos += 2
    } else if (b === 0xc6 || b === 0xdb) {
      if (pos + 4 > end) { throw new Error('truncated length') }
      skip = payload.readUInt32BE(pos); pos += 4
    } else if (b === 0xc7) {
      if (pos + 2 > end) { throw new Error('truncated ext') }
      skip = payload[pos++] + 1
    } else if (b === 0xc8) {
      if (pos + 3 > end) { throw new Error('truncated ext') }
      skip = payload.readUInt16BE(pos) + 1; pos += 2
    } else if (b === 0xc9) {
      if (pos + 5 > end) { throw new Error('truncated ext') }
      skip = payload.readUInt32BE(pos) + 1; pos += 4
    } else if (b === 0xdc) {
      if (pos + 2 > end) { throw new Error('truncated array') }
      children = payload.readUInt16BE(pos); pos += 2
    } else if (b === 0xdd) {
      if (pos + 4 > end) { throw new Error('truncated array') }
      children = payload.readUInt32BE(pos); pos += 4
    } else if (b === 0xde) {
      if (pos + 2 > end) { throw new Error('truncated map') }
      children = payload.readUInt16BE(pos) * 2; pos += 2
    } else if (b === 0xdf) {
      if (pos + 4 > end) { throw new Error('truncated map') }
      children = payload.readUInt32BE(pos) * 2; pos += 4
    }
    if (skip > end - pos) { throw new Error('truncated payload') }
    pos += skip
    if (children >= 0) {
      if (children > end - pos) { throw new Error('container exceeds payload length') }
      if (children > 0) {
        if (stack.length >= maxDepth) { throw new Error('message exceeds maximum nesting depth') }
        stack.push(need)
        need = children
      }
    }
  }
  if (pos !== end) { throw new Error('trailing bytes') }
}

function encodePayload(value) {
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
    validateMsgPack(payload, MAX_DEPTH)
    return (payload.buffer.byteLength > MAX_SLAB_BYTES ? copyDecoder : decoder).unpack(payload)
  } catch (err) {
    if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
    throw Err.wrapError(err, Err.FRAME_CORRUPT, 'message decode ')
  }
}

function framePayload(payload, hash) {
  const limit = maxFrameBytes() - HASH_BYTES
  if (!Buffer.isBuffer(payload) || payload.length === 0 || payload.length > limit) {
    throw new Err.ErrorWithCode('frame length is illegal', Err.FRAME_CORRUPT)
  }
  if (!Buffer.isBuffer(hash) || hash.length !== HASH_BYTES) {
    throw new Err.ErrorWithCode('frame checksum length is illegal', Err.FRAME_CORRUPT)
  }
  return Buffer.concat([hash, payload])
}

function encodeFrame(value) {
  const limit = maxFrameBytes()
  // Encode directly after the space reserved for the checksum.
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
  MAX_FRAME_BYTES, MAX_DEPTH, maxFrameBytes,
  encodePayload, decodePayload, checksum, framePayload,
  encodeFrame, verifyFrame, decodeFrame, errorToWire, errorFromWire,
}

import net from 'node:net'
import { Duplex } from 'node:stream'
import * as Err from '../error.js'
import { maxFrameBytes as defaultMaxFrameBytes } from '../wire.js'

const noop = () => {}
const FRAME_HEADER_BYTES = 8
const FRAME_HEADER_MAGIC = 0x4d4e_5354
const MAX_FRAME_BYTES = 64 * 1024 * 1024
const MAX_QUEUED_BYTES = 128 * 1024 * 1024
const MAX_QUEUED_MESSAGES = 64
const READABLE_HIGH_WATER_MARK = 4
const KEEPALIVE_MS = 5_000

function frameHeaderCheck(length) {
  let x = (length ^ FRAME_HEADER_MAGIC) >>> 0
  x = Math.imul(x ^ (x >>> 16), 0x85eb_ca6b) >>> 0
  x = Math.imul(x ^ (x >>> 13), 0xc2b2_ae35) >>> 0
  return (x ^ (x >>> 16)) >>> 0
}

function encodeFrameHeader(length) {
  const header = Buffer.allocUnsafe(FRAME_HEADER_BYTES)
  header.writeUInt32BE(length, 0)
  header.writeUInt32BE(frameHeaderCheck(length), 4)
  return header
}

function frameOptions(opts = {}) {
  const maxFrameBytes = opts.maxFrameBytes ?? defaultMaxFrameBytes()
  const maxQueuedBytes = opts.maxQueuedBytes ?? Math.max(MAX_QUEUED_BYTES, maxFrameBytes * 2)
  const maxQueuedMessages = opts.maxQueuedMessages ?? MAX_QUEUED_MESSAGES
  if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 0 || maxFrameBytes > 0xffff_ffff) {
    throw new Err.ErrorWithCode('illegal maxFrameBytes', Err.ARGUMENT_ILLEGAL)
  }
  if (!Number.isSafeInteger(maxQueuedBytes) || maxQueuedBytes < FRAME_HEADER_BYTES) {
    throw new Err.ErrorWithCode('illegal maxQueuedBytes', Err.ARGUMENT_ILLEGAL)
  }
  if (!Number.isSafeInteger(maxQueuedMessages) || maxQueuedMessages < 1) {
    throw new Err.ErrorWithCode('illegal maxQueuedMessages', Err.ARGUMENT_ILLEGAL)
  }
  return { maxFrameBytes, maxQueuedBytes, maxQueuedMessages }
}

class FrameSocket extends Duplex {
  constructor(socket, opts = {}) {
    super({ objectMode: true, allowHalfOpen: false, readableHighWaterMark: READABLE_HIGH_WATER_MARK })
    const limits = frameOptions(opts)
    this.socket = socket
    this.maxFrameBytes = limits.maxFrameBytes
    this.maxQueuedBytes = limits.maxQueuedBytes
    this.maxQueuedMessages = limits.maxQueuedMessages
    this.queuedBytes = 0
    this.queuedMessages = 0
    this.writeOnly = Boolean(opts.writeOnly)
    if (opts.bodyTimeout !== undefined && (!Number.isSafeInteger(opts.bodyTimeout) || opts.bodyTimeout < 1)) {
      throw new Err.ErrorWithCode('illegal bodyTimeout', Err.ARGUMENT_ILLEGAL)
    }
    this.bodyTimeout = opts.bodyTimeout ?? null
    this._bodyTimer = null
    this.header = Buffer.allocUnsafe(FRAME_HEADER_BYTES)
    this.headerSize = 0
    this.remaining = null
    this.parts = []
    this.chunk = null
    this.offset = 0
    this.blocked = false
    this.receiving = false
    this.ended = false
    this.on('error', noop)
    const receive = () => this._receive()
    const end = () => { this.ended = true; this._receive() }
    const error = (err) => this.destroy(Err.wrapError(err))
    socket.on('readable', receive)
    socket.on('end', end)
    socket.on('error', error)
    socket.once('close', () => {
      socket.removeListener('readable', receive)
      socket.removeListener('end', end)
      socket.removeListener('error', error)
      if (!this.ended) { this.destroy() }
    })
  }

  _final(callback) { this.socket.end(callback) }

  _clearBodyTimer() {
    if (this._bodyTimer !== null) {
      clearTimeout(this._bodyTimer)
      this._bodyTimer = null
    }
  }

  _syncBodyTimer() {
    this._clearBodyTimer()
    if (this.bodyTimeout !== null && !this.destroyed && !this.blocked && !this.ended &&
        this.remaining !== null && this.remaining > 0) {
      this._bodyTimer = setTimeout(() => {
        this._bodyTimer = null
        this.destroy(new Err.ErrorWithCode('frame body read timed out', Err.FRAME_CORRUPT))
      }, this.bodyTimeout)
    }
  }

  _destroy(err, callback) {
    this._clearBodyTimer()
    this.chunk = null
    this.parts = []
    this.socket.destroy()
    callback(err)
  }

  canSend(frame) {
    if (!Buffer.isBuffer(frame)) {
      throw new Err.ErrorWithCode('message must be a Buffer', Err.ARGUMENT_ILLEGAL)
    }
    if (frame.length > this.maxFrameBytes) {
      throw new Err.ErrorWithCode('message exceeds maxFrameBytes', Err.ARGUMENT_ILLEGAL)
    }
    return this.writable && !this.destroyed &&
      this.queuedMessages < this.maxQueuedMessages &&
      frame.length + FRAME_HEADER_BYTES <= this.maxQueuedBytes - this.queuedBytes
  }

  _write(frame, encoding, callback) {
    const header = encodeFrameHeader(frame.length)
    this.socket.cork()
    this.socket.write(header)
    this.socket.write(frame, callback)
    this.socket.uncork()
  }

  write(frame, encoding, callback) {
    if (typeof encoding === 'function') { callback = encoding; encoding = undefined }
    try {
      if (!this.canSend(frame)) {
        const message = this.destroyed || !this.writable
          ? 'connection is closed'
          : this.queuedMessages >= this.maxQueuedMessages
            ? 'connection exceeds maxQueuedMessages'
            : 'connection exceeds maxQueuedBytes'
        throw new Err.ErrorWithCode(message, Err.SEND_ERROR)
      }
    } catch (err) {
      this.destroy(err)
      if (callback) { process.nextTick(callback, err) }
      return false
    }
    const size = frame.length + FRAME_HEADER_BYTES
    this.queuedBytes += size
    this.queuedMessages += 1
    return super.write(frame, encoding, (err) => {
      this.queuedBytes -= size
      this.queuedMessages -= 1
      if (callback) { callback(err) }
    })
  }

  end(frame, encoding, callback) {
    if (typeof frame === 'function') { callback = frame; frame = undefined }
    else if (typeof encoding === 'function') { callback = encoding }
    if (frame !== undefined && frame !== null) {
      this.write(frame)
      if (this.destroyed) {
        if (callback) { process.nextTick(callback, this.errored) }
        return this
      }
    }
    return super.end(callback)
  }

  emit(type, ...args) {
    if (type !== 'data') { return super.emit(type, ...args) }
    if (this.destroyed) { return false }
    // Buffered frames can be delivered after _receive() returns.
    try { return super.emit(type, ...args) }
    catch (err) {
      this.destroy(Err.wrapError(err))
      return false
    }
  }

  _read() {
    this.blocked = false
    this._receive()
  }

  _receive() {
    if (this.receiving || this.blocked || this.destroyed) { return }
    this.receiving = true
    try {
      while (!this.blocked && !this.destroyed) {
        if (this.chunk === null) {
          this.chunk = this.socket.read()
          this.offset = 0
          if (this.chunk === null) { break }
        }
        const available = this.chunk.length - this.offset
        if (this.writeOnly && available > 0) {
          throw new Err.ErrorWithCode('sent on an outgoing connection', Err.FRAME_CORRUPT)
        }
        if (this.remaining === null) {
          const count = Math.min(FRAME_HEADER_BYTES - this.headerSize, available)
          this.chunk.copy(this.header, this.headerSize, this.offset, this.offset + count)
          this.headerSize += count
          this.offset += count
          if (this.headerSize === FRAME_HEADER_BYTES) {
            const length = this.header.readUInt32BE(0)
            const check = this.header.readUInt32BE(4)
            this.headerSize = 0
            if (check !== frameHeaderCheck(length)) {
              throw new Err.ErrorWithCode('frame header checksum differs', Err.FRAME_CORRUPT)
            }
            if (length > this.maxFrameBytes) {
              throw new Err.ErrorWithCode('frame exceeds maxFrameBytes', Err.FRAME_CORRUPT)
            }
            this.remaining = length
          }
        } else {
          const count = Math.min(this.remaining, available)
          if (count > 0) { this.parts.push(this.chunk.subarray(this.offset, this.offset + count)) }
          this.remaining -= count
          this.offset += count
        }
        if (this.offset === this.chunk.length) { this.chunk = null }
        if (this.remaining === 0) {
          const frame = this.parts.length === 1 ? this.parts[0] : Buffer.concat(this.parts)
          this.parts = []
          this.remaining = null
          this.blocked = !this.push(frame)
        }
      }
      if (this.ended && !this.blocked && !this.destroyed) {
        if (this.remaining !== null || this.headerSize > 0) {
          throw new Err.ErrorWithCode('frame is incomplete', Err.FRAME_CORRUPT)
        }
        this.push(null)
      }
      this._syncBodyTimer()
    } catch (err) {
      this.destroy(Err.wrapError(err))
    } finally {
      this.receiving = false
    }
  }
}

function listenFrames(address, onConnection, errCb = noop, opts = {}) {
  if (typeof errCb !== 'function') { errCb = noop }
  frameOptions(opts)
  const isTcp = Boolean(address && typeof address === 'object' && !('path' in address))
  const server = net.createServer({ allowHalfOpen: true }, (socket) => {
    socket.setNoDelay(true)
    if (isTcp) { socket.setKeepAlive(true, KEEPALIVE_MS) }
    const connection = new FrameSocket(socket, opts)
    connection.on('error', (err) => {
      try { errCb(err, connection) } finally { connection.destroy() }
    })
    try { onConnection(connection) } catch (err) { connection.destroy(Err.wrapError(err)) }
  })
  if (opts.maxConnections !== undefined) {
    if (!Number.isSafeInteger(opts.maxConnections) || opts.maxConnections < 1) {
      throw new Err.ErrorWithCode('illegal maxConnections', Err.ARGUMENT_ILLEGAL)
    }
    server.maxConnections = opts.maxConnections
  }
  if (opts.onDrop) { server.on('drop', () => opts.onDrop()) }
  return new Promise((resolve, reject) => {
    let settled = false
    const cleanup = () => {
      server.removeListener('error', fail)
      opts.signal?.removeEventListener('abort', abort)
    }
    const fail = (err) => {
      if (settled) { return }
      settled = true
      cleanup()
      const failure = Err.wrapError(err, null, 'listen error ')
      server.on('error', noop)
      // close() invalidates pending address resolution as well as bound listeners.
      server.close(() => { reject(failure) })
    }
    const abort = () => fail(opts.signal.reason ?? new Err.ErrorWithCode('listen aborted', Err.SEND_ERROR))
    server.once('error', fail)
    if (opts.signal?.aborted) { abort(); return }
    opts.signal?.addEventListener('abort', abort, { once: true })
    try {
      server.listen(address, () => {
        if (settled) { server.close(); return }
        settled = true
        cleanup()
        server.on('error', (err) => errCb(Err.wrapError(err, null, 'listen error '), null))
        resolve(server)
      })
    } catch (err) { fail(err) }
  })
}

function connectFrames(address, opts = {}) {
  frameOptions(opts)
  const connectTimeout = opts.connectTimeout
  if (connectTimeout !== undefined && (!Number.isSafeInteger(connectTimeout) || connectTimeout < 1)) {
    throw new Err.ErrorWithCode('illegal connectTimeout', Err.ARGUMENT_ILLEGAL)
  }
  return new Promise((resolve, reject) => {
    const socket = new net.Socket({ allowHalfOpen: true })
    let timer = null
    let settled = false
    const cleanup = () => {
      clearTimeout(timer)
      opts.signal?.removeEventListener('abort', abort)
      socket.removeListener('error', fail)
      socket.removeListener('close', closed)
      socket.removeListener('connect', connected)
    }
    const fail = (err) => {
      if (settled) { return }
      settled = true
      cleanup()
      const failure = Err.wrapError(err, null, 'connect error ')
      if (socket.closed) { reject(failure); return }
      socket.on('error', noop)
      socket.once('close', () => {
        socket.removeListener('error', noop)
        reject(failure)
      })
      socket.destroy()
    }
    const abort = () => fail(opts.signal.reason ?? new Err.ErrorWithCode('connect aborted', Err.SEND_ERROR))
    const closed = () => fail(new Err.ErrorWithCode('connection closed', Err.SEND_ERROR))
    const connected = () => {
      if (settled) { return }
      try {
        socket.setNoDelay(true)
        if (address && typeof address === 'object' && !('path' in address)) { socket.setKeepAlive(true, KEEPALIVE_MS) }
        const connection = new FrameSocket(socket, opts)
        settled = true
        cleanup()
        resolve(connection)
      } catch (err) { fail(err) }
    }
    socket.once('error', fail)
    socket.once('close', closed)
    socket.once('connect', connected)
    if (opts.signal?.aborted) { abort(); return }
    opts.signal?.addEventListener('abort', abort, { once: true })
    if (connectTimeout !== undefined) {
      timer = setTimeout(() => fail(new Err.ErrorWithCode('connect timeout', Err.SEND_ERROR)), connectTimeout)
    }
    try { socket.connect(address) } catch (err) { fail(err) }
  })
}

export {
  FRAME_HEADER_BYTES, frameHeaderCheck, encodeFrameHeader,
  FrameSocket, frameOptions, connectFrames, listenFrames,
}

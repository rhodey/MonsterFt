import test from 'tape'
import { Duplex } from 'node:stream'
import { FrameSocket, frameOptions, encodeFrameHeader, frameHeaderCheck } from '../src/net/stream.js'
import * as Err from '../src/error.js'

const event = (target, name) => new Promise((resolve) => target.once(name, resolve))
const immediate = () => new Promise((resolve) => setImmediate(resolve))

class Socket extends Duplex {
  constructor(delayed = false) {
    super({ allowHalfOpen: true })
    this.output = []
    this.callbacks = []
    this.delayed = delayed
  }
  _read() {}
  _write(bytes, encoding, done) {
    this.output.push(bytes)
    if (this.delayed) this.callbacks.push(done)
    else done()
  }
  release() { this.callbacks.shift()?.() }
}

function framed(frames) {
  return Buffer.concat(frames.flatMap((frame) => [encodeFrameHeader(frame.length), frame]))
}

test('framing options validate limits and preserve their defaults', (t) => {
  t.deepEqual(frameOptions(), {
    maxFrameBytes: 64 * 1024 * 1024,
    maxQueuedBytes: 128 * 1024 * 1024,
    maxQueuedMessages: 64,
  })
  for (const value of [-1, 0x1_0000_0000, 1.5, NaN, Infinity, '1']) {
    t.throws(() => frameOptions({ maxFrameBytes: value }), /illegal maxFrameBytes/)
  }
  for (const value of [0, 7, -1, 1.5, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    t.throws(() => frameOptions({ maxQueuedBytes: value }), /illegal maxQueuedBytes/)
  }
  for (const value of [0, -1, 1.5, NaN, Infinity, '1']) {
    t.throws(() => frameOptions({ maxQueuedMessages: value }), /illegal maxQueuedMessages/)
  }
  t.deepEqual(frameOptions({ maxFrameBytes: 0, maxQueuedBytes: 8 }), {
    maxFrameBytes: 0,
    maxQueuedBytes: 8,
    maxQueuedMessages: 64,
  })
  t.end()
})

for (const split of [false, true]) {
  test(`framing reconstructs ${split ? 'bytewise' : 'combined'} frames`, async (t) => {
    const socket = new Socket()
    const connection = new FrameSocket(socket)
    const frames = [Buffer.alloc(0), Buffer.from([0, 255, 128]), Buffer.alloc(200, 31)]
    const received = []
    connection.on('data', (frame) => received.push(frame))
    const ended = event(connection, 'end')
    const bytes = framed(frames)
    if (split) {
      for (const byte of bytes) { socket.push(Buffer.from([byte])); await immediate() }
    } else socket.push(bytes)
    socket.push(null)
    await ended
    t.deepEqual(received, frames, 'exact independent Buffers arrive, including empty payloads')
    connection.destroy()
    t.end()
  })
}

test('framing caps readable buffering and resumes without losing input', async (t) => {
  const socket = new Socket()
  const connection = new FrameSocket(socket)
  const frames = Array.from({ length: 50 }, (_, i) => Buffer.alloc(i, i))
  socket.push(framed(frames))
  socket.push(null)
  await immediate()
  t.equal(connection.readableHighWaterMark, 4, 'readable high water mark is capped at 4 frames')
  t.equal(connection.readableLength, connection.readableHighWaterMark, 'paused input stops at its high water mark')
  const received = []
  for await (const frame of connection) { received.push(frame) }
  t.deepEqual(received, frames, 'draining preserves every boundary')
  t.end()
})

for (const action of ['throw', 'destroy']) {
  test(`framing stops buffered delivery when a listener ${action === 'throw' ? 'throws' : 'destroys the stream'}`, async (t) => {
    const socket = new Socket()
    const connection = new FrameSocket(socket)
    const original = new Err.ErrorWithCode('receiver failed', Err.APPLY_ERROR)
    const received = []
    const errors = []
    const closing = Promise.all([event(connection, 'close'), event(socket, 'close')])
    connection.on('error', (err) => errors.push(err))
    connection.pause()
    connection.on('data', (frame) => {
      received.push(frame.toString())
      if (action === 'throw') { throw original }
      connection.destroy()
    })
    socket.push(framed(['first', 'second', 'third'].map((value) => Buffer.from(value))))
    await immediate()
    t.equal(connection.readableLength, 3, 'frames are buffered before delivery')
    connection.resume()
    await closing
    t.deepEqual(received, ['first'], 'no later buffered frame reaches the listener')
    t.deepEqual(errors, action === 'throw' ? [original] : [], 'retains the original diagnostic')
    t.ok(connection.destroyed)
    t.ok(socket.destroyed, 'the underlying socket closes too')
    t.end()
  })
}

test('framing preserves non-data event listener behavior', async (t) => {
  const socket = new Socket()
  const connection = new FrameSocket(socket)
  const original = new Error('event listener failed')
  for (const type of ['error', 'custom']) {
    connection.once(type, () => { throw original })
    t.throws(() => connection.emit(type, original), (err) => err === original,
      `${type} listener exceptions still propagate`)
  }
  t.notOk(connection.destroyed, 'unrelated events do not trigger data-listener cleanup')
  const closing = event(connection, 'close')
  connection.destroy()
  await closing
  t.end()
})

test('framing rejects oversized lengths before collecting their payload', async (t) => {
  const socket = new Socket()
  const connection = new FrameSocket(socket, { maxFrameBytes: 10 })
  const failed = event(connection, 'error')
  socket.push(encodeFrameHeader(11))
  const err = await failed
  t.equal(err.code, Err.FRAME_CORRUPT)
  t.equal(err.message, 'frame exceeds maxFrameBytes')
  t.equal(connection.parts.length, 0, 'does not accumulate the oversized payload')
  t.ok(connection.destroyed)
  t.ok(socket.destroyed)
  t.end()
})

test('framing rejects any single-bit flip in length or header check immediately without body stall', async (t) => {
  // Exact cross-language vector check (must match Rust frame_header_check).
  t.equal(frameHeaderCheck(0), 0xe139_11d7)
  for (let bit = 0; bit < 64; bit++) {
    const socket = new Socket()
    const connection = new FrameSocket(socket, { maxFrameBytes: 64 * 1024 * 1024, bodyTimeout: 5000 })
    const failed = event(connection, 'error')
    const header = Buffer.from(encodeFrameHeader(200))
    header[bit >>> 3] ^= 1 << (bit & 7)
    socket.push(header)
    const err = await failed
    t.equal(err.code, Err.FRAME_CORRUPT, `bit ${bit}: rejected with FRAME_CORRUPT`)
    t.equal(err.message, 'frame header checksum differs')
    t.ok(connection.destroyed)
    t.ok(socket.destroyed)
  }
  // All-zero header is also rejected immediately.
  const zeroSocket = new Socket()
  const zeroConn = new FrameSocket(zeroSocket)
  const zeroFailed = event(zeroConn, 'error')
  zeroSocket.push(Buffer.alloc(8))
  const zeroErr = await zeroFailed
  t.equal(zeroErr.code, Err.FRAME_CORRUPT)
  t.equal(zeroErr.message, 'frame header checksum differs')
  t.end()
})

for (const bytes of [
  Buffer.from([0]),
  Buffer.from([0, 0, 0, 0, 0, 0, 0]),
  Buffer.concat([encodeFrameHeader(2), Buffer.from([9])]),
]) {
  test('framing rejects incomplete input on EOF', async (t) => {
    const socket = new Socket()
    const connection = new FrameSocket(socket)
    const failed = event(connection, 'error')
    socket.push(bytes)
    socket.push(null)
    const err = await failed
    t.equal(err.message, 'frame is incomplete')
    t.equal(err.code, Err.FRAME_CORRUPT)
    t.end()
  })
}

test('framing queue accounting includes in-flight writes and empty-frame headers', async (t) => {
  const socket = new Socket(true)
  const connection = new FrameSocket(socket, { maxFrameBytes: 8, maxQueuedBytes: 16 })
  t.ok(connection.canSend(Buffer.alloc(8)), 'the exact queue boundary is admitted')
  connection.write(Buffer.alloc(8))
  t.equal(connection.queuedBytes, 16, 'counts payload and header before callback')
  t.notOk(connection.canSend(Buffer.alloc(0)), 'even empty frames require queue capacity')
  socket.release()
  t.equal(connection.queuedBytes, 16, 'header completion does not release the payload reservation')
  socket.release()
  await immediate()
  t.equal(connection.queuedBytes, 0, 'complete frame releases reservation')
  connection.cork()
  for (let i = 0; i < 2; i++) { connection.write(Buffer.alloc(0)) }
  t.equal(connection.queuedBytes, 16, 'corked empty messages cannot evade limits')
  t.notOk(connection.canSend(Buffer.alloc(0)))
  connection.destroy()
  await immediate()
  t.equal(connection.queuedBytes, 0, 'destroy releases all queued reservations')
  t.end()
})

test('framing end includes its final payload in the queue limit', async (t) => {
  const socket = new Socket(true)
  const connection = new FrameSocket(socket, { maxQueuedBytes: 12 })
  const failed = event(connection, 'error')
  let cbErr = null
  connection.write(Buffer.alloc(4))
  connection.end(Buffer.alloc(0), (err) => { cbErr = err })
  const err = await failed
  await immediate()
  t.equal(err.code, Err.SEND_ERROR)
  t.equal(err.message, 'connection exceeds maxQueuedBytes')
  t.equal(cbErr?.code, Err.SEND_ERROR, 'end callback receives the real write error')
  t.equal(cbErr?.message, 'connection exceeds maxQueuedBytes')
  t.ok(socket.destroyed)
  t.end()
})

test('framing validates outbound records without changing retained Buffer ownership', async (t) => {
  const socket = new Socket()
  const connection = new FrameSocket(socket, { maxFrameBytes: 3 })
  t.throws(() => connection.canSend('bad'), /message must be a Buffer/)
  t.throws(() => connection.canSend(Buffer.alloc(4)), /message exceeds maxFrameBytes/)
  const frame = Buffer.from([0, 255, 33])
  await new Promise((resolve, reject) => connection.write(frame, (err) => err ? reject(err) : resolve()))
  t.deepEqual(Buffer.concat(socket.output), framed([frame]), 'only length and exact payload are written')
  t.equal(socket.output[1], frame, 'no payload copy is introduced')
  connection.destroy()
  t.end()
})

test('framing retains external lifecycle listeners during teardown', async (t) => {
  const socket = new Socket()
  const external = () => {}
  socket.on('error', external)
  socket.on('close', external)
  const connection = new FrameSocket(socket)
  connection.on('error', external)
  connection.on('close', external)
  const closing = event(connection, 'close')
  connection.destroy()
  await closing
  await immediate()
  t.ok(socket.listeners('error').includes(external))
  t.ok(socket.listeners('close').includes(external))
  t.ok(connection.listeners('error').includes(external))
  t.ok(connection.listeners('close').includes(external))
  t.equal(socket.listenerCount('readable'), 0, 'detaches its own socket input listener')
  t.end()
})

test('framing enforces maxQueuedMessages and writeOnly first-byte rejection', async (t) => {
  const socket = new Socket(true)
  const connection = new FrameSocket(socket, { maxQueuedMessages: 2 })
  const failed = event(connection, 'error')
  connection.cork()
  t.ok(connection.canSend(Buffer.from('a')))
  connection.write(Buffer.from('a'))
  t.ok(connection.canSend(Buffer.from('b')))
  connection.write(Buffer.from('b'))
  t.equal(connection.queuedMessages, 2)
  t.notOk(connection.canSend(Buffer.from('c')), 'rejects send past maxQueuedMessages')
  connection.write(Buffer.from('c'))
  const err = await failed
  t.equal(err.code, Err.SEND_ERROR)
  t.equal(err.message, 'connection exceeds maxQueuedMessages')
  await immediate()
  t.equal(connection.queuedMessages, 0, 'destroy releases queuedMessages count')

  const outgoingSocket = new Socket()
  const outgoing = new FrameSocket(outgoingSocket, { writeOnly: true })
  const rejected = event(outgoing, 'error')
  outgoingSocket.push(Buffer.from([0x7f]))
  const outErr = await rejected
  t.equal(outErr.code, Err.FRAME_CORRUPT)
  t.equal(outErr.message, 'sent on an outgoing connection')
  t.ok(outgoing.destroyed)
  t.ok(outgoingSocket.destroyed)

  const stallSocket = new Socket()
  const stall = new FrameSocket(stallSocket, { bodyTimeout: 40 })
  stall.resume()
  const stallErrP = event(stall, 'error')
  stallSocket.push(Buffer.concat([encodeFrameHeader(10), Buffer.from('123')]))
  const stallErr = await stallErrP
  t.equal(stallErr.code, Err.FRAME_CORRUPT)
  t.equal(stallErr.message, 'frame body read timed out')
  t.ok(stall.destroyed)
  t.end()
})

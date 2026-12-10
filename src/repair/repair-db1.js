import * as Err from '../error.js'
import * as utilr from './utilr.js'
import { pinRepairImage, createDb1Digest } from './repair-pages.js'

// DB1 readers are pinned immediately after the ordered input commits. Slow
// preparation runs outside that input; page batches use normal ordered inputs.
class RepairDb1 {
  constructor(proc) {
    this.proc = proc
    this.active = null
    this.retired = new Set()
  }

  pin(session) {
    if (this.retired.has(utilr.attemptKey(session))) { return }
    this.close()
    const state = { session, image: null, error: null, preparation: null,
      abort: new AbortController(), next: 1, last: null }
    this.active = state
    try { state.image = pinRepairImage(this.proc.store.paths[this.proc.role], 'db1') }
    catch (error) { state.error = error }
  }

  close() {
    const state = this.active
    this.active = null
    if (state) {
      state.abort.abort()
      state.image?.close()
    }
  }

  release(session) {
    this.retired.add(utilr.attemptKey(session))
    if (this.active && utilr.attemptKey(this.active.session) === utilr.attemptKey(session)) { this.close() }
  }

  prepare(message) {
    utilr.validateRepairProcRequest(message)
    this.proc._ack(message, { accepted: true })
    const state = this.active
    if (!state || !utilr.sameSession(state.session, message.session)) { return }
    const complete = (outcome) => {
      if (this.proc._stopped || this.active !== state) { return }
      state.preparation = outcome
      this.proc._send({ type: 'repair_db1_prepare_result', cid: message.cid, session: message.session })
    }
    const checkActive = () => {
      if (state !== this.active) {
        throw new Err.ErrorWithCode('DB1 repair snapshot is unavailable', Err.REPAIR_FAILED)
      }
    }
    Promise.resolve().then(async () => {
      checkActive()
      if (state.error) { throw state.error }
      await state.image.prepare({ signal: state.abort.signal, checkActive })
      checkActive()
      const image = state.image
      state.digest ??= createDb1Digest(image.pageSize, image.pageCount)
      return { pageSize: image.pageSize, pageCount: image.pageCount, autoVacuum: image.autoVacuum }
    }).then((result) => complete({ result }), (error) => complete({ error: Err.wrapError(error) }))
  }

  finishPrepare() {
    if (!this.active) { return null }
    const outcome = this.active.preparation
    this.active.preparation = null
    return outcome
  }

  read(session, start, count) {
    const state = this.active
    if (!state || !utilr.sameSession(state.session, session)) {
      throw new Err.ErrorWithCode('DB1 repair snapshot is unavailable', Err.REPAIR_FAILED)
    }
    if (state.error) { throw state.error }
    const image = state.image
    if (!Number.isInteger(start) || !Number.isInteger(count) || count < 1 ||
        start < 1 || start + count - 1 > image.pageCount) {
      throw new Err.ErrorWithCode('DB1 repair page range is illegal', Err.RPC_ILLEGAL)
    }
    if (state.last?.start === start && state.last.count === count) { return state.last.result }
    if (start !== state.next) {
      throw new Err.ErrorWithCode('DB1 repair stream is out of order', Err.RPC_ILLEGAL)
    }
    const pages = image.pages(start, count)
    for (const page of pages) { state.digest.update(page) }
    state.next += count
    const complete = state.next > image.pageCount
      ? { pageCount: image.pageCount, digest: state.digest.digest() } : undefined
    const result = { pages, ...(complete ? { complete } : {}) }
    state.last = { start, count, result }
    return result
  }
}

export { RepairDb1 }

import * as Err from '../error.js'
import * as utilr from './utilr.js'
import { pinRepairImage } from './repair-pages.js'

class RepairDb1 {
  constructor(db1Path) {
    this.db1Path = db1Path
    this.active = null
    this.retired = new Set()
  }

  pin(session) {
    const key = utilr.attemptKey(session)
    if (this.retired.has(key)) { return null }
    this.close()
    const image = pinRepairImage(this.db1Path, 'db1')
    const state = {
      key,
      session,
      image,
      abort: new AbortController(),
      digest: null,
      info: {
        pageSize: image.pageSize,
        pageCount: image.pageCount,
        autoVacuum: image.autoVacuum,
      },
    }
    this.active = state
    return state
  }

  async prepareDigest(session) {
    const state = this.active
    if (!state || !utilr.sameSession(state.session, session)) {
      throw new Err.ErrorWithCode('DB1 repair snapshot is unavailable', Err.REPAIR_FAILED)
    }
    const checkActive = () => {
      if (this.active !== state) {
        throw new Err.ErrorWithCode('DB1 repair snapshot is closed', Err.NODE_NOT_OPEN)
      }
    }
    if (state.digest === null) {
      state.digest = await state.image.digest({ signal: state.abort.signal, checkActive })
    }
    return { info: state.info, digest: state.digest }
  }

  read(session, start, count) {
    const state = this.active
    if (!state || !utilr.sameSession(state.session, session)) {
      throw new Err.ErrorWithCode('DB1 repair snapshot is unavailable', Err.REPAIR_FAILED)
    }
    if (!Number.isInteger(start) || !Number.isInteger(count) || count < 1 ||
        start < 1 || start + count - 1 > state.image.pageCount) {
      throw new Err.ErrorWithCode('DB1 repair page range is illegal', Err.RPC_ILLEGAL)
    }
    return { pages: state.image.pages(start, count) }
  }

  release(session) {
    const key = utilr.attemptKey(session)
    this.retired.add(key)
    if (this.active?.key === key) { this.close() }
  }

  close() {
    const state = this.active
    this.active = null
    if (state) {
      state.abort.abort()
      state.image.close()
    }
  }
}

export { RepairDb1 }

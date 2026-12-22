import * as Err from '../error.js'
import * as util from '../util.js'
import * as utilr from './utilr.js'
import { readApply, checkGeneration } from '../storage.js'
import { pinRepairImage } from './repair-pages.js'

class RepairDb2 {
  constructor(db2Path) {
    this.db2Path = db2Path
    this.active = null
    this.retired = new util.BoundedSet(1_024)
  }

  pin(session, expectedReceipt, repairPages, expectedGeneration = null) {
    const key = utilr.attemptKey(session)
    if (this.retired.has(key)) { return null }
    this.close()
    const image = pinRepairImage(this.db2Path)
    try {
      if (expectedGeneration !== null) {
        checkGeneration(image.db, 'monsterft_generation', expectedGeneration)
      }
      const receipt = readApply(image.db)
      if (receipt.seq !== expectedReceipt.seq ||
          !util.asBuffer(receipt.entryHash).equals(util.asBuffer(expectedReceipt.entryHash))) {
        throw new Err.ErrorWithCode('DB2 repair receipt coordinates differ', Err.MONSTER_ILLEGAL)
      }
      if (expectedReceipt.localDigest !== undefined &&
          !util.asBuffer(receipt.localDigest).equals(util.asBuffer(expectedReceipt.localDigest))) {
        throw new Err.ErrorWithCode('DB2 repair receipt local_digest differs', Err.REPAIR_CORRUPT)
      }
      const state = {
        key,
        session,
        pages: repairPages,
        image,
        abort: new AbortController(),
        receipt,
        info: {
          pageSize: image.pageSize,
          pageCount: image.pageCount,
          autoVacuum: image.autoVacuum,
          repairPages,
        },
        hashes: null,
      }
      this.active = state
      return state
    } catch (err) {
      image.close()
      throw err
    }
  }

  async prepareInventory(session) {
    const state = this.active
    if (!state || !utilr.sameSession(state.session, session)) {
      throw new Err.ErrorWithCode('DB2 repair snapshot is unavailable', Err.REPAIR_FAILED)
    }
    const checkActive = () => {
      if (this.active !== state) {
        throw new Err.ErrorWithCode('DB2 repair snapshot is closed', Err.NODE_NOT_OPEN)
      }
    }
    if (state.hashes === null) {
      const inv = await state.image.inventory(state.pages, { signal: state.abort.signal, checkActive })
      state.hashes = inv.hashes
    }
    return { receipt: state.receipt, info: state.info, hashes: state.hashes }
  }

  read(session, group) {
    const state = this.active
    if (!state || !utilr.sameSession(state.session, session)) {
      throw new Err.ErrorWithCode('DB2 repair snapshot is unavailable', Err.REPAIR_FAILED)
    }
    const groupCount = Math.ceil(state.image.pageCount / state.pages)
    if (!Number.isInteger(group) || group < 0 || group >= groupCount) {
      throw new Err.ErrorWithCode('DB2 repair group is outside snapshot', Err.RPC_ILLEGAL)
    }
    const start = group * state.pages + 1
    const count = Math.min(state.pages, state.image.pageCount - start + 1)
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

export { RepairDb2 }

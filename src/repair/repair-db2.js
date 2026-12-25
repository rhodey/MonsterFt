import * as Err from '../error.js'
import * as utilr from './utilr.js'
import { readApply, checkGeneration } from '../utils.js'
import { databasePaths } from '../storage.js'
import { errorToWire } from '../wire.js'
import { pinRepairImage } from './repair-pages.js'

const equalBytes = (a, b) => Buffer.from(a).equals(Buffer.from(b))
const stopped = () => new Err.ErrorWithCode('repair snapshot is retired', Err.NODE_NOT_OPEN)

class RepairDb2 {
  constructor(owner) {
    this.owner = owner
    this.snapshot = null
    this.retired = new Set()
  }

  close() {
    const snapshot = this.snapshot
    if (snapshot === null) { return }
    this.retired.add(snapshot.key)
    this.snapshot = null
    snapshot.image.close()
  }

  active(snapshot) {
    if (this.owner._stopped || this.snapshot !== snapshot) { throw stopped() }
  }

  find(session) {
    const snapshot = this.snapshot
    if (snapshot === null || snapshot.key !== utilr.attemptKey(session)) { throw stopped() }
    if (snapshot.session.seq !== session.seq || !equalBytes(snapshot.session.hash, session.hash)) {
      throw new Err.ErrorWithCode('repair snapshot boundary differs', Err.MONSTER_ILLEGAL)
    }
    return snapshot
  }

  pin(message) {
    const key = utilr.attemptKey(message.session)
    if (this.retired.has(key)) { throw stopped() }
    if (this.snapshot !== null) {
      const snapshot = this.find(message.session)
      if (snapshot.pages !== message.pages ||
          snapshot.info.receipt.seq !== message.receipt.seq ||
          !equalBytes(snapshot.info.receipt.entry_hash, message.receipt.entry_hash)) {
        throw new Err.ErrorWithCode('repair snapshot parameters differ', Err.MONSTER_ILLEGAL)
      }
      return snapshot.info
    }
    if (this.owner._work !== null || this.owner._staged !== null) {
      throw new Err.ErrorWithCode('repair pin overlaps unfinished Apply work', Err.MONSTER_ILLEGAL)
    }
    const image = pinRepairImage(databasePaths(this.owner._databasePath).apply, 'db2')
    try {
      checkGeneration(image.db, 'monsterft_generation', this.owner._seed)
      const receipt = readApply(image.db)
      if (receipt.seq !== message.receipt.seq ||
          !equalBytes(receipt.entry_hash, message.receipt.entry_hash)) {
        throw new Err.ErrorWithCode('repair receipt coordinates differ', Err.MONSTER_ILLEGAL)
      }
      const info = { receipt, pageCount: image.pageCount, pageSize: image.pageSize, autoVacuum: image.autoVacuum }
      this.snapshot = { key, session: message.session, pages: message.pages, image, info, inventory: null }
      return info
    } catch (err) {
      image.close()
      throw err
    }
  }

  release(session) {
    const key = utilr.attemptKey(session)
    this.retired.add(key)
    if (this.snapshot?.key === key) { this.close() }
  }

  async inventory(snapshot) {
    this.active(snapshot)
    snapshot.inventory ??= snapshot.image.inventory(snapshot.pages, {
      checkActive: () => this.active(snapshot),
    })
    return snapshot.inventory
  }

  read(snapshot, group) {
    this.active(snapshot)
    if (group >= Math.ceil(snapshot.image.pageCount / snapshot.pages)) {
      throw new Err.ErrorWithCode('Apply repair group is outside the snapshot', Err.RPC_ILLEGAL)
    }
    const start = group * snapshot.pages + 1
    const count = Math.min(snapshot.pages, snapshot.image.pageCount - start + 1)
    return { pages: snapshot.image.pages(start, count) }
  }

  receive(message) {
    try {
      if (message.type === 'repair_db2_release') {
        this.release(message.session)
        this.owner._ack(message, { session: message.session })
        return
      }
      if (message.type === 'repair_db2_pin') {
        this.owner._ack(message, { session: message.session, ...this.pin(message) })
        return
      }
      if (message.type === 'repair_db2_read') {
        const snapshot = this.find(message.session)
        this.owner._ack(message, { session: message.session, ...this.read(snapshot, message.group) })
        return
      }
      if (message.type === 'repair_db2_inventory') {
        const snapshot = this.find(message.session)
        this.owner._ack(message, { accepted: true })
        // Inventory preparation and hashing yield after admission is acknowledged.
        setImmediate(async () => {
          try {
            this.active(snapshot)
            const result = await this.inventory(snapshot)
            this.active(snapshot)
            this.owner._send({ type: 'repair_db2_inventory_result',
              reply: { cid: message.cid, session: message.session, result } })
          } catch (err) {
            if (this.owner._stopped || this.snapshot !== snapshot) { return }
            this.owner._send({ type: 'repair_db2_inventory_result',
              reply: { cid: message.cid, session: message.session, error: errorToWire(err, false) } })
          }
        })
        return
      }
      throw new Err.ErrorWithCode('unknown Apply repair request', Err.RPC_ILLEGAL)
    } catch (err) {
      this.owner._send({
        type: 'err', cid: message.cid,
        ...(message.session !== undefined ? { session: message.session } : {}),
        ...errorToWire(err, false),
      })
    }
  }
}

export { RepairDb2 }

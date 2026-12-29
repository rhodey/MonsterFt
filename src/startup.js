import * as Err from './error.js'
import { isInputType } from './utilm.js'
import { Random } from './random.js'
import * as util from './util.js'
import * as utilr from './repair/utilr.js'
import { RepairEngine } from './repair/repair-engine.js'

const illegal = (message) => new Err.ErrorWithCode(message, Err.MONSTER_ILLEGAL)

class ProcStartup {
  constructor(proc, databasePath, opts) {
    this.proc = proc
    this.opts = util.normalizeRaftOptions(opts)
    this.repairSettings = {
      databasePath, ...utilr.normalizeRepairOptions(this.opts),
      rpcMax: this.opts.rpcMax, rpcMaxBytes: this.opts.rpcMaxBytes,
      rpcTimeout: util.raftRpcTimeout(this.opts.electionTimeout), retryms: util.raftRetryMs(this.opts.electionTimeout),
    }
    this.seed = null
    this.step = 'hello'
  }

  receive(parsed) {
    const { message } = parsed
    const proc = this.proc
    if (message.type === 'hello') {
      if (this.step !== 'hello') { throw illegal('Proc received hello after startup') }
      // Hello can repeat until open, without advancing the shared generator.
      this.seed = message.seed
      proc._ack(message, { appendTimeout: this.opts.appendTimeout, repair: this.repairSettings })
      return
    }
    if (this.seed === null) { throw illegal('Proc has not received hello') }
    if (message.type === 'open' && this.step === 'hello') {
      proc.random = new Random(this.seed)
      proc.store.open(this.seed, message.firstEver ?? true, message.verifyDb1 ?? false)
      this.step = 'opened'
      proc._ack(message)
    } else if (message.type === 'capture' && this.step === 'opened') {
      const selection = proc.store.capture()
      this.step = 'captured'
      proc._ack(message, { selection })
    } else if (message.type === 'adopt' && this.step === 'captured') {
      proc.store.adopt()
      this.step = 'adopted'
      proc._ack(message)
    } else if (message.type === 'reconcile' && this.step === 'adopted') {
      proc.store.reconcile()
      const state = proc.store.stateDigest()
      proc.engine = new RepairEngine(proc, this.opts)
      this.step = 'reconciled'
      proc._ack(message, { state })
    } else if (isInputType(message.type) && this.step === 'reconciled') {
      if (message.type !== 'start') { throw illegal('Proc runtime has not started') }
      proc._input(message, parsed)
    } else {
      throw illegal('Proc startup step is illegal')
    }
  }
}

export { ProcStartup }

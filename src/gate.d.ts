import type { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { CommandOutcome, DiagnosticEvents, Send } from './types.js'
import type { ErrorWithCode } from './error.js'

export interface RepairContext {
  id: string
  reason: ErrorWithCode
}

/** Returned after the stopped node's beforeRepair callback permits an attempt. */
export interface PreparedRepair extends RepairContext {
  databasePath: string
  repairPages: number
  repairTimeout: number
  rpcTimeout: number
  retryms: number
  deadline: number
}

export interface GateOptions {
  /** Milliseconds; defaults to 10. */
  tickInterval?: number
  /** Milliseconds; defaults to 1,000. */
  localTimeout?: number
  /** Local execution watchdog in milliseconds; defaults to twice Proc's appendTimeout. */
  applyTimeout?: number
  /** Startup/close DB lifecycle watchdog in milliseconds; defaults to ten times applyTimeout. */
  startupTimeout?: number
  /** Runs after owner cleanup. Omission or true permits repair; false leaves the node stopped. */
  beforeRepair?: (context: RepairContext) => boolean | Promise<boolean>
  /** Test/programmatic override for FT_FIRST_EVER; when omitted, reads FT_FIRST_EVER (default false). */
  firstEver?: boolean
}

export interface ChangeEvent {
  state: 'follower' | 'candidate' | 'leader'
  leader: string | null
  term: bigint
  seq: bigint
  commitSeq: bigint
  commitTerm: bigint
  followers: string[]
}

export interface CmdEvent {
  type: 'cmd'
  cmdSeq: bigint
  /** Application items in the CMD; zero denotes an internal command. */
  cmdCount: number
}

export interface SyncEvent<Result = unknown> {
  type: 'sync'
  cmdSeq: bigint
  syncSeq: bigint
  quorum: boolean
  agree: string[]
  disagree: string[]
  /** Verified command outcomes when quorum agrees with this node; null when unavailable. */
  outcomes: CommandOutcome<Result>[] | null
}

export interface GateEvents<Result = unknown> extends DiagnosticEvents {
  change: [status: ChangeEvent]
  commit: [seq: bigint]
  cmd: [event: CmdEvent]
  sync: [event: SyncEvent<Result>]
}

/** Result describes decoded application results; it does not validate them at runtime. */
export class Gate<Result = unknown> extends EventEmitter<GateEvents<Result>> {
  constructor(
    id: string,
    nodes: readonly string[],
    send: Send,
    localSend: Send,
    opts?: GateOptions | (() => GateOptions),
  )
  id: string
  nodes: string[]
  readonly isOpen: boolean
  readonly repairNeeded: boolean
  tickInterval: number
  localTimeout: number
  /** Null until startup resolves the inherited timeout, unless explicitly configured. */
  applyTimeout: number | null
  /** Null until startup resolves the inherited timeout, unless explicitly configured. */
  startupTimeout: number | null
  tickCount: bigint
  timems: number
  state: ChangeEvent['state']
  leader: string | null
  term: bigint
  seq: bigint
  commitSeq: bigint
  commitTerm: bigint
  followers: string[]

  open(): Promise<void>
  /** Call only after every old database owner has stopped and cleanup has completed. */
  prepareAutoRepair(): Promise<PreparedRepair | null>
  /** Run on a fresh Gate before launching replacement owners; then open normally. */
  repair(context: PreparedRepair): Promise<void>
  close(): Promise<void>
  stop(): void
  drainCmd(): Promise<void>
  /** Supply the sending role for a local reply. Omit it or pass null for a remote frame. */
  onReceive(frame: Buffer, from?: string | null): void
  /** Keep the command Buffer unchanged until the operation settles. */
  append(data: Buffer): Promise<[cmdSeq: bigint, value: Result]>
  /** Keep the array and its Buffers unchanged until the operation settles. */
  appendBatch(items: readonly Buffer[]): Promise<[cmdSeq: bigint, outcomes: CommandOutcome<Result>[]]>
  awaitLeader(commit?: boolean): Promise<void>
  awaitEvent<K extends keyof GateEvents<Result>>(
    type: K,
    matches?: (value: GateEvents<Result>[K][0]) => unknown,
  ): Promise<GateEvents<Result>[K][0]>
}

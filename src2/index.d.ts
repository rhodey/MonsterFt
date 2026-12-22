import type { EventEmitter } from 'node:events'
import type { Server } from 'node:net'
import type { DatabaseSync } from 'node:sqlite'
import type { Duplex } from 'node:stream'

export const LEADER: 'leader'
export const REPLICA: 'replica'
export const VIEW_CHANGE: 'view_change'

export type NodeState = 'replica' | 'view_change' | 'leader'
export type PeersMap = Record<string, Uint8Array> | Map<string, Uint8Array>
export type SendFn = (to: string, frame: Buffer) => void | Promise<void>
export type ApplyFn<T = unknown> = (
  db: DatabaseSync,
  data: Buffer | null,
  view: bigint,
  seq: bigint,
  index: number,
) => T | Promise<T>

export interface KeyPair {
  publicKey: Buffer
  secretKey: Buffer
}

export interface PrepareQC {
  kind: 'prepare'
  view: bigint
  seq: bigint
  prevHash: Buffer
  prevDigest: Buffer
  entryHash: Buffer
  signatures: Array<[string, Buffer]>
}

export interface SyncQC {
  kind: 'sync'
  view: bigint
  seq: bigint
  entryHash: Buffer
  localDigest: Buffer | null
  signatures: Array<[string, Buffer]>
  entryView?: bigint
  prevHash?: Buffer
  prevDigest?: Buffer
  patchsetHash?: Buffer
}

export interface TimeoutQC {
  kind: 'timeout'
  view: bigint
  highQc: PrepareQC | null
  votes: Array<[string, [bigint, bigint, Buffer] | null, Buffer]>
}

export interface RepairManifestQC {
  receipt: { seq: bigint; entryHash: Buffer; localDigest: Buffer }
  scrubMeta: { nextPage: number; cycleEnd: number; cmdCount: bigint }
  db2Info: { pageSize: number; pageCount: number; autoVacuum: number; repairPages: number }
  sharedHashes: Buffer
  signers: Array<{ from: string; sig: Buffer; diffs: Array<[number, Buffer]> }>
}

export interface NoQuorumProof {
  kind: 'no_quorum'
  view: bigint
  seq: bigint
  entryHash: Buffer
  prepareQc: PrepareQC
  votes: Array<[string, Buffer, Buffer]>
}

export interface ChangeEvent {
  state: NodeState
  leader: string | null
  view: bigint
  seq: bigint
  commitSeq: bigint
  commitView: bigint
  replicas: string[]
}

export interface CmdEvent {
  cmdSeq: bigint
  cmdCount: number
}

export interface SyncEvent {
  cmdSeq: bigint
  syncSeq: bigint
  quorum: boolean
  agree: string[]
  disagree: string[]
  outcomes: Array<PromiseSettledResult<unknown>> | null
  syncQc: SyncQC | null
  noQuorumProof?: NoQuorumProof
}

export interface RepairContext {
  id: string
  reason: ErrorWithCode
  databasePath: string
  repairPages: number
  repairTimeout: number
  rpcTimeout: number
  retryMs: number
  deadline: number
}

export interface MonsterNodeOptions {
  quorum?: number
  viewTimeout?: number
  heartbeatInterval?: number
  retryMs?: number
  rpcTimeout?: number
  rpcMax?: number
  rpcMaxBytes?: number
  appendTimeout?: number
  applyTimeout?: number | null
  tickInterval?: number
  keepTarget?: number
  keepTrigger?: number
  scrubPages?: number
  scrubIntervalCmd?: number
  scrubIntervalMs?: number
  repairPages?: number
  repairTimeout?: number
  beforeRepair?: (context: { id: string; reason: ErrorWithCode }) => boolean | Promise<boolean>
  firstEver?: boolean
  walCheckpoint?: boolean
}

export declare class ErrorWithCode extends Error {
  code: number | null
  sqlCode: number | null
  constructor(message: string, code?: number | null, sqlCode?: number | null)
}

export declare const ErrorCodes: Readonly<{
  ARGUMENT_ILLEGAL: number
  LOG_NOT_OPEN: number
  LOG_CORRUPT: number
  LOG_OPEN: number
  SQLITE_ERROR: number
  FS_ERROR: number
  NODE_NOT_OPEN: number
  NO_LEADER: number
  NOT_LEADER: number
  VIEW_DIFF: number
  NOT_COMMIT: number
  APPEND_TIMEOUT: number
  RPC_ILLEGAL: number
  RPC_TIMEOUT: number
  BFT_ILLEGAL: number
  SEND_ERROR: number
  APPLY_ERROR: number
  REPAIR_OUTSIDE: number
  REPAIR_NO_QUORUM: number
  REPAIR_NO_REPL: number
  REPAIR_CORRUPT: number
  DRAINING: number
  MONSTER_ILLEGAL: number
  MONSTER_CORRUPT: number
  APPLY_TIMEOUT: number
  FRAME_CORRUPT: number
  GENERATION_DIFF: number
  SUPERVISOR_ERROR: number
  REPAIR_BUSY: number
  REPAIR_TIMEOUT: number
  REPAIR_FAILED: number
  SIG_INVALID: number
  QC_INVALID: number
}>

export declare class MonsterNode extends EventEmitter {
  readonly id: string
  readonly nodes: string[]
  readonly pubKeys: Map<string, Buffer>
  readonly clusterId: Buffer
  readonly quorum: number
  readonly f: number
  readonly b: number
  readonly databasePath: string
  readonly state: NodeState
  readonly leader: string | null
  readonly view: bigint
  readonly seq: bigint
  readonly commitSeq: bigint
  readonly commitView: bigint
  readonly replicas: string[]
  readonly isOpen: boolean
  readonly repairNeeded: boolean

  constructor(
    id: string,
    peers: PeersMap,
    secretKey: Uint8Array,
    send: SendFn,
    databasePath: string,
    apply: ApplyFn,
    opts?: MonsterNodeOptions,
  )

  open(): Promise<void>
  close(): Promise<void>
  stop(): void
  onReceive(frame: Buffer): void
  append<T = unknown>(data: Buffer): Promise<[bigint, T]>
  appendBatch<T = unknown>(items: Buffer[]): Promise<[bigint, Array<PromiseSettledResult<T>>]>
  appendWithProof<T = unknown>(data: Buffer): Promise<[bigint, T, SyncQC]>
  appendBatchWithProof<T = unknown>(items: Buffer[]): Promise<[bigint, Array<PromiseSettledResult<T>>, SyncQC]>
  drainCmd(): Promise<void>
  awaitLeader(commit?: boolean): Promise<void>
  awaitEvent<T = unknown>(type: string, matches?: (value: T) => boolean): Promise<T>
  prepareAutoRepair(): Promise<RepairContext | null>
  repair(context: RepairContext): Promise<void>
}

export interface SupervisorRunConfig {
  node: MonsterNode
  ready?: (node: MonsterNode) => void | Promise<void>
  stop?: () => void | Promise<void>
  cleanup?: () => void | Promise<void>
  failed?: Promise<unknown>
}

export interface SupervisorOptions {
  restartDelay?: number
  startupTimeout?: number
}

export declare class Supervisor extends EventEmitter {
  readonly node: MonsterNode | null
  readonly isStopped: boolean
  constructor(
    setup: (attempt: number, info: { repairing: boolean }) => SupervisorRunConfig | Promise<SupervisorRunConfig>,
    opts?: SupervisorOptions,
  )
  open(): Promise<MonsterNode>
  drainCmd(): Promise<void>
  close(): Promise<void>
}

export declare class TcpCluster extends EventEmitter {
  readonly id: string
  readonly nodes: string[]
  readonly isOpen: boolean
  readonly isStopped: boolean
  readonly failed: Promise<void>
  constructor(
    id: string,
    peers: Record<string, { host: string; port: number }>,
    opts?: {
      bindHost?: string
      reconnectDelay?: number
      connectTimeout?: number
      maxFrameBytes?: number
      maxQueuedBytes?: number
      maxQueuedMessages?: number
      bodyTimeout?: number
      maxConnections?: number
      onDrop?: (to: string, frame: Buffer) => void
    },
  )
  open(): Promise<void>
  close(): Promise<void>
  stop(): void
  send(to: string, frame: Buffer): boolean
}

export declare function generateKeyPair(seed?: Uint8Array | null): KeyPair
export declare function publicKeyFromSecret(secretKey: Uint8Array): Buffer
export declare function verifySyncQc(
  peers: PeersMap,
  quorum: number | null | undefined,
  cmdSeq: bigint,
  outcomes: Array<PromiseSettledResult<unknown>>,
  syncQc: SyncQC,
  items?: Uint8Array[] | null,
): boolean
export declare function verifyPrepareQc(qc: PrepareQC, pubKeys: Map<string, Buffer>, quorum: number): boolean
export declare function verifyTimeoutQc(tqc: TimeoutQC, pubKeys: Map<string, Buffer>, quorum: number): boolean
export declare function verifyNoQuorumProof(proof: NoQuorumProof, pubKeys: Map<string, Buffer>, quorum: number): boolean
export declare function buildRepairManifestQc(
  signedReports: unknown[],
  session: Record<string, unknown>,
  pubKeys: Map<string, Buffer>,
  quorum: number,
): RepairManifestQC | null
export declare function verifyRepairManifestQc(
  manifestQc: RepairManifestQC,
  session: Record<string, unknown>,
  boundarySyncQc: SyncQC,
  pubKeys: Map<string, Buffer>,
  quorum: number,
): {
  receipt: { seq: bigint; entryHash: Buffer; localDigest: Buffer }
  scrubMeta: { nextPage: number; cycleEnd: number; cmdCount: bigint }
  db1Donors: string[]
  db2: {
    pageSize: number
    pageCount: number
    autoVacuum: number
    repairPages: number
    hashes: Buffer
    groupDonors: string[][]
  }
} | null
export declare function defaultQuorum(n: number): number
export declare function validateQuorum(n: number, quorum: number): number
export declare function byzantineTolerance(n: number, quorum: number): number
export declare function crashTolerance(n: number, quorum: number): number
export declare function leaderOf(nodes: string[], view: bigint): string

export declare class BftEngine {
  constructor(host: Record<string, unknown>, opts?: Record<string, unknown>)
}
export declare class MonsterEngine extends BftEngine {
  constructor(host: Record<string, unknown>, opts?: Record<string, unknown>)
}
export declare class RepairEngine extends MonsterEngine {
  constructor(host: Record<string, unknown>, opts?: Record<string, unknown>)
}

export interface FrameOptions {
  maxFrameBytes?: number
  maxQueuedBytes?: number
  maxQueuedMessages?: number
  bodyTimeout?: number
}

export interface FrameConnectOptions extends FrameOptions {
  connectTimeout?: number
  signal?: AbortSignal
}

export interface FrameListenOptions extends FrameOptions {
  signal?: AbortSignal
  maxConnections?: number
}

export interface TcpServerOptions extends FrameListenOptions {
  host?: string
  onConnection?: (connection: Duplex) => void
}

export declare function tcpClient(
  port: number,
  host: string,
  msgCb?: (frame: Buffer) => void,
  opts?: FrameConnectOptions,
): Promise<Duplex>

export declare function tcpServer(
  port: number,
  msgCb: (connection: Duplex, frame: Buffer) => void,
  errCb: (error: Error, connection: Duplex | null) => void,
  opts?: TcpServerOptions,
): Promise<Server>

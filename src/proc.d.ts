import type { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { DatabaseSync } from 'node:sqlite'
import type { DiagnosticEvents, ProcRole, Send } from './types.js'

export interface ProcOptions {
  /** Milliseconds; defaults to 1,000. */
  localTimeout?: number
  /** Milliseconds; defaults to 1,500. */
  electionTimeout?: number
  /** Total public append deadline in milliseconds; also bounds Raft appends and defaults to 1,500. */
  appendTimeout?: number
  quorum?: number
  /** Maximum entries per replication request; defaults to 1,024. */
  rpcMax?: number
  /** Replication byte budget; defaults to 32 MiB. */
  rpcMaxBytes?: number
  /** Entries per SQLite iteration step; defaults to 1,024. */
  iterStepSize?: number
  /** Retained entries after pruning; defaults to 100,000. Zero disables retention and ignores keepTrigger. */
  keepTarget?: number
  /** Prune at this entry count; defaults to 102,000. Must exceed an enabled keepTarget, which must be >= 2. */
  keepTrigger?: number
  /** Pages per DB2 scrub; defaults to 1,024. Zero disables scrubbing and ignores both intervals. */
  scrubPages?: number
  /** Application CMD batches between scrubs; defaults to 100. Zero disables this trigger. */
  scrubIntervalCmd?: number
  /** Milliseconds between scrubs; defaults to 30,000. Zero disables this trigger. A new leader may scrub earlier. */
  scrubIntervalMs?: number
  /** Pages per DB2 repair hash/transfer group and DB1 transfer batch; defaults to 256. Both repair settings must be zero to disable. */
  repairPages?: number
  /** Total milliseconds per repair attempt; defaults to 600,000. Retries do not extend this deadline. */
  repairTimeout?: number
}

export class MonsterProc extends EventEmitter<DiagnosticEvents> {
  constructor(
    role: ProcRole,
    id: string,
    nodes: readonly string[],
    localSend: Send,
    databasePath: string,
    opts?: ProcOptions | (() => ProcOptions),
  )
  role: ProcRole
  id: string
  nodes: string[]
  localTimeout: number
  tickCount: bigint
  readonly isOpen: boolean
  readonly db: DatabaseSync | null

  onReceive(frame: Buffer, from: string): void
  close(): void
}

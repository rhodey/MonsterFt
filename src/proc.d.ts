import type { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { DatabaseSync } from 'node:sqlite'
import type { DiagnosticEvents, ProcRole, Send } from './types.js'

export interface ProcOptions {
  /** Milliseconds; defaults to 1,000. */
  localTimeout?: number
  /** Milliseconds; defaults to 1,500. */
  electionTimeout?: number
  /** Milliseconds; defaults to 1,500. */
  appendTimeout?: number
  quorum?: number
  /** Maximum entries per replication request; defaults to 1,024. */
  rpcMax?: number
  /** Replication byte budget; defaults to 64 MiB. */
  rpcMaxBytes?: number
  /** Entries per SQLite iteration step; defaults to 1,024. */
  iterStepSize?: number
  /** Retention entry counts: provide both, with 2 <= keepTarget < keepTrigger. */
  keepTarget?: number
  keepTrigger?: number
  /** Pages selected by one committed DB2 scrub; requires at least one scrub interval. */
  scrubPages?: number
  /** Completed application CMD batches between scrubs; excludes internal commands. */
  scrubIntervalCmd?: number
  /** Milliseconds between scrubs; a newly elected leader may scrub earlier. */
  scrubIntervalMs?: number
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

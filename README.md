# MonsterFt

MonsterFt survives [Cosmic Radiation](https://en.wikipedia.org/wiki/Single-event_upset)
and hardware faults and builds on crowd favorites Raft and SQLite. For each
command (request), every available node in a cluster executes the application
and captures its change as an [SQLite Session Extension](https://sqlite.org/sessionintro.html)
patchset. The command succeeds when a quorum agrees on the database change
and the return value.

[DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)
reveals that even ECC RAM has an error rate of 1 error per 100 server-years
(Earth). Thus a 100 server fleet is 1 error per 1 year. [Our modeling](MODEL.md)
puts Ft at 1 error per 100 Billion cluster-years 🚨!!


See also [MonsterXt](https://github.com/rhodey/MonsterXt)
and watch live!

<a href="https://www.youtube.com/@americansmeagol/live">
  <img src="https://lock.host/assets/demo-thumb.jpg" alt="Watch the 24/7 live demo" width="600">
</a>

## Minimal example

Create at least three nodes with the same membership IDs:

```js
import { Gate, MonsterProc, MonsterApply } from 'monsterft'

const nodeIds = ['1', '2', '3']
const nodesById = new Map()

function createNode(id) {
  const send = (to, frame) => {
    return nodesById.get(to).onReceive(frame)
  }

  const apply = (db, data, term, seq, index) => {
    if (seq === 0n) {
      db.exec(`
        CREATE TABLE IF NOT EXISTS counters (
          name TEXT PRIMARY KEY NOT NULL,
          value INTEGER NOT NULL
        ) STRICT
      `)
      return
    }

    const command = JSON.parse(data.toString())
    if (command.type !== 'increment') {
      throw new Error(`unknown command: ${command.type}`)
    }

    db.prepare(`
      INSERT INTO counters (name, value) VALUES (?, 1)
        ON CONFLICT (name) DO UPDATE SET value = value + 1
    `).run(command.name)

    return db.prepare(
      'SELECT value FROM counters WHERE name = ?',
    ).get(command.name).value
  }

  const local = new Map()
  const localSend = (from) => (to, frame) => {
    return local.get(to).onReceive(frame, from)
  }

  const gate = new Gate(id, nodeIds, send, localSend('gate'))
  local.set('gate', gate)

  const databasePath = `/tmp/node${id}.db`
  for (const role of ['procA', 'procB', 'procC']) {
    local.set(role, new MonsterProc(
      role, id, nodeIds, localSend(role), databasePath,
    ))
  }
  local.set('apply', new MonsterApply(
    id, localSend('apply'), databasePath, apply,
  ))

  nodesById.set(id, gate)
  return gate
}

const nodes = nodeIds.map(createNode)
await Promise.all(nodes.map((node) => node.open()))
await Promise.all(nodes.map((node) => node.awaitLeader()))

const command = Buffer.from(JSON.stringify({
  type: 'increment',
  name: 'count',
}))
const [cmdSeq, value] = await nodes[0].append(command)
console.log('count =', value)
```

What's going on here is important and also easy to miss: this is a 3 node
Raft cluster but every node is made up of a "gate", three protocol engines,
and one "apply" worker. Gate has this rule: ProcA sends message bodies,
ProcB sends 1/2 their hash, ProcC sends the other half. The three protocol
engines per node turn "strong leader" Raft into "strong correct leader".

`send(to, frame)` and `localSend(to, frame)` allow MonsterFt to be fully
transport-agnostic. send must be ordered but is allowed to be lossy. localSend
must be ordered and reliable. frame is `Buffer` for both. See
[example2/](example2/) for a demo using TCP between nodes and Unix Domain
Sockets between local processes.

### Application and patchset rules

`apply(db, data, term, seq, index)` runs inside an SQLite transaction and
may be synchronous or async. When `seq === 0n` create the application
schema and return, MonsterFt ignores seq 0 result.

MonsterFt uses [SQLite's Session extension](https://sqlite.org/sessionintro.html),
so its standard rules apply:

- Give every replicated table a declared, non-NULL primary key.
- Create schema during the sequence-zero callback; patchsets capture row
  changes, not schema changes.
- Keep replicated state in the `main` database. Temporary,
  virtual, and attached tables are not captured.
- Keep triggers and foreign-key behavior deterministic across nodes.

Nodes must produce matching patchsets and outcomes. Return a
MessagePack-encodable value or throw an error. When `apply` coordinates
external work, use a protocol that gives every node the same stable
observation; see [FETCH.md](FETCH.md).

### Commands

```js
const [cmdSeq, value] = await node.append(buffer)
const [cmdSeq, outcomes] = await node.appendBatch(buffers)
```

Commands (buffers) may be appended through any node (gate). `appendBatch()`
returns one `Promise.allSettled()`-style outcome for each command, in the
same order. A command with error is rolled back without discarding
successful commands; singular `append()` throws its application error
instead.

Useful public state includes `.id`, `.state`, and `.isOpen`. Public events include `change`, `warn`, and `error`.

### Retention, Repair, Scrub

MonsterFt can be configured to limit growth of the Raft log to target limits
and this is called retention. MonsterFt also detects when nodes in a cluster
disagree and then queues repair. Additionally [data scrubbing](https://en.wikipedia.org/wiki/Data_scrubbing)
in the background can also queue repair:

```js
// library defaults
const opts = {
  keepTarget: 400_000,
  keepTrigger: 410_000,
  scrubPages: 4_096,
  scrubIntervalCmd: 0,
  scrubIntervalMs: 4_000,
  repairPages: 1_024,
  repairTimeout: 1_800_000,
}
const proc = new MonsterProc(
  'procA', id, nodeIds, localSend, databasePath, opts
)
```

At Raft log entry `410,000` nodes will shrink the logs so only `400,000`
entries remain, and then again after the next `10,000`. Also every `4s`
the next `4,096` SQLite pages will be scrubbed (and setting a positive
`scrubIntervalCmd` can additionally trigger scrubs by command count). Also at
repair time SQLite pages will be compared in groups of `1,024` and a total repair
budget of `30min` is allowed.

Repair is an online protocol and commands don't stop being accepted or
applied. SQLite `WAL` mode allows a reader to keep a read-only view of
the pages needed for repair while writing moves on. `WAL` "checkpointing"
is paused by read-only views and `repairTimeout` addresses this.

### Examples

- [example1/](example1/): in-process MonsterFt cluster.
- [example2/](example2/): supervised child processes, Unix sockets, and TCP.
- [example3/](example3/): supervised MonsterFt with HTTP side effects.

```sh
./nix/run.sh example1/entry.sh
./nix/run.sh example2/entry.sh
./nix/run.sh example3/entry.sh
```

SQLite needs `SQLITE_ENABLE_DBPAGE_VTAB` at compile time for page level
repairs. Nodejs bundled SQLite lacks this and so Nix was added to close the
gap. If you look in [run.sh](nix/run.sh) you'll see Docker is used to give
Nix.

### Roadmap

A thorough reading of [DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)
will reveal that even server-grade ECC RAM has an error rate of 1 error
per 100 server-years (Earth). Thus a 100 server fleet is 1 error per 1 year.
Our original goal for MonsterFt was 1 in 100 Billion cluster-years and
[Our Modeling](MODEL.md) says we've unlocked this 🚨!!

The next frontier for MonsterFT is to expand on roughly 15k test cases and
to include the best of new testing methodologies, especially deterministic
simulation testing. MonsterFt has these users in mind: space, aerospace,
defense, fintech, ai (autonomy).

#### Latency (rust (p95))

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 0.830ms | 1.563ms |
| 256 | 1.835ms | 2.625ms |
| 512 | 2.910ms | 3.741ms |
| 1024 | 5.102ms | 5.766ms |

#### Throughput (rust)

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 1,958/s | 1,001/s |
| 256 | 161,172/s | 123,373/s |
| 512 | 193,955/s | 161,142/s |
| 1024 | 211,767/s | 194,083/s |

### Collaborations

The work is licensed `AGPL-3.0-only` to encourage collaborations while
leaving open a path for negotiating commercial licenses and support
packages. I incorporated [Lock Host, Inc](https://lock.host/) for some works
years ago and led to this. Write to hello@lock.host for commercial licenses
and other inquiries. Opening GitHub issues is also encouraged.

### Install


The software is on NPM with version `0.9.5`. You'd use [the rust/](rust/)
pretty much in all prod cases but the JS is here for dev/prototype. See
[PRODUCTION.md](PRODUCTION.md) for everything not yet mentioned:

```sh
npm install monsterft
```

### Copyright

LOCK HOST, INC. 2026.

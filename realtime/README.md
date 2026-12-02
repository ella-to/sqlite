# realtime

```bash
go get ella.to/sqlite
```

```go
import (
    "ella.to/sqlite"
    "ella.to/sqlite/realtime"
    "ella.to/sqlite/realtime/client" // Go client for the SSE endpoint
)
```

Realtime change streams for [`ella.to/sqlite`](https://pkg.go.dev/ella.to/sqlite), delivered to devices over Server-Sent Events with [`ella.to/sse`](https://pkg.go.dev/ella.to/sse). It works like Supabase Realtime, but for an embedded SQLite database in a single Go binary.

- **Change capture with triggers.** Every INSERT, UPDATE and DELETE on a tracked table is written to a change log inside the same transaction. A rolled-back write never produces an event, and writes from other connections or processes are captured too.
- **Role-based access with row and column security.** Access is denied by default. Policies grant roles access to a table (RBAC), can limit the visible rows (`Eq`, `In`, `Owner`, `Exists(SQL)`, `And/Or/Not`, `Func`), and can limit the visible columns. Roles can inherit from other roles.
- **Correct visibility transitions.** An UPDATE that moves a row *into* a subscriber's view arrives as an INSERT, and one that moves it *out* arrives as a DELETE. Client caches stay correct, and the data the client couldn't see never leaks.
- **Resumable streams.** Change ids are SSE event ids. A reconnecting device sends `Last-Event-ID` and the server replays what it missed from the log. If that history has been pruned, the server sends a `reset` event.
- **Transactions arrive whole.** Every change made in one `Engine.Write` (or reducer call) reaches a subscriber as one unit, and clients apply it atomically. Nobody ever sees half of a transfer or half of a move.
- **SpacetimeDB-style apps.** Reducers are typed Go functions that clients call as the write path; each runs as one transaction with the caller as `Sender`. Client caches (Go and JS) start from a consistent snapshot, apply transactions atomically, and let a caller read its own write as soon as the call returns. Connect/disconnect hooks handle presence.
- **Built for speed.** Each event variant is encoded once and the same bytes go to every subscriber with that view. Policy checks cost about 85 ns per subscriber, and slow clients are disconnected instead of stalling everyone else.

```
 writer ──► BEGIN; INSERT/UPDATE/DELETE ──► trigger ──► _realtime_changes ──► COMMIT
                                                               │
            Engine.Write wakes the hub (other writers: poll)   ▼
                        ┌─────────────────── hub (1 goroutine) ──────────────────┐
                        │ read batch → filters → policies (RLS/CLS) → transitions│
                        │ → encode once per view → per-subscriber queue           │
                        └───────┬─────────────────┬──────────────────┬───────────┘
                           SSE handler       SSE handler        Subscriber.Next
                           (browser)         (mobile app)       (in-process Go)
```

## Quick start

```go
db, _ := sqlite.New(ctx, sqlite.WithFile("app.db"))
sqlite.RunScript(ctx, db, `CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY, room_id INTEGER, user_id TEXT, body TEXT)`)

engine, _ := realtime.New(ctx, db)
defer engine.Close()

engine.Track(ctx, "messages")                      // install capture triggers
engine.DefineRole("admin", "user")                 // admin inherits user
engine.AddPolicy("messages", realtime.Policy{
    Name:  "room members",
    Roles: []string{"user"},
    Rule:  realtime.Exists(`SELECT 1 FROM room_members WHERE room_id = ? AND user_id = ?`,
        realtime.Col("room_id"), realtime.UserID()),
})
engine.AddPolicy("messages", realtime.Policy{Name: "admins", Roles: []string{"admin"}})

http.Handle("/realtime", engine.Handler(&realtime.JWT{Secret: secret}))

// write through the engine so subscribers are woken immediately
engine.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error { ... })
```

Browser:

```js
const es = new EventSource(`/realtime?table=messages&messages.room_id=eq.7&since=${cursor}&access_token=${token}`)
es.addEventListener('change', (e) => {
  const { id, table, type, record, old_record } = JSON.parse(e.data)
})
es.addEventListener('reset', () => { es.close(); /* reload snapshot, resubscribe */ })
```

Go (services, CLIs, tests):

```go
stream, _ := client.Subscribe(ctx, "http://host/realtime",
    client.NewQuery().Table("messages", "insert").Where("messages", "room_id", "eq", 7),
    client.WithTokenFunc(currentToken))
for {
    ev, err := stream.NextChange()             // reconnects + resumes automatically
    msg, _ := client.Decode[Message](ev)
}
```

## Examples

[`guide.md`](guide.md) walks through every example with code.

| Example | Shows |
|---|---|
| [`examples/chat`](examples/chat) | Browser chat. Room membership via `Exists`, live join/leave, admin role, snapshot + cursor, reset handling. Run it with `go run ./examples/chat` and open http://localhost:8080 |
| [`examples/todos`](examples/todos) | Four devices on one table, each seeing a different stream. Row security, column masks, role inheritance, and a todo reassigned from alice to bob showing up as DELETE for her and INSERT for him |
| [`examples/sync`](examples/sync) | An offline-first device replica: snapshot, live updates, going offline, resuming from the cursor, and recovering after the server pruned its history |
| [`examples/multitenant`](examples/multitenant) | SaaS tenant isolation via JWT claims, a `billing` role that inherits `member` and sees more columns, a client filter, `OnConnect` rejecting suspended tenants, and the 403 for filtering on a hidden column |
| [`examples/jobqueue`](examples/jobqueue) | In-process workers with no HTTP: filters used as a queue, atomic claiming, retries redelivered through visibility transitions, and resuming from a persisted cursor |
| [`examples/board`](examples/board) | **SpacetimeDB-style** collaborative kanban: reducers as the only write path, `realtime.js` client caches, atomic multi-row moves, read-your-writes and presence hooks. Run it with `go run ./examples/board` and open http://localhost:8080 in two windows |
| [`example_test.go`](example_test.go) | Runnable godoc examples with verified output |

## Reducers and client caches

This is the SpacetimeDB model: clients don't write tables directly. They call **reducers**, and they keep a **local cache** of what they can see.

```go
realtime.Reducer(engine, "move_card", func(rc *realtime.ReducerContext, in struct {
    ID   int64  `json:"id"`
    Lane string `json:"lane"`
}) error {
    if !lanes[in.Lane] {
        return realtime.Reject("unknown lane %q", in.Lane) // 400, rolled back
    }
    return rc.Exec(`UPDATE cards SET lane = ?, updated_by = ? WHERE id = ?`, in.Lane, rc.Sender.ID, in.ID)
}, realtime.AllowRoles("member"))                         // deny by default

engine.OnClientConnected(func(rc *realtime.ReducerContext) error { /* presence */ return nil })
engine.OnClientDisconnected(func(rc *realtime.ReducerContext) error { return nil })

mux.Handle("POST /call/{reducer}", engine.CallHandler(auth)) // -> {"tx":T,"id":N}
mux.Handle("GET /realtime.js", realtime.ClientScript())      // the browser client
```

Browser (`realtime.js`, which streams with `fetch`, so the token goes in a header):

```js
import { connect } from '/realtime.js'
const db = await connect({ url: '/realtime', callUrl: '/call', token, tables: ['cards', 'presence'],
                           onTx: (cursor, db) => render(db) })
db.rows('cards')                                   // snapshot + live, by primary key
await db.call('move_card', { id: 7, lane: 'done' }) // resolves once db has the change
```

TypeScript: copy [`js/realtime.d.ts`](js/realtime.d.ts) next to `realtime.js` and describe your tables and reducers to get typed rows, filters and calls:

```ts
type Schema = { cards: { id: number; lane: string; title: string } }
type Reducers = { move_card: { id: number; lane: string } }
const db = await connect<Schema, Reducers>({ url: '/realtime', callUrl: '/call', tables: ['cards'] })
db.rows('cards')                                   // Schema['cards'][]
await db.call('move_card', { id: 7, lane: 'done' }) // args checked against Reducers
```

Go:

```go
cache, _ := client.Open(ctx, "http://host/realtime", client.NewQuery().Table("cards"),
    client.WithToken(token), client.WithCallURL("http://host/call"),
    client.OnUpdate(func(table string, old, new json.RawMessage) {}))
cards, _ := client.Rows[Card](cache, "cards")
cache.Call(ctx, "move_card", map[string]any{"id": 7, "lane": "done"})
```

How it holds together:

- **Transaction ids.** `Engine.Write` stamps every change it captures with the id of its first change, in the same transaction. The hub never splits a transaction across batches. Writes made outside `Engine.Write` get `tx: 0` and are delivered one change at a time.
- **Atomic apply.** The changes of a transaction go out back to back, and only the last frame carries an SSE `id:`. Clients buffer until that frame arrives, so `Last-Event-ID` always points at a transaction boundary, and a dropped connection resumes from the last complete transaction.
- **Snapshot in the stream.** In cache mode (`snapshot=1`) the stream starts with every visible row. The rows are read in one transaction and filtered by the same policy code as live events; filters and policy rules are pushed into the SQL `WHERE` where that's provably safe, so indexes apply. A client whose cursor was pruned gets a fresh snapshot instead of a reset.
- **Read your writes.** A reducer call returns the change id of its commit. The caller's subscriptions get a checkpoint at that id right away, even when the write changed nothing they can see, so `await call()` never hangs.

Tested end to end, including through a fake network that cuts the stream mid-transaction: both the Go and JS caches converge to exactly the database content and never expose half a transaction.

## SSE protocol

`GET /realtime?<query>` with `Authorization: Bearer <jwt>` or `?access_token=<jwt>` (browsers' `EventSource` can't set headers).

| Query | Meaning |
|---|---|
| `table=messages` | subscribe to a table (repeatable) |
| `table=messages:insert,delete` | only some operations |
| `messages.room_id=eq.42` | filter `<table>.<column>=<op>.<value>`, ops `eq neq lt lte gt gte` |
| `messages.kind=in.(text,image)` | in-list |
| `messages.deleted_at=is.null` | `is.null`, `is.notnull`, `is.true`, `is.false` |
| `since=1234` | replay changes after id 1234 (`Last-Event-ID` header wins) |
| `snapshot=1` | cache mode: start with every visible row, unless resuming |

| Event | Data | Notes |
|---|---|---|
| `snapshot` | `{"seq","table","key","rows"}` | cache mode, before `ready`, in chunks of 500 rows; `seq` 0 starts a new snapshot, `key` lists the primary key columns |
| `ready` | `{"start":N,"snapshot":bool}` | subscription is live; after a snapshot it carries `id: <cursor>` and means "replace your cache now" |
| `change` | `{"id","table","type","record","old_record","ts","tx"}` | a transaction's changes come back to back; only the last frame has an `id:`, which is when to apply them |
| `checkpoint` | `{"id":N}` | only advances the client's `Last-Event-ID`, so a client that sees few events doesn't replay a long stretch of irrelevant log |
| `reset` | `{"since","pruned_upto","head"}` | the cursor is too old: reload the state and resubscribe. The stream ends |

Status codes: 401 for bad or missing credentials, 403 when no policy grants the table or a filter touches a hidden column, 404 for an untracked table, 400 for a malformed query, 503 when the subscriber limit is reached or the server is shutting down. The stream also ends when the JWT's `exp` passes, so clients must reconnect with a fresh token.

## Security model

- **Deny by default.** A principal can subscribe to a table only if one of its roles (including inherited ones) has a policy on it. `Roles: []string{"*"}` grants everyone, including anonymous principals.
- **Permissive policies.** As in Postgres RLS, a row is visible when *any* applicable policy allows it, and the visible columns are the union of the allowing policies' columns. Primary key columns are always visible.
- **Per-image evaluation.** For an UPDATE, the old and new images are each checked and masked with their own column set, so the old image never reveals columns that weren't visible at the time.
- **No filter probing.** Client filters may only reference columns the principal can see under *every* applicable policy. Otherwise `salary=gt.100000` could be used to infer hidden values.
- **Fail closed.** If a rule errors (for example a broken `Exists` query), the event is withheld and logged.
- **Excluded columns.** `Track(ctx, "users", ExcludeColumns("password_hash"))` keeps secrets out of the log entirely. Updates that only touch excluded columns produce no event.
- **`Exists` timing.** It runs at dispatch time (usually under 1 ms after commit) against the current state. A message posted just before someone joins a room may reach them. If access must follow write-time state exactly, store the deciding value in the row and use a column rule.

## Consistent initial load

```go
cursor, err := engine.Snapshot(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
    // read the initial state here: same transaction as the cursor
})
// client subscribes with since=cursor: every later change exactly once
```

## Retention

```go
realtime.New(ctx, db, realtime.WithRetention(realtime.Retention{MaxAge: 24 * time.Hour, MaxRows: 1_000_000}))
```

Pruning runs in chunks of 5,000 rows so it never holds the write lock for long. It never deletes changes the dispatcher hasn't delivered yet, and always keeps the newest change, so ids are never reused. Clients whose cursor falls into the pruned range receive a `reset`.

## Performance

Apple M2 Pro, `go test -bench .`, ranges over 4 runs:

| Benchmark | Result |
|---|---|
| Insert, untracked, 100 rows/tx | 1.27 µs/row |
| Insert, tracked (trigger + log + transaction id), 100 rows/tx | 4.6 µs/row |
| Insert via `Engine.Write`, untracked / tracked, 1 row/tx | 19 / 34 µs |
| Dispatch, subscriber filtered out by a row rule (`Eq` + `Claim`), 100–10,000 subs | 82–100 ns per subscriber |
| Dispatch, event delivered, full access, 1,000–10,000 subs | 0.1–0.6 µs per subscriber |
| Dispatch, event delivered, column mask, 10,000 subs | 0.17–0.19 µs per subscriber, ~50 allocs per change in total |
| Commit → delivered to subscriber (incl. the write) | 49–52 µs |
| Event encoding | 283–290 ns, 2 allocs |

Transaction ids cost about 2 µs per transaction plus 0.8 µs per captured row. A first design, with a marker table the triggers read, cost 13 µs per transaction, because every commit had to write an extra page; stamping the change rows instead reuses pages the transaction writes anyway.

Delivery cost is mostly waking the receiving connection's goroutine, which a server pays anyway to write to that socket. Policy evaluation itself is the ~85 ns of the filtered-out case. One change fanned out to 10,000 subscribers takes about 1–5 ms.

Why it's fast:

- Events are encoded once per distinct view and written with `PushEncoded`, so there's no per-connection JSON work.
- Full-access subscribers skip JSON decoding entirely and get the bytes exactly as stored.
- One goroutine dispatches and each connection writes on its own goroutine with a bounded queue. A slow client gets `ErrSlowConsumer`, then reconnects and resumes from the log.
- The handler drains its queue in batches with a single flush.
- When nobody is subscribed, the hub only reads the head id.
- `Exists` results are memoised per batch, so a burst of 1,000 messages in one room for 10,000 members costs one query.
- No-op UPDATEs are dropped in the trigger's `WHEN` clause, before they reach the log.
- The log has no `AUTOINCREMENT`, which saves 27% of the trigger cost. Pruning keeps the newest row instead, so ids stay unique.

## Testing

```sh
go test -race ./...                      # 116 tests, ~91% coverage
go test -run '^$' -bench . .             # benchmarks
go test -run '^$' -fuzz FuzzParseQuery . # also FuzzVerifyJWT, FuzzCompare
```

## Notes and limitations

- Call `Track` on every start and again after changing a table's columns (it's idempotent). `AddPolicy` needs the table to be tracked first, and policies apply to subscriptions created afterwards.
- BLOB values appear hex-encoded in records, because JSON can't hold raw bytes.
- `sqlite.WithFile` opens with `cache=shared`, where connections lock whole tables instead of using WAL snapshots. Readers wait while a writer is active, and a read transaction that touches several tables can deadlock with a writer that locks them in the opposite order (SQLite then returns `database is deadlocked` to one of them). This package orders its own reads so it never causes that, but your queries can hit it. For full WAL concurrency use `sqlite.WithStringConn("file:app.db")`.
- Run the server behind HTTP/2 when browsers open several streams. HTTP/1.1 allows only about 6 connections per origin, so prefer one stream with several `table=` parameters.
- `http.Server.Shutdown` doesn't interrupt streaming handlers. Call `engine.Close()` from `RegisterOnShutdown`, as `examples/chat` does.
- Tokens in `?access_token=` can end up in access logs. Use short-lived tokens.

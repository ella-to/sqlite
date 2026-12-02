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
| [`example_test.go`](example_test.go) | Runnable godoc examples with verified output |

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

| Event | Data | Notes |
|---|---|---|
| `ready` | `{"start":N}` | subscription is live |
| `change` | `{"id","table","type","record","old_record","ts"}` | `id:` is the change id |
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
| Insert, tracked (trigger + log), 100 rows/tx | 3.8 µs/row |
| Insert, untracked / tracked, 1 row/tx | 17 / 29 µs |
| Dispatch, subscriber filtered out by a row rule (`Eq` + `Claim`), 100–10,000 subs | 85–100 ns per subscriber |
| Dispatch, event delivered, full access, 1,000–10,000 subs | 0.28–0.5 µs per subscriber |
| Dispatch, event delivered, column mask, 10,000 subs | 0.3–0.6 µs per subscriber, constant 34 allocs per change |
| Commit → delivered to subscriber (incl. the write) | 46–54 µs |
| Event encoding | 216–235 ns, 2 allocs |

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
- `sqlite.WithFile` opens with `cache=shared`. Concurrent readers then wait on table locks while a writer is active. It works, but for maximum read concurrency use `sqlite.WithStringConn("file:app.db")`.
- Run the server behind HTTP/2 when browsers open several streams. HTTP/1.1 allows only about 6 connections per origin, so prefer one stream with several `table=` parameters.
- `http.Server.Shutdown` doesn't interrupt streaming handlers. Call `engine.Close()` from `RegisterOnShutdown`, as `examples/chat` does.
- Tokens in `?access_token=` can end up in access logs. Use short-lived tokens.

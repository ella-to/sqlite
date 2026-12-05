# Guide

Commands below run from the `realtime/` directory of `ella.to/sqlite` (from the repo root, prefix paths with `./realtime`, e.g. `go run ./realtime/examples/chat`).

A walk through the examples, from the smallest setup to full applications. Every snippet is taken from code in this repository that compiles and runs.

| # | Example | Run | Topic |
|---|---|---|---|
| 1 | [Quick start](#1-quick-start) | `go test -run Example -v .` | the engine in 30 lines |
| 2 | [Todos](#2-todos-rbac-row-and-column-security) | `go run ./examples/todos` | roles, row rules, column masks, transitions |
| 3 | [Multi-tenant](#3-multi-tenant-saas) | `go run ./examples/multitenant` | tenant isolation with JWT claims, `OnConnect` |
| 4 | [Chat](#4-chat-browser-app) | `go run ./examples/chat` | browser app, `Exists` membership, snapshot + cursor |
| 5 | [Sync](#5-offline-sync) | `go run ./examples/sync` | offline devices, resume, reset |
| 6 | [Job queue](#6-job-queue-in-process) | `go run ./examples/jobqueue` | in-process subscribers, filters as queues |
| 7 | [Board](#7-board-spacetimedb-style) | `go run ./examples/board` | reducers, client caches, atomic transactions, presence |
| 8 | [Multiplex](#8-one-stream-many-subscriptions) | `go run ./examples/multiplex` | one connection carrying many subscriptions |
| | [Cheat sheet](#cheat-sheet) | | rules, query syntax, events, clients |

---

## 1. Quick start

Track a table, grant access, and receive changes, all in process. From [`example_test.go`](example_test.go):

```go
db, _ := sqlite.New(ctx, sqlite.WithFile("app.db"))
sqlite.RunScript(ctx, db, `CREATE TABLE todos (id INTEGER PRIMARY KEY, title TEXT, done INTEGER DEFAULT 0)`)

engine, _ := realtime.New(ctx, db)
defer engine.Close()

engine.Track(ctx, "todos")                                                  // installs the capture triggers
engine.AddPolicy("todos", realtime.Policy{Name: "everyone", Roles: []string{"*"}}) // deny by default

sub, _ := engine.Subscribe(ctx, &realtime.Principal{ID: "u1"}, realtime.Request{
    Tables: []realtime.TableRequest{{Table: "todos"}},
    Since:  -1, // live only
})
defer sub.Close()

// write through the engine: subscribers are woken right after the commit
engine.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
    stmt, err := conn.Prepare(ctx, `INSERT INTO todos (title) VALUES (?)`, "write docs")
    if err != nil {
        return err
    }
    _, err = stmt.Step()
    return err
})
// ... then an UPDATE (done = 1) and a DELETE the same way

for ev, err := range sub.Events(ctx) {
    if err != nil {
        break
    }
    fmt.Println(ev.ID, ev.Op, string(ev.Record), string(ev.OldRecord))
}
```

```
1 INSERT {"id":1,"title":"write docs","done":0}
2 UPDATE {"id":1,"title":"write docs","done":1} {"id":1,"title":"write docs","done":0}
3 DELETE                                        {"id":1,"title":"write docs","done":1}
```

To serve the same stream to devices, mount the handler:

```go
http.Handle("/realtime", engine.Handler(&realtime.JWT{Secret: secret}))
```

---

## 2. Todos: RBAC, row and column security

[`examples/todos`](examples/todos/main.go). Four devices subscribe to the same table and each receives a different stream.

### Policies

```go
engine.Track(ctx, "todos")
engine.DefineRole("admin", "support") // admin inherits every support policy

engine.AddPolicy("todos", realtime.Policy{
    Name:  "users own their todos",
    Roles: []string{"user"},
    Rule:  realtime.Owner("owner"), // owner = principal.ID   (row level)
})
engine.AddPolicy("todos", realtime.Policy{
    Name:    "support sees all, minus notes",
    Roles:   []string{"support"},
    Columns: []string{"owner", "title", "done"}, //           (column level)
})
engine.AddPolicy("todos", realtime.Policy{
    Name:  "admins see everything",
    Roles: []string{"admin"},
})
```

### Devices (Go client over HTTP)

```go
srv := &http.Server{Handler: engine.Handler(&realtime.JWT{Secret: secret})}

token, _ := realtime.SignJWT(secret, map[string]any{"sub": "alice", "roles": []string{"user"}})
stream, _ := client.Subscribe(ctx, url, client.NewQuery().Table("todos"), client.WithToken(token))
defer stream.Close()

for {
    ev, err := stream.NextChange() // skips ready/checkpoint events
    if err != nil {
        return
    }
    fmt.Println(ev.Type, string(ev.Record), string(ev.OldRecord))
}
```

### Writes

```go
write(`INSERT INTO todos (owner, title, private_note) VALUES ('alice', 'buy milk', 'lactose free!')`)
write(`INSERT INTO todos (owner, title) VALUES ('bob', 'fix bike')`)
write(`UPDATE todos SET done = 1 WHERE title = 'buy milk'`)
write(`UPDATE todos SET private_note = 'only admins see this change' WHERE title = 'fix bike'`)
write(`UPDATE todos SET owner = 'bob' WHERE title = 'buy milk'`) // reassignment
```

### What each device receives

```
alice (user):
    INSERT {id:1,owner:alice,title:buy milk,done:0,private_note:lactose free!}
    UPDATE ...done:0... -> ...done:1...
    DELETE {id:1,owner:alice,...}            <- the row left her view

bob (user):
    INSERT {id:2,owner:bob,title:fix bike,...}
    UPDATE ...private_note:null -> ...private_note:only admins see this change
    INSERT {id:1,owner:bob,title:buy milk,...}   <- the row entered his view

sam (support):                               <- never sees private_note
    INSERT {id:1,owner:alice,title:buy milk,done:0}
    INSERT {id:2,owner:bob,title:fix bike,done:0}
    UPDATE {...done:0} -> {...done:1}
    UPDATE {...owner:alice...} -> {...owner:bob...}
                                             (the private_note-only update is not sent)
root (admin): all five changes, all columns
```

Points to notice:

- The reassignment is a single UPDATE, yet Alice gets a **DELETE** and Bob an **INSERT**, and Bob's event carries no `old_record`, so he never learns the previous owner.
- An update that only touches columns hidden from Sam produces nothing for Sam.

---

## 3. Multi-tenant SaaS

[`examples/multitenant`](examples/multitenant/main.go). One table and one endpoint serve every tenant. The tenant comes from the JWT.

### Policies driven by claims

```go
sameOrg := realtime.Eq("org_id", realtime.Claim("org")) // compared per subscriber

engine.AddPolicy("orders", realtime.Policy{
    Name:    "members see their org, no card data",
    Roles:   []string{"member"},
    Rule:    sameOrg,
    Columns: []string{"org_id", "customer", "amount_cents", "status"},
})
engine.AddPolicy("orders", realtime.Policy{
    Name:  "billing sees their org, all columns",
    Roles: []string{"billing"},
    Rule:  sameOrg,
})
engine.AddPolicy("orders", realtime.Policy{Name: "support sees everything", Roles: []string{"superadmin"}})
engine.DefineRole("billing", "member")
```

### Rejecting connections before they subscribe

```go
handler := engine.Handler(&realtime.JWT{Secret: secret},
    realtime.WithOnConnect(func(r *http.Request, p *realtime.Principal, req *realtime.Request) error {
        if p.Claim("suspended") == true {
            return fmt.Errorf("%w: tenant %v is suspended", realtime.ErrForbidden, p.Claim("org"))
        }
        return nil // you may also edit req, e.g. append mandatory filters
    }),
)
```

### Tokens and a client side filter

```go
token, _ := realtime.SignJWT(secret, map[string]any{
    "sub": "carol", "org": "globex", "roles": []string{"member"},
    "exp": time.Now().Add(time.Hour).Unix(), // the stream ends when this passes
})

// carol only wants paid orders
q := client.NewQuery().Table("orders").Where("orders", "status", "eq", "paid")
stream, _ := client.Subscribe(ctx, url, q, client.WithToken(token))
```

### Output

```
rejected subscriptions:
member filtering on hidden card_last4  -> 403 realtime: forbidden: filter on column "card_last4" of "orders"
                                          which is hidden by policy "members see their org, no card data"
suspended tenant                       -> 403 realtime: forbidden: tenant initech is suspended
guest role without any policy          -> 403 realtime: forbidden: no policy grants access to "orders"

alice (member, org="acme"):
    INSERT {id:1,org_id:acme,customer:Wile E.,amount_cents:1999,status:pending}
    UPDATE {id:1,org_id:acme,customer:Wile E.,amount_cents:1999,status:paid}
bob (billing, org="acme"):
    INSERT {...,status:pending,card_last4:4242}
    UPDATE {...,status:paid,card_last4:4242}
carol (member, org="globex", filter status=eq.paid):
    INSERT {id:2,org_id:globex,customer:Hank S.,amount_cents:5000,status:paid}
root (superadmin):
    all four changes of both orgs, all columns
```

Points to notice:

- Carol's order was inserted as `pending`, which doesn't match her filter. When it was paid it *entered* her view, so it arrives as an INSERT.
- A member can't filter on `card_last4`. If they could, they could guess card numbers from which events arrive.

---

## 4. Chat (browser app)

[`examples/chat`](examples/chat) is a multi-room chat. Run `go run ./examples/chat`, then open <http://localhost:8080> in two windows.

### Server: relationship-based access

```go
engine.Track(ctx, "messages")
engine.Track(ctx, "room_members")
engine.Track(ctx, "rooms")
engine.DefineRole("admin", "user")

isMember := realtime.Exists(`SELECT 1 FROM room_members WHERE room_id = ? AND user_id = ?`,
    realtime.Col("room_id"), realtime.UserID())

engine.AddPolicy("messages", realtime.Policy{Name: "members read their rooms", Roles: []string{"user"}, Rule: isMember})
engine.AddPolicy("messages", realtime.Policy{Name: "admins read everything", Roles: []string{"admin"}})
engine.AddPolicy("rooms", realtime.Policy{Name: "room directory is public", Roles: []string{"user"}})
engine.AddPolicy("room_members", realtime.Policy{Name: "own memberships", Roles: []string{"user"}, Rule: realtime.Owner("user_id")})

mux.Handle("GET /realtime", engine.Handler(auth))
srv.RegisterOnShutdown(func() { engine.Close() }) // ends the streaming handlers
```

### Server: history plus cursor in one snapshot

```go
func (s *server) history(w http.ResponseWriter, r *http.Request, p *realtime.Principal) {
    roomID, _ := strconv.ParseInt(r.PathValue("id"), 10, 64)
    messages := []message{}
    cursor, err := s.engine.Snapshot(r.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
        if !p.HasRole("admin") {
            if ok, err := member(ctx, conn, roomID, p.ID); err != nil || !ok {
                return cmp.Or(err, realtime.ErrForbidden)
            }
        }
        stmt, err := conn.Prepare(ctx, `SELECT id, room_id, user_id, body, created_at FROM
            (SELECT * FROM messages WHERE room_id = ? ORDER BY id DESC LIMIT 100) ORDER BY id`, roomID)
        // ... collect rows ...
    })
    if err != nil {
        http.Error(w, err.Error(), realtime.StatusCode(err))
        return
    }
    writeJSON(w, map[string]any{"cursor": cursor, "messages": messages})
}
```

### Server: posting checks membership in the same transaction

```go
err = s.engine.Write(r.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
    if ok, err := member(ctx, conn, roomID, p.ID); err != nil || !ok {
        return cmp.Or(err, realtime.ErrForbidden)
    }
    stmt, err := conn.Prepare(ctx, `INSERT INTO messages (room_id, user_id, body, created_at) VALUES (?, ?, ?, ?)`,
        roomID, p.ID, in.Body, time.Now().UnixMilli())
    if err != nil {
        return err
    }
    _, err = stmt.Step()
    return err
})
```

### Browser

```js
async function openRoom(id) {
  const snapshot = await api('GET', `/api/rooms/${id}/messages`) // { cursor, messages }
  render(snapshot.messages)

  // EventSource can't send headers, so the token goes in the URL.
  // since= replays anything committed after the snapshot; on reconnect the
  // browser sends Last-Event-ID automatically.
  const es = new EventSource(
    `/realtime?table=messages&messages.room_id=eq.${id}&since=${snapshot.cursor}` +
    `&access_token=${encodeURIComponent(token)}`)

  es.addEventListener('ready', () => status('live'))
  es.addEventListener('change', (e) => {
    const ev = JSON.parse(e.data)
    if (ev.type === 'INSERT') append(ev.record)
    if (ev.type === 'DELETE') remove(ev.old_record.id)
  })
  es.addEventListener('reset', () => { es.close(); openRoom(id) }) // history pruned: reload
}
```

### With curl

```sh
TOKEN=$(curl -s -XPOST localhost:8080/api/login -d '{"user":"alice"}' | jq -r .token)
curl -s -XPOST -H "Authorization: Bearer $TOKEN" localhost:8080/api/rooms/1/join
curl -N "localhost:8080/realtime?table=messages&messages.room_id=eq.1&access_token=$TOKEN"
```

```
event: ready
data: {"start":1}

id: 2
event: change
data: {"id":2,"table":"messages","type":"INSERT","record":{"id":1,"room_id":1,"user_id":"alice","body":"hello","created_at":1796171474780},"ts":1796171474781}
```

A user who isn't a member gets only `event: checkpoint` frames for that change. Their cursor advances without revealing any content.

---

## 5. Offline sync

[`examples/sync`](examples/sync/main.go). A device keeps a local replica through disconnects and server-side pruning.

### Server

```go
mux.HandleFunc("GET /notes", func(w http.ResponseWriter, r *http.Request) {
    notes := []Note{}
    cursor, err := engine.Snapshot(r.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
        stmt, err := conn.Prepare(ctx, `SELECT id, text FROM notes ORDER BY id`)
        // ... collect rows ...
    })
    // ...
    json.NewEncoder(w).Encode(map[string]any{"cursor": cursor, "notes": notes})
})
mux.Handle("GET /realtime", engine.Handler(auth))
```

### Device

```go
type device struct {
    replica map[int64]Note
    cursor  int64 // persist this on the device
    stream  *client.Stream
}

func (d *device) snapshot() {             // step 1: state + cursor
    var snap struct {
        Cursor int64  `json:"cursor"`
        Notes  []Note `json:"notes"`
    }
    // GET /notes into snap
    clear(d.replica)
    for _, n := range snap.Notes {
        d.replica[n.ID] = n
    }
    d.cursor = snap.Cursor
}

func (d *device) connect(ctx context.Context) { // step 2: changes after the cursor
    d.stream, _ = client.Subscribe(ctx, base+"/realtime",
        client.NewQuery().Table("notes"), client.WithLastEventID(d.cursor))
}

func (d *device) apply(n int) {            // step 3: apply and advance the cursor
    for n > 0 {
        ev, err := d.stream.Next()
        if err != nil {
            return
        }
        d.cursor = d.stream.Cursor()       // checkpoints advance it too
        if ev.Kind != "change" {
            continue
        }
        note, _ := client.Decode[Note](ev) // record, or old_record for deletes
        if ev.Type == "DELETE" {
            delete(d.replica, note.ID)
        } else {
            d.replica[note.ID] = note
        }
        n--
    }
}
```

### Handling a reset (step 4)

```go
dev.connect(ctx)
_, err = dev.stream.Next()
if reset, ok := errors.AsType[*client.ResetError](err); ok {
    fmt.Printf("cursor %d is gone (pruned up to %d): reloading\n", reset.Since, reset.PrunedUpTo)
    dev.snapshot()
    dev.connect(ctx)
}
```

### Output

```
1. snapshot      cursor=2 replica=[first second]
2. live update   cursor=3 replica=[first second (edited)]
3. offline       cursor=3 (2 changes missed)
4. reconnected   cursor=5 replica=[second (edited) written while offline]
5. server pruned 7 changes while the device was offline
6. reset         cursor 5 is gone (pruned up to 7): reloading
7. in sync       cursor=9 replica=[second (edited) written while offline a b c back in sync]
```

Retention is configured once on the engine:

```go
realtime.New(ctx, db, realtime.WithRetention(realtime.Retention{MaxAge: 24 * time.Hour, MaxRows: 1_000_000}))
```

---

## 6. Job queue (in process)

[`examples/jobqueue`](examples/jobqueue/main.go). No HTTP at all. Workers are woken by changes instead of polling a table.

### Workers subscribe to "pending" jobs

```go
var system = &realtime.Principal{ID: "system", Roles: []string{"system"}}

engine.Track(ctx, "jobs")
engine.AddPolicy("jobs", realtime.Policy{Name: "internal", Roles: []string{"system"}})

func (q *queue) work(ctx context.Context, name string) {
    sub, _ := q.engine.Subscribe(ctx, system, realtime.Request{
        Since: q.cursor(ctx), // resume where the queue left off
        Tables: []realtime.TableRequest{{
            Table: "jobs",
            Ops:   realtime.OpInsert, // new jobs AND jobs re-entering "pending"
            Where: []realtime.Cond{{Column: "status", Op: realtime.CmpEq, Value: "pending"}},
        }},
    })
    defer sub.Close()

    finish := context.WithoutCancel(ctx) // a started job is finished, not interrupted
    for ev, err := range sub.Events(ctx) {
        if err != nil {
            return
        }
        if !ev.IsCheckpoint() {
            var job Job
            json.Unmarshal(ev.Record, &job)
            q.run(finish, name, job)
        }
        q.saveCursor(finish, ev.ID)
    }
}
```

### Claiming atomically

Every worker receives every pending job. Only one claim matches `status = 'pending'`:

```go
err := q.engine.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
    stmt, err := conn.Prepare(ctx, `UPDATE jobs SET status = 'running', worker = ?, attempts = attempts + 1
        WHERE id = ? AND status = 'pending' RETURNING id`, worker, job.ID)
    if err != nil {
        return err
    }
    claimed, err = stmt.Step()
    if err != nil {
        return err
    }
    return stmt.Reset()
})
if !claimed {
    return // another worker won, or a stale replay
}
```

### Retry for free

Setting a job back to `pending` makes it *enter* the workers' filtered view again, so it is redelivered as an INSERT:

```go
q.exec(ctx, `UPDATE jobs SET status = 'pending' WHERE id = ?`, job.ID)
```

### A watcher for completions

```go
sub, _ := q.engine.Subscribe(ctx, system, realtime.Request{
    Since: -1,
    Tables: []realtime.TableRequest{{
        Table: "jobs",
        Ops:   realtime.OpInsert, // running -> done enters this view
        Where: []realtime.Cond{{Column: "status", Op: realtime.CmpEq, Value: "done"}},
    }},
})
```

### Persisted cursor

```go
// queue_cursor is not tracked, so a plain DB write is enough
stmt, _ := conn.Prepare(ctx, `INSERT INTO queue_cursor (name, cursor) VALUES ('jobs', ?)
    ON CONFLICT (name) DO UPDATE SET cursor = max(cursor, excluded.cursor)`, id)
```

### Output

```
phase 1: two workers, five jobs (one fails once)
   done: job 2 dog.jpg    by w1 after 1 attempt(s) -> thumb_dog.jpg
   done: job 1 cat.jpg    by w2 after 1 attempt(s) -> thumb_cat.jpg
   w1: job 3 flaky.jpg failed, back to pending
   done: job 4 owl.jpg    by w2 after 1 attempt(s) -> thumb_owl.jpg
   done: job 3 flaky.jpg  by w1 after 2 attempt(s) -> thumb_flaky.jpg
   done: job 5 fox.jpg    by w2 after 1 attempt(s) -> thumb_fox.jpg

phase 2: workers stopped, two jobs enqueued while offline
   persisted cursor = 13, head = 18

phase 3: a fresh worker resumes from the persisted cursor
   done: job 6 late-1.jpg by w3 after 1 attempt(s) -> thumb_late-1.jpg
   done: job 7 late-2.jpg by w3 after 1 attempt(s) -> thumb_late-2.jpg
```

Which worker takes which job varies from run to run.

---

## 7. Board (SpacetimeDB-style)

[`examples/board`](examples/board) is a collaborative kanban board. Run `go run ./examples/board`, then open <http://localhost:8080> in two windows with the same board name. Clients never write tables: every change is a **reducer** call, and every browser keeps a **cache** that receives whole transactions.

### Server: tables, policies, presence

```go
engine.Track(ctx, "cards")
engine.Track(ctx, "presence")

sameBoard := realtime.Eq("board", realtime.Claim("board")) // the board comes from the JWT
engine.AddPolicy("cards", realtime.Policy{Name: "board members", Roles: []string{"member"}, Rule: sameBoard})
engine.AddPolicy("presence", realtime.Policy{Name: "board members", Roles: []string{"member"}, Rule: sameBoard})

// lifecycle hooks run as transactions when a stream opens and closes
engine.OnClientConnected(func(rc *realtime.ReducerContext) error {
    return rc.Exec(`INSERT OR REPLACE INTO presence (board, user, since) VALUES (?, ?, ?)`,
        board(rc), rc.Sender.ID, rc.Timestamp.UnixMilli())
})
engine.OnClientDisconnected(func(rc *realtime.ReducerContext) error {
    return rc.Exec(`DELETE FROM presence WHERE board = ? AND user = ?`, board(rc), rc.Sender.ID)
})

mux.Handle("GET /realtime.js", realtime.ClientScript())      // the browser client
mux.Handle("GET /realtime", engine.Handler(auth))            // streams
mux.Handle("POST /call/{reducer}", engine.CallHandler(auth)) // reducers
```

### Server: reducers

A reducer is a typed Go function. It runs in one transaction, `rc.Sender` is the caller, `Reject` rolls back and sends its message to the client (400), and any other error becomes a 500 without details:

```go
realtime.Reducer(engine, "add_card", func(rc *realtime.ReducerContext, in struct {
    Title string `json:"title"`
    Lane  string `json:"lane"`
}) error {
    title := strings.TrimSpace(in.Title)
    if title == "" || len(title) > 200 {
        return realtime.Reject("a card needs a title of at most 200 characters")
    }
    if !lanes[in.Lane] {
        return realtime.Reject("unknown lane %q", in.Lane)
    }
    return rc.Exec(`INSERT INTO cards (board, title, lane, pos, updated_by)
        VALUES (?1, ?2, ?3, (SELECT coalesce(max(pos), 0) + 1 FROM cards WHERE board = ?1 AND lane = ?3), ?4)`,
        board(rc), title, in.Lane, rc.Sender.ID)
}, realtime.AllowRoles("member"))
```

Moving a card renumbers two lanes: several rows change in one transaction, and every client applies them together:

```go
realtime.Reducer(engine, "move_card", func(rc *realtime.ReducerContext, in struct {
    ID   int64  `json:"id"`
    Lane string `json:"lane"`
    Pos  int64  `json:"pos"`
}) error {
    var from string
    var fromPos int64
    if err := rc.QueryRow(`SELECT lane, pos FROM cards WHERE id = ? AND board = ?`,
        []any{in.ID, board(rc)}, &from, &fromPos); err != nil {
        return realtime.Reject("no card %d on this board", in.ID)
    }
    // ... compute pos ...
    if err := rc.Exec(`UPDATE cards SET pos = pos - 1 WHERE board = ? AND lane = ? AND pos > ?`, board(rc), from, fromPos); err != nil {
        return err
    }
    if err := rc.Exec(`UPDATE cards SET pos = pos + 1 WHERE board = ? AND lane = ? AND pos >= ? AND id != ?`, board(rc), in.Lane, pos, in.ID); err != nil {
        return err
    }
    return rc.Exec(`UPDATE cards SET lane = ?, pos = ?, updated_by = ? WHERE id = ?`, in.Lane, pos, rc.Sender.ID, in.ID)
}, realtime.AllowRoles("member"))
```

### Browser

```js
import { connect } from '/realtime.js'

const db = await connect({
  url: '/realtime',
  callUrl: '/call',
  token,
  tables: ['cards', 'presence'],
  // callbacks get the instance last: they first run during connect()
  onTx: (cursor, db) => render(db),
  onStatus: (s) => { statusEl.textContent = s }, // connecting, live, reconnecting
})

db.rows('cards')    // the cache, ordered by primary key
db.rows('presence') // who is on this board right now

// resolves once *our* cache contains the change: no flicker, no refetch
try {
  await db.call('move_card', { id: c.id, lane: 'done', pos: 1 })
} catch (err) {
  errorEl.textContent = err.message // e.g. 'unknown lane "blocked"' (err.status 400)
}
```

### What happens on the wire

```
event: snapshot
data: {"seq":0,"table":"cards","key":["id"],"rows":[{"id":1,"board":"demo","title":"design","lane":"todo","pos":1,...}]}

event: snapshot
data: {"seq":1,"table":"presence","key":["board","user"],"rows":[{"board":"demo","user":"alice","since":...}]}

id: 4
event: ready
data: {"start":4,"snapshot":true}                  <- replace the cache, cursor 4

event: change
data: {"id":5,"table":"cards","type":"UPDATE",...,"tx":5}   <- no id: transaction continues

id: 6
event: change
data: {"id":6,"table":"cards","type":"UPDATE",...,"tx":5}   <- id: apply 5 and 6 together
```

Calling a reducer:

```sh
curl -s -XPOST -H "Authorization: Bearer $TOKEN" localhost:8080/call/add_card -d '{"title":"ship","lane":"todo"}'
{"tx":7,"id":7}
curl -s -XPOST -H "Authorization: Bearer $TOKEN" localhost:8080/call/add_card -d '{"title":"","lane":"todo"}'
{"error":"a card needs a title of at most 200 characters"}
```

### The same from Go

```go
cache, err := client.Open(ctx, "http://localhost:8080/realtime", client.NewQuery().Table("cards").Table("presence"),
    client.WithToken(token),
    client.WithCallURL("http://localhost:8080/call"),
    client.OnUpdate(func(table string, old, new json.RawMessage) { log.Printf("%s: %s -> %s", table, old, new) }),
    client.OnTx(func(c *client.Cache, cursor int64) { redraw(c) }),
)
defer cache.Close()

cards, _ := client.Rows[Card](cache, "cards")
if _, err := cache.Call(ctx, "add_card", map[string]string{"title": "ship", "lane": "todo"}); err != nil {
    if ce, ok := errors.AsType[*client.CallError](err); ok {
        log.Println(ce.Status, ce.Message)
    }
}
row, ok := cache.Get("cards", 7) // by primary key, immediately after Call
```

### In process (tests, workers)

```go
res, err := engine.Call(ctx, principal, "add_card", json.RawMessage(`{"title":"x","lane":"todo"}`))

sub, _ := engine.Subscribe(ctx, principal, realtime.Request{
    Snapshot: true,
    Tables:   []realtime.TableRequest{{Table: "cards"}},
})
for _, t := range sub.Snapshot().Tables { /* t.Key, t.Rows */ }
for u, err := range sub.Updates(ctx) { // one TxUpdate per transaction
    if err != nil {
        break
    }
    fmt.Println(u.Tx, u.ID, len(u.Events))
}
```

What this example demonstrates:

- `render()` never runs on a half-moved card. A move changes up to three rows across two lanes, and the cache applies them in one step.
- `await db.call()` returns after the caller's own cache has the change, so the UI never shows stale data after an action.
- When a browser tab closes, the disconnect hook removes its presence row and everyone else's presence list updates.
- Two boards share the tables and the endpoints, but a client only ever receives its own board's rows.

---

## 8. One stream, many subscriptions

[`examples/multiplex`](examples/multiplex/main.go). A client that watches several things (the open room, its inbox, who is online) can open a stream for each, or put them all on **one connection**. You choose when you create each subscription.

### Server: nothing to add

The same handler serves both. Mount it for GET (streams) and POST (subscription changes):

```go
mux.Handle("/realtime", engine.Handler(auth))
engine.OnClientConnected(fn)    // once per connection, not per subscription
engine.OnClientDisconnected(fn)
```

Optional limit:

```go
realtime.New(ctx, db, realtime.WithMaxSubscriptionsPerConnection(32)) // default 64
```

### Go

```go
// dedicated: one stream per cache
inbox, _ := client.Open(ctx, base+"/realtime", client.NewQuery().Table("inbox"), client.WithToken(tok))

// shared: one stream, many caches
conn, _ := client.Connect(ctx, base+"/realtime", client.WithToken(tok), client.WithCallURL(base+"/call"))
defer conn.Close()

room, _ := conn.Open(ctx, "room", client.NewQuery().Table("messages").Where("messages", "room", "eq", "general"))
inbox, _ := conn.Open(ctx, "inbox", client.NewQuery().Table("inbox"),
    client.OnInsert(func(table string, row json.RawMessage) {
        // a transaction reaching several subscriptions is applied to all
        // of them before any callback runs: room already has the message
    }))
online, _ := conn.Open(ctx, "online", client.NewQuery().Table("online"))

// switch rooms on the same stream
room.Close() // unsubscribes, the connection stays
room, _ = conn.Open(ctx, "room", client.NewQuery().Table("messages").Where("messages", "room", "eq", "random"))

res, _ := conn.Call(ctx, "send", map[string]string{"Room": "random", "Body": "on it"})
// every cache of the connection is at res.ID now
```

### Browser

```js
import { openConnection } from '/realtime.js'

const conn = await openConnection({ url: '/realtime', callUrl: '/call', token })
const inbox = await conn.subscribe('inbox', { tables: ['inbox'], onInsert: (t, row) => toast(row.text) })
let room = await conn.subscribe('room', { tables: [{ table: 'messages', where: { room: 'eq.general' } }] })

// subscribing again with the same id replaces it: new filter, new snapshot
room = await conn.subscribe('room', { tables: [{ table: 'messages', where: { room: 'eq.random' } }] })

await conn.call('send', { Room: 'random', Body: 'hi' }) // waits for every subscription
await room.close()
conn.close()
```

The board example uses exactly this: one connection per page, with `cards` and `presence` subscriptions.

### Output

```
1. dedicated streams
   three caches, three streams:         streams=3 subscriptions=3

2. one connection
   three subscriptions, one stream:     streams=1 subscriptions=3
   online: alice
   #general: hello

3. switch to #random on the same stream
   #random: cats!
   after switching:                     streams=1 subscriptions=3

4. bob mentions alice in #random
   inbox: bob mentioned you in #random (room cache already has 2 messages)
   #random: cats!, @alice look

5. alice replies
   call returned at change 6; every cache is there: room=6 inbox=6 online=6
   #random: cats!, @alice look, on it
```

### On the wire

```
GET /realtime?connect=1&subs=[{"id":"room","tables":[{"table":"messages","where":{"room":["eq.general"]}}],"snapshot":true}]

event: connected
data: {"conn":"7Q2M4KJHC6Z5WXQ3D2R7N5B4AE"}

event: room:snapshot
data: {"seq":0,"table":"messages","key":["id"],"rows":[{"id":1,"room":"general","author":"bob","body":"hello"}]}

id: 2
event: room:ready
data: {"start":2,"snapshot":true}

event: room:change                <- one transaction, two subscriptions,
data: {"id":5,"table":"messages","type":"INSERT",...,"tx":5}

id: 6                             <- one closing id: apply both together
event: inbox:change
data: {"id":6,"table":"inbox","type":"INSERT",...,"tx":5}
```

```sh
curl -XPOST localhost:8080/realtime -H "Authorization: Bearer $TOKEN" -d '{
  "conn": "7Q2M4KJHC6Z5WXQ3D2R7N5B4AE",
  "subscribe": [{"id": "inbox", "tables": [{"table": "inbox"}], "snapshot": true}],
  "unsubscribe": ["room"]
}'
{"subscribed":[{"id":"inbox","start":6}]}
```

What this example demonstrates:

- A reconnecting client re-declares every subscription with its own cursor in the `subs` parameter. Each one resumes where it was, in a single request.
- Snapshots and replayed history are merged with live updates in change-id order, so subscriptions stay consistent with each other even while catching up.
- Connection ids are only usable by the principal that opened the stream. Anyone else gets `410`, the same as for a connection that's gone.

---

## Cheat sheet

### Engine

```go
engine, err := realtime.New(ctx, db,
    realtime.WithPollInterval(100*time.Millisecond), // picks up writes not made via engine.Write
    realtime.WithSubscriberBuffer(1024),              // per-subscriber queue, then ErrSlowConsumer
    realtime.WithCheckpointInterval(5*time.Second),
    realtime.WithOldRecord(true),                     // old_record on UPDATE
    realtime.WithMaxSubscribers(50_000),              // 503 beyond
    realtime.WithRetention(realtime.Retention{MaxAge: 24 * time.Hour}),
)

engine.Track(ctx, "users", realtime.ExcludeColumns("password_hash")) // never logged
engine.Track(ctx, "events", realtime.TrackOps(realtime.OpInsert))     // append-only table
engine.Track(ctx, "t", realtime.Columns("a", "b"), realtime.EmitNoopUpdates())

engine.Write(ctx, fn)  // write + immediate wake-up
engine.Notify()        // wake after writes made elsewhere
engine.Snapshot(ctx, fn) // consistent read + cursor
engine.Prune(ctx) / engine.PruneUpTo(ctx, id)
```

### Rules

```go
realtime.Owner("user_id")                          // user_id = principal.ID
realtime.Eq("org_id", realtime.Claim("org"))       // claim from the JWT
realtime.In("status", "open", "pending")
realtime.Gte("level", 3)
realtime.IsNull("deleted_at")
realtime.And(realtime.Eq("public", 1), realtime.Not(realtime.IsNull("published_at")))
realtime.Or(realtime.Owner("user_id"), realtime.HasRole("moderator"))
realtime.Exists(`SELECT 1 FROM members WHERE team_id = ? AND user_id = ?`,
    realtime.Col("team_id"), realtime.UserID())
realtime.Func(func(p *realtime.Principal, row realtime.Row) bool {
    return row.Int("priority") > 5 || p.HasRole("oncall")
})
```

### SSE query syntax

```
/realtime?table=messages                       all ops
         &table=rooms:insert,delete            some ops
         &messages.room_id=eq.42               eq neq lt lte gt gte
         &messages.kind=in.(text,image)
         &messages.deleted_at=is.null          is.null is.notnull is.true is.false
         &since=1234                           replay after change 1234
         &snapshot=1                           cache mode: every visible row first

/realtime?connect=1&subs=[...]                 one stream, many subscriptions
POST /realtime {"conn","subscribe","unsubscribe"}   change them while it is open
         &access_token=<jwt>                   or Authorization: Bearer
```

### Reducers

```go
realtime.Reducer(engine, "name", func(rc *realtime.ReducerContext, in Args) error {
    rc.Sender         // *Principal of the caller
    rc.Timestamp      // same for the whole call
    rc.Exec(sql, args...)
    rc.QueryRow(sql, []any{args...}, &dest1, &dest2)
    return realtime.Reject("shown to the client") // 400 + rollback
}, realtime.AllowRoles("member"))                 // or "*"

engine.Call(ctx, principal, "name", json.RawMessage(`{...}`)) // -> TxResult{Tx, ID}
engine.WriteTx(ctx, fn)                                         // Write that reports TxResult
engine.OnClientConnected(fn) / engine.OnClientDisconnected(fn)
mux.Handle("POST /call/{reducer}", engine.CallHandler(auth))
```

### Events

```
event: snapshot    data: {"seq":N,"table":"t","key":["id"],"rows":[...]}   (cache mode)
id: C              (only after a snapshot)
event: ready       data: {"start":N,"snapshot":bool}
id: N              (only on the last change of a transaction)
event: change      data: {"id":N,"table":"t","type":"INSERT|UPDATE|DELETE","record":{},"old_record":{},"ts":ms,"tx":T}
id: N
event: checkpoint  data: {"id":N}
event: reset       data: {"since":S,"pruned_upto":P,"head":H}     (stream ends)
```

### Go client

```go
stream, err := client.Subscribe(ctx, url,
    client.NewQuery().Table("orders", "insert", "update").Where("orders", "status", "in", "paid", "refunded"),
    client.WithTokenFunc(refreshToken), // called on every reconnect
    client.WithLastEventID(savedCursor),
    client.WithRetry(10, time.Second))
defer stream.Close()

for {
    ev, err := stream.NextChange()
    if errors.Is(err, client.ErrReset) { /* reload snapshot, resubscribe */ }
    order, _ := client.Decode[Order](ev)
    save(stream.Cursor())
}
```

### Errors to HTTP status

| Error | Status |
|---|---|
| `ErrUnauthorized` | 401 |
| `ErrForbidden` | 403 |
| `ErrUnknownTable` | 404 |
| `ErrInvalid` | 400 |
| `ErrHistoryGone` | `reset` event (410 via `StatusCode`) |
| `ErrClosed`, `ErrTooManySubscribers` | 503 |

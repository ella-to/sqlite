package realtime_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
	"ella.to/sqlite/realtime/client"
)

// openDB opens a throwaway database for the examples.
func openDB() (*sqlite.Database, func()) {
	dir, _ := os.MkdirTemp("", "realtime-example")
	db, err := sqlite.New(context.Background(), sqlite.WithFile(filepath.Join(dir, "app.db")))
	if err != nil {
		panic(err)
	}
	return db, func() { db.Close(); os.RemoveAll(dir) }
}

// nextChange returns the next event that carries a change. Next also
// returns checkpoints, events that only move the cursor; a consumer that
// renders rows skips them.
func nextChange(ctx context.Context, s *realtime.Subscriber) *realtime.Event {
	for {
		ev, err := s.Next(ctx)
		if err != nil {
			return &realtime.Event{}
		}
		if !ev.IsCheckpoint() {
			return ev
		}
	}
}

func exec(e *realtime.Engine, sql string, args ...any) {
	err := e.Write(context.Background(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, sql, args...)
		if err != nil {
			return err
		}
		_, err = stmt.Step()
		return err
	})
	if err != nil {
		panic(err)
	}
}

// The smallest complete setup: track a table, grant a role access and
// receive its changes in process.
func Example() {
	ctx := context.Background()
	db, done := openDB()
	defer done()

	sqlite.RunScript(ctx, db, `CREATE TABLE todos (id INTEGER PRIMARY KEY, title TEXT, done INTEGER DEFAULT 0)`)

	engine, _ := realtime.New(ctx, db)
	defer engine.Close()
	engine.Track(ctx, "todos")
	engine.AddPolicy("todos", realtime.Policy{Name: "everyone", Roles: []string{"*"}})

	sub, _ := engine.Subscribe(ctx, &realtime.Principal{ID: "u1"}, realtime.Request{
		Tables: []realtime.TableRequest{{Table: "todos"}},
		Since:  -1, // live only
	})
	defer sub.Close()

	exec(engine, `INSERT INTO todos (title) VALUES ('write docs')`)
	exec(engine, `UPDATE todos SET done = 1 WHERE id = 1`)
	exec(engine, `DELETE FROM todos WHERE id = 1`)

	for range 3 {
		ev := nextChange(ctx, sub)
		fmt.Printf("%d %s record=%s old=%s\n", ev.ID, ev.Op, string(ev.Record), string(ev.OldRecord))
	}
	// Output:
	// 1 INSERT record={"id":1,"title":"write docs","done":0} old=
	// 2 UPDATE record={"id":1,"title":"write docs","done":1} old={"id":1,"title":"write docs","done":0}
	// 3 DELETE record= old={"id":1,"title":"write docs","done":1}
}

// Role based access with row and column level security: users see their
// own rows, support sees every row but not the private notes, admins see
// everything (admin inherits support).
func ExampleEngine_AddPolicy() {
	ctx := context.Background()
	db, done := openDB()
	defer done()
	sqlite.RunScript(ctx, db, `CREATE TABLE tickets (id INTEGER PRIMARY KEY, user_id TEXT, subject TEXT, private_note TEXT)`)

	engine, _ := realtime.New(ctx, db)
	defer engine.Close()
	engine.Track(ctx, "tickets")

	engine.AddPolicy("tickets", realtime.Policy{
		Name:  "own tickets",
		Roles: []string{"user"},
		Rule:  realtime.Owner("user_id"),
	})
	engine.AddPolicy("tickets", realtime.Policy{
		Name:    "support desk",
		Roles:   []string{"support"},
		Columns: []string{"user_id", "subject"},
	})
	engine.AddPolicy("tickets", realtime.Policy{Name: "admin", Roles: []string{"admin"}})
	engine.DefineRole("admin", "support")

	subscribe := func(p *realtime.Principal) *realtime.Subscriber {
		s, err := engine.Subscribe(ctx, p, realtime.Request{Tables: []realtime.TableRequest{{Table: "tickets"}}, Since: -1})
		if err != nil {
			panic(err)
		}
		return s
	}
	alice := subscribe(&realtime.Principal{ID: "alice", Roles: []string{"user"}})
	support := subscribe(&realtime.Principal{ID: "sam", Roles: []string{"support"}})
	root := subscribe(&realtime.Principal{ID: "root", Roles: []string{"admin"}})

	exec(engine, `INSERT INTO tickets VALUES (1, 'bob', 'refund', 'angry customer')`)
	exec(engine, `INSERT INTO tickets VALUES (2, 'alice', 'login', 'vip')`)

	ev := nextChange(ctx, alice)
	fmt.Println("alice:  ", string(ev.Record))
	for range 2 {
		ev := nextChange(ctx, support)
		fmt.Println("support:", string(ev.Record))
	}
	ev = nextChange(ctx, root)
	fmt.Println("admin:  ", string(ev.Record))

	// a role without any policy cannot subscribe at all
	_, err := engine.Subscribe(ctx, &realtime.Principal{ID: "x", Roles: []string{"guest"}},
		realtime.Request{Tables: []realtime.TableRequest{{Table: "tickets"}}, Since: -1})
	fmt.Println("guest:  ", err)
	// Output:
	// alice:   {"id":2,"user_id":"alice","subject":"login","private_note":"vip"}
	// support: {"id":1,"user_id":"bob","subject":"refund"}
	// support: {"id":2,"user_id":"alice","subject":"login"}
	// admin:   {"id":1,"user_id":"bob","subject":"refund","private_note":"angry customer"}
	// guest:   realtime: forbidden: no policy grants access to "tickets"
}

// Exists expresses relationship based access, such as chat room membership.
func ExampleExists() {
	ctx := context.Background()
	db, done := openDB()
	defer done()
	sqlite.RunScript(ctx, db, `
		CREATE TABLE room_members (room_id INTEGER, user_id TEXT, PRIMARY KEY (room_id, user_id));
		CREATE TABLE messages (id INTEGER PRIMARY KEY, room_id INTEGER, body TEXT);
		INSERT INTO room_members VALUES (1, 'alice'), (2, 'bob');`)

	engine, _ := realtime.New(ctx, db)
	defer engine.Close()
	engine.Track(ctx, "messages")
	engine.AddPolicy("messages", realtime.Policy{
		Name:  "room members",
		Roles: []string{"user"},
		Rule: realtime.Exists(`SELECT 1 FROM room_members WHERE room_id = ? AND user_id = ?`,
			realtime.Col("room_id"), realtime.UserID()),
	})

	sub, _ := engine.Subscribe(ctx, &realtime.Principal{ID: "alice", Roles: []string{"user"}},
		realtime.Request{Tables: []realtime.TableRequest{{Table: "messages"}}, Since: -1})
	defer sub.Close()

	exec(engine, `INSERT INTO messages (room_id, body) VALUES (2, 'bob only')`)
	exec(engine, `INSERT INTO messages (room_id, body) VALUES (1, 'hello alice')`)

	ev := nextChange(ctx, sub)
	fmt.Println(string(ev.Record))
	// Output:
	// {"id":2,"room_id":1,"body":"hello alice"}
}

// Snapshot gives a client its initial state plus the exact cursor to
// subscribe from, so no change is lost or applied twice.
func ExampleEngine_Snapshot() {
	ctx := context.Background()
	db, done := openDB()
	defer done()
	sqlite.RunScript(ctx, db, `CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`)

	engine, _ := realtime.New(ctx, db)
	defer engine.Close()
	engine.Track(ctx, "items")
	engine.AddPolicy("items", realtime.Policy{Roles: []string{"*"}})

	exec(engine, `INSERT INTO items (name) VALUES ('a'), ('b')`)

	var names []string
	cursor, _ := engine.Snapshot(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, _ := conn.Prepare(ctx, `SELECT name FROM items ORDER BY id`)
		for {
			ok, err := stmt.Step()
			if err != nil || !ok {
				return err
			}
			names = append(names, stmt.ColumnText(0))
		}
	})
	fmt.Println("snapshot:", names, "cursor:", cursor)

	exec(engine, `INSERT INTO items (name) VALUES ('c')`) // happens after the snapshot

	sub, _ := engine.Subscribe(ctx, &realtime.Principal{}, realtime.Request{
		Tables: []realtime.TableRequest{{Table: "items"}},
		Since:  cursor,
	})
	defer sub.Close()
	ev := nextChange(ctx, sub)
	fmt.Println("then:", ev.Op, string(ev.Record))
	// Output:
	// snapshot: [a b] cursor: 2
	// then: INSERT {"id":3,"name":"c"}
}

// Serving devices over SSE, and consuming the stream with the Go client.
// Browsers use EventSource with ?access_token=... instead.
func ExampleEngine_Handler() {
	ctx := context.Background()
	db, done := openDB()
	defer done()
	sqlite.RunScript(ctx, db, `CREATE TABLE scores (id INTEGER PRIMARY KEY, player TEXT, points INTEGER)`)

	engine, _ := realtime.New(ctx, db)
	defer engine.Close()
	engine.Track(ctx, "scores")
	engine.AddPolicy("scores", realtime.Policy{Roles: []string{"player"}})

	secret := []byte("a-very-long-and-random-signing-secret")
	srv := httptest.NewServer(engine.Handler(&realtime.JWT{Secret: secret}))
	defer func() { srv.CloseClientConnections(); srv.Close() }()

	token, _ := realtime.SignJWT(secret, map[string]any{
		"sub": "p1", "roles": []string{"player"}, "exp": time.Now().Add(time.Hour).Unix(),
	})
	stream, err := client.Subscribe(ctx, srv.URL,
		client.NewQuery().Table("scores", "insert").Where("scores", "points", "gte", 100),
		client.WithToken(token))
	if err != nil {
		panic(err)
	}
	defer stream.Close()
	stream.Next() // ready

	exec(engine, `INSERT INTO scores (player, points) VALUES ('ann', 50), ('bob', 120)`)

	type Score struct {
		Player string `json:"player"`
		Points int    `json:"points"`
	}
	ev, _ := stream.NextChange()
	score, _ := client.Decode[Score](ev)
	fmt.Printf("%s: %s scored %d\n", ev.Type, score.Player, score.Points)
	// Output:
	// INSERT: bob scored 120
}

// The SSE URL syntax follows PostgREST / Supabase filters.
func ExampleParseQuery() {
	q, _ := url.ParseQuery("table=messages:insert&messages.room_id=eq.7&messages.kind=in.(text,image)&since=42")
	req, _ := realtime.ParseQuery(q)
	t := req.Tables[0]
	fmt.Println(t.Table, t.Ops, len(t.Where), "filters, since", req.Since)
	// Output:
	// messages INSERT 2 filters, since 42
}

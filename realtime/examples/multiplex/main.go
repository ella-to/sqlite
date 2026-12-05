// Multiplex shows one SSE stream carrying many subscriptions.
//
//	go run ./examples/multiplex
//
// A chat client watches three things: the room it has open, its inbox and
// the people online. With dedicated streams that is three long-lived HTTP
// connections per client (browsers allow ~6 per host over HTTP/1.1, shared
// by all tabs); on one connection it is a single stream, and the room can
// be switched without reopening anything.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
	"ella.to/sqlite/realtime/client"
)

var secret = []byte("multiplex-demo-secret-0123456789ab")

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir, err := os.MkdirTemp("", "multiplex-demo")
	check(err)
	defer os.RemoveAll(dir)
	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(dir, "chat.db")))
	check(err)
	defer db.Close()
	check(sqlite.RunScript(ctx, db, `
		CREATE TABLE messages (id INTEGER PRIMARY KEY, room TEXT, author TEXT, body TEXT);
		CREATE TABLE inbox    (id INTEGER PRIMARY KEY, owner TEXT, text TEXT);
		CREATE TABLE online   (user TEXT PRIMARY KEY) WITHOUT ROWID;
		INSERT INTO messages (room, author, body) VALUES ('general', 'bob', 'hello'), ('random', 'bob', 'cats!');`))

	engine, err := realtime.New(ctx, db, realtime.WithLogger(slog.New(slog.DiscardHandler)))
	check(err)
	defer engine.Close()
	for _, t := range []string{"messages", "inbox", "online"} {
		check(engine.Track(ctx, t))
	}
	check(engine.AddPolicy("messages", realtime.Policy{Roles: []string{"user"}}))
	check(engine.AddPolicy("online", realtime.Policy{Roles: []string{"user"}}))
	check(engine.AddPolicy("inbox", realtime.Policy{Roles: []string{"user"}, Rule: realtime.Owner("owner")}))

	// one per stream, not per subscription
	engine.OnClientConnected(func(rc *realtime.ReducerContext) error {
		return rc.Exec(`INSERT OR IGNORE INTO online VALUES (?)`, rc.Sender.ID)
	})
	engine.OnClientDisconnected(func(rc *realtime.ReducerContext) error {
		return rc.Exec(`DELETE FROM online WHERE user = ?`, rc.Sender.ID)
	})

	// send posts a message and notifies the mentioned user: one transaction
	// that reaches two of the reader's subscriptions
	check(realtime.Reducer(engine, "send", func(rc *realtime.ReducerContext, in struct{ Room, Body, Mention string }) error {
		if err := rc.Exec(`INSERT INTO messages (room, author, body) VALUES (?, ?, ?)`, in.Room, rc.Sender.ID, in.Body); err != nil {
			return err
		}
		if in.Mention == "" {
			return nil
		}
		return rc.Exec(`INSERT INTO inbox (owner, text) VALUES (?, ?)`, in.Mention, rc.Sender.ID+" mentioned you in #"+in.Room)
	}, realtime.AllowRoles("user")))

	// count the streams the server holds open
	var streams atomic.Int64
	auth := &realtime.JWT{Secret: secret}
	mux := http.NewServeMux()
	handler := engine.Handler(auth)
	mux.Handle("/realtime", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			streams.Add(1)
			defer streams.Add(-1)
		}
		handler.ServeHTTP(w, r)
	}))
	mux.Handle("POST /call/{reducer}", engine.CallHandler(auth))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	go http.Serve(ln, mux)
	base := "http://" + ln.Addr().String()

	alice := token("alice")
	stats := func(label string) {
		time.Sleep(50 * time.Millisecond)
		fmt.Printf("   %-36s streams=%d subscriptions=%d\n", label, streams.Load(), engine.Subscribers())
	}

	// 1. dedicated streams: one per cache
	fmt.Println("1. dedicated streams")
	var dedicated []*client.Cache
	for _, q := range []*client.Query{
		client.NewQuery().Table("messages").Where("messages", "room", "eq", "general"),
		client.NewQuery().Table("inbox"),
		client.NewQuery().Table("online"),
	} {
		c, err := client.Open(ctx, base+"/realtime", q, client.WithToken(alice))
		check(err)
		dedicated = append(dedicated, c)
	}
	stats("three caches, three streams:")
	for _, c := range dedicated {
		c.Close()
	}

	// 2. one connection, three subscriptions
	fmt.Println("\n2. one connection")
	conn, err := client.Connect(ctx, base+"/realtime", client.WithToken(alice), client.WithCallURL(base+"/call"))
	check(err)
	defer conn.Close()
	room, err := conn.Open(ctx, "room", client.NewQuery().Table("messages").Where("messages", "room", "eq", "general"))
	check(err)
	var inboxCache, roomCache atomic.Pointer[client.Cache]
	roomCache.Store(room)
	inbox, err := conn.Open(ctx, "inbox", client.NewQuery().Table("inbox"),
		client.OnInsert(func(table string, row json.RawMessage) {
			// the transaction that mentioned us also posted the message: by
			// the time any callback runs, the room cache has it as well
			fmt.Printf("   inbox: %s (room cache already has %d messages)\n", field(row, "text"), roomCache.Load().Len("messages"))
		}))
	check(err)
	inboxCache.Store(inbox)
	online, err := conn.Open(ctx, "online", client.NewQuery().Table("online"))
	check(err)
	stats("three subscriptions, one stream:")
	fmt.Printf("   online: %s\n", strings.Join(column(online.Rows("online"), "user"), ", "))
	fmt.Printf("   #general: %s\n", strings.Join(column(room.Rows("messages"), "body"), ", "))

	// 3. switch rooms: close the subscription, open it again with another
	// filter; the stream stays, nothing else is replayed
	fmt.Println("\n3. switch to #random on the same stream")
	room.Close()
	room, err = conn.Open(ctx, "room", client.NewQuery().Table("messages").Where("messages", "room", "eq", "random"))
	check(err)
	roomCache.Store(room)
	fmt.Printf("   #random: %s\n", strings.Join(column(room.Rows("messages"), "body"), ", "))
	stats("after switching:")

	// 4. one transaction, two subscriptions
	fmt.Println("\n4. bob mentions alice in #random")
	_, err = client.Call(ctx, base+"/call", "send", map[string]string{"Room": "random", "Body": "@alice look", "Mention": "alice"}, client.WithToken(token("bob")))
	check(err)
	time.Sleep(100 * time.Millisecond)
	fmt.Printf("   #random: %s\n", strings.Join(column(room.Rows("messages"), "body"), ", "))

	// 5. read your own writes across every subscription
	fmt.Println("\n5. alice replies")
	res, err := conn.Call(ctx, "send", map[string]string{"Room": "random", "Body": "on it"})
	check(err)
	fmt.Printf("   call returned at change %d; every cache is there: room=%d inbox=%d online=%d\n",
		res.ID, room.Cursor(), inboxCache.Load().Cursor(), online.Cursor())
	fmt.Printf("   #random: %s\n", strings.Join(column(room.Rows("messages"), "body"), ", "))
}

func token(user string) string {
	t, err := realtime.SignJWT(secret, map[string]any{"sub": user, "roles": []string{"user"}})
	check(err)
	return t
}

func field(row json.RawMessage, name string) string {
	var m map[string]any
	json.Unmarshal(row, &m)
	return fmt.Sprint(m[name])
}

func column(rows []json.RawMessage, name string) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = field(r, name)
	}
	return out
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

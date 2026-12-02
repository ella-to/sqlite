// Todos demonstrates the security model end to end over real HTTP/SSE.
//
//	go run ./examples/todos
//
// Four devices connect to the same table and receive different streams:
//
//	alice (user)    only her own todos                       row level security
//	bob   (user)    only his own todos
//	sam   (support) every todo, but not the private notes     column level security
//	root  (admin)   everything; admin inherits support        role hierarchy
//
// When a todo is reassigned from alice to bob, alice receives a DELETE and
// bob an INSERT: the row moved out of one view and into another.
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
	"ella.to/sqlite/realtime/client"
)

var secret = []byte("todos-demo-secret-0123456789abcdef")

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir, err := os.MkdirTemp("", "todos-demo")
	check(err)
	defer os.RemoveAll(dir)

	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(dir, "todos.db")))
	check(err)
	defer db.Close()
	check(sqlite.RunScript(ctx, db, `
		CREATE TABLE todos (
			id           INTEGER PRIMARY KEY,
			owner        TEXT NOT NULL,
			title        TEXT NOT NULL,
			done         INTEGER NOT NULL DEFAULT 0,
			private_note TEXT
		) STRICT;`))

	engine, err := realtime.New(ctx, db)
	check(err)
	defer engine.Close()

	check(engine.Track(ctx, "todos"))
	check(engine.DefineRole("admin", "support"))
	check(engine.AddPolicy("todos", realtime.Policy{
		Name: "users own their todos", Roles: []string{"user"},
		Rule: realtime.Owner("owner"),
	}))
	check(engine.AddPolicy("todos", realtime.Policy{
		Name: "support sees all, minus notes", Roles: []string{"support"},
		Columns: []string{"owner", "title", "done"},
	}))
	check(engine.AddPolicy("todos", realtime.Policy{
		Name: "admins see everything", Roles: []string{"admin"},
	}))

	// serve SSE on a random local port
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	srv := &http.Server{Handler: engine.Handler(&realtime.JWT{Secret: secret})}
	go srv.Serve(ln)
	defer srv.Close()
	url := "http://" + ln.Addr().String()

	devices := []struct{ name, role string }{
		{"alice", "user"}, {"bob", "user"}, {"sam", "support"}, {"root", "admin"},
	}
	var (
		mu  sync.Mutex
		log = map[string][]string{}
		wg  sync.WaitGroup
	)
	const expected = 5 // changes root (who sees everything) will receive
	for _, d := range devices {
		token, err := realtime.SignJWT(secret, map[string]any{"sub": d.name, "roles": []string{d.role}})
		check(err)
		stream, err := client.Subscribe(ctx, url, client.NewQuery().Table("todos"), client.WithToken(token))
		check(err)
		ready, err := stream.Next()
		check(err)
		if ready.Kind != "ready" {
			panic("expected ready event")
		}
		wg.Go(func() {
			defer stream.Close()
			for {
				ev, err := stream.NextChange()
				if err != nil {
					return
				}
				line := fmt.Sprintf("%-6s %s", ev.Type, describe(ev))
				mu.Lock()
				log[d.name] = append(log[d.name], line)
				n := len(log["root"])
				mu.Unlock()
				if d.name == "root" && n == expected {
					cancel() // everyone has received everything by now
					return
				}
			}
		})
	}

	write := func(sql string, args ...any) {
		check(engine.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			stmt, err := conn.Prepare(ctx, sql, args...)
			if err != nil {
				return err
			}
			_, err = stmt.Step()
			return err
		}))
	}

	write(`INSERT INTO todos (owner, title, private_note) VALUES ('alice', 'buy milk', 'lactose free!')`)
	write(`INSERT INTO todos (owner, title) VALUES ('bob', 'fix bike')`)
	write(`UPDATE todos SET done = 1 WHERE title = 'buy milk'`)
	write(`UPDATE todos SET private_note = 'only admins see this change' WHERE title = 'fix bike'`)
	write(`UPDATE todos SET owner = 'bob' WHERE title = 'buy milk'`) // reassignment

	// give the last events a moment to reach every device
	time.Sleep(200 * time.Millisecond)
	wg.Wait()

	for _, d := range devices {
		fmt.Printf("\n%s (%s) received:\n", d.name, d.role)
		for _, line := range log[d.name] {
			fmt.Println("   ", line)
		}
	}
}

func describe(ev *client.Event) string {
	rec := ev.Record
	if rec == nil {
		rec = ev.OldRecord
	}
	s := string(rec)
	if ev.Type == "UPDATE" {
		s = string(ev.OldRecord) + " -> " + string(ev.Record)
	}
	return strings.ReplaceAll(s, `"`, ``)
}

func check(err error) {
	if err != nil && err != context.Canceled {
		log.Fatal(err)
	}
}

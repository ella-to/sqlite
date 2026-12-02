// Sync shows how a device keeps a local replica of a table in sync, surviving
// disconnects and server side pruning.
//
//	go run ./examples/sync
//
// The protocol:
//
//  1. GET /notes returns the rows and the change cursor of that snapshot.
//  2. Subscribe with since=cursor: changes after the snapshot stream in.
//  3. Persist the stream cursor. After going offline, reconnect with it
//     (WithLastEventID / the browser's Last-Event-ID): missed changes are
//     replayed from the change log, nothing is lost or applied twice.
//  4. If the server pruned the log past the cursor, the stream reports a
//     reset: go back to step 1.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
	"ella.to/sqlite/realtime/client"
)

type Note struct {
	ID   int64  `json:"id"`
	Text string `json:"text"`
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "sync-demo")
	check(err)
	defer os.RemoveAll(dir)

	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(dir, "notes.db")))
	check(err)
	defer db.Close()
	check(sqlite.RunScript(ctx, db, `CREATE TABLE notes (id INTEGER PRIMARY KEY, text TEXT NOT NULL)`))

	engine, err := realtime.New(ctx, db)
	check(err)
	defer engine.Close()
	check(engine.Track(ctx, "notes"))
	check(engine.AddPolicy("notes", realtime.Policy{Roles: []string{"*"}}))

	mux := http.NewServeMux()
	mux.Handle("GET /realtime", engine.Handler(realtime.AuthFunc(func(*http.Request) (*realtime.Principal, error) {
		return &realtime.Principal{ID: "device"}, nil
	})))
	mux.HandleFunc("GET /notes", func(w http.ResponseWriter, r *http.Request) {
		notes := []Note{}
		cursor, err := engine.Snapshot(r.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
			stmt, err := conn.Prepare(ctx, `SELECT id, text FROM notes ORDER BY id`)
			if err != nil {
				return err
			}
			for {
				ok, err := stmt.Step()
				if err != nil || !ok {
					return err
				}
				notes = append(notes, Note{stmt.ColumnInt64(0), stmt.ColumnText(1)})
			}
		})
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"cursor": cursor, "notes": notes})
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	defer srv.Close()
	base := "http://" + ln.Addr().String()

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

	write(`INSERT INTO notes (text) VALUES ('first')`)
	write(`INSERT INTO notes (text) VALUES ('second')`)

	dev := &device{base: base, replica: map[int64]Note{}}
	dev.snapshot()
	fmt.Printf("1. snapshot      cursor=%d replica=%v\n", dev.cursor, dev.texts())

	dev.connect(ctx)
	write(`UPDATE notes SET text = 'second (edited)' WHERE id = 2`)
	dev.apply(1)
	fmt.Printf("2. live update   cursor=%d replica=%v\n", dev.cursor, dev.texts())

	dev.disconnect()
	write(`INSERT INTO notes (text) VALUES ('written while offline')`)
	write(`DELETE FROM notes WHERE id = 1`)
	fmt.Printf("3. offline       cursor=%d (2 changes missed)\n", dev.cursor)

	dev.connect(ctx) // resumes from the persisted cursor
	dev.apply(2)
	fmt.Printf("4. reconnected   cursor=%d replica=%v\n", dev.cursor, dev.texts())

	dev.disconnect()
	write(`INSERT INTO notes (text) VALUES ('a')`)
	write(`INSERT INTO notes (text) VALUES ('b')`)
	write(`INSERT INTO notes (text) VALUES ('c')`)
	for engine.Head() < 8 {
		engine.Notify()
		time.Sleep(time.Millisecond)
	}
	n, err := engine.PruneUpTo(ctx, engine.Head())
	check(err)
	fmt.Printf("5. server pruned %d changes while the device was offline\n", n)

	dev.connect(ctx)
	_, err = dev.stream.Next()
	if reset, ok := errors.AsType[*client.ResetError](err); ok {
		fmt.Printf("6. reset         cursor %d is gone (pruned up to %d): reloading\n", reset.Since, reset.PrunedUpTo)
		dev.snapshot()
		dev.connect(ctx)
	}
	write(`INSERT INTO notes (text) VALUES ('back in sync')`)
	dev.apply(1)
	fmt.Printf("7. in sync       cursor=%d replica=%v\n", dev.cursor, dev.texts())
	dev.disconnect()
}

// device is a client holding a local replica and a persisted cursor.
type device struct {
	base    string
	replica map[int64]Note
	cursor  int64
	stream  *client.Stream
}

func (d *device) snapshot() {
	resp, err := http.Get(d.base + "/notes")
	check(err)
	defer resp.Body.Close()
	var snap struct {
		Cursor int64  `json:"cursor"`
		Notes  []Note `json:"notes"`
	}
	check(json.NewDecoder(resp.Body).Decode(&snap))
	clear(d.replica)
	for _, n := range snap.Notes {
		d.replica[n.ID] = n
	}
	d.cursor = snap.Cursor
}

func (d *device) connect(ctx context.Context) {
	var err error
	d.stream, err = client.Subscribe(ctx, d.base+"/realtime", client.NewQuery().Table("notes"), client.WithLastEventID(d.cursor))
	check(err)
}

func (d *device) disconnect() { d.stream.Close() }

// apply consumes n changes into the replica.
func (d *device) apply(n int) {
	for n > 0 {
		ev, err := d.stream.Next()
		check(err)
		d.cursor = d.stream.Cursor() // persist this in real apps
		if ev.Kind != "change" {
			continue
		}
		note, err := client.Decode[Note](ev)
		check(err)
		if ev.Type == "DELETE" {
			delete(d.replica, note.ID)
		} else {
			d.replica[note.ID] = note
		}
		n--
	}
}

func (d *device) texts() []string {
	ids := make([]int64, 0, len(d.replica))
	for id := range d.replica {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = d.replica[id].Text
	}
	return out
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

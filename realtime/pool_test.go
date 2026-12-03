package realtime

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"ella.to/sqlite"
)

// The engine must never wait for a pooled connection while it holds another
// one or a lock that request handlers need: with many concurrent clients the
// pool is routinely exhausted, and such a wait turns a busy server into a
// hung one.

func newPoolDB(t *testing.T, size int) *sqlite.Database {
	t.Helper()
	db, err := sqlite.New(t.Context(),
		sqlite.WithFile(filepath.Join(t.TempDir(), "pool.db")),
		sqlite.WithPoolSize(size),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func setupMembership(t *testing.T, e *Engine) {
	t.Helper()
	mustScript(t, e.DB(), `
		CREATE TABLE members (room INTEGER, user TEXT, PRIMARY KEY (room, user)) WITHOUT ROWID;
		CREATE TABLE msgs (id INTEGER PRIMARY KEY, room INTEGER, body TEXT);
		INSERT INTO members VALUES (1, 'alice');
		INSERT INTO msgs (room, body) VALUES (1, 'a'), (1, 'b'), (2, 'hidden');
	`)
	mustTrack(t, e, "msgs")
	mustPolicy(t, e, "msgs", Policy{Roles: []string{"user"},
		Rule: Exists(`SELECT 1 FROM members WHERE room = ? AND user = ?`, Col("room"), UserID())})
}

// TestSnapshotUsesOneConnection: a snapshot used to hold a read connection
// and take a second one for its Exists checks. With every connection held by
// a snapshot waiting for another, nothing ever finished.
func TestSnapshotUsesOneConnection(t *testing.T) {
	e := newEngine(t, newPoolDB(t, 1))
	setupMembership(t, e)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	alice := &Principal{ID: "alice", Roles: []string{"user"}}
	sub, err := e.Subscribe(ctx, alice, Request{Since: -1, Snapshot: true, Tables: []TableRequest{{Table: "msgs"}}})
	if err != nil {
		t.Fatalf("snapshot on a one-connection pool: %v", err)
	}
	defer sub.Close()
	if n := len(sub.Snapshot().Tables[0].Rows); n != 2 {
		t.Fatalf("snapshot has %d rows, want alice's 2", n)
	}
}

// TestReplayUsesOneConnection: replaying history with an Exists rule on a
// one-connection pool.
func TestReplayUsesOneConnection(t *testing.T) {
	e := newEngine(t, newPoolDB(t, 1))
	setupMembership(t, e)
	mustExec(t, e, `INSERT INTO msgs (room, body) VALUES (1, 'c'), (2, 'hidden too')`)

	alice := &Principal{ID: "alice", Roles: []string{"user"}}
	sub := mustSubscribe(t, e, alice, Request{Since: 0, Tables: []TableRequest{{Table: "msgs"}}})
	if ev := nextEvent(t, sub); decode(t, ev.Record)["body"] != "c" {
		t.Fatalf("replayed %s, want c", ev.Record)
	}
}

// TestBusyPoolDoesNotFreezeTheEngine: the dispatcher used to wait for a
// pooled connection while holding the lock that Subscribe, reducer calls and
// Subscriber.Close need. Once the pool was busy, every new SSE client and
// every reducer call hung behind it, and events stopped flowing.
func TestBusyPoolDoesNotFreezeTheEngine(t *testing.T) {
	const size = 3
	db := newPoolDB(t, size)
	e := newEngine(t, db)
	setupMembership(t, e)
	if err := Reducer(e, "post", func(rc *ReducerContext, in struct{ Body string }) error {
		return rc.Exec(`INSERT INTO msgs (room, body) VALUES (1, ?)`, in.Body)
	}, AllowRoles("user")); err != nil {
		t.Fatal(err)
	}

	alice := &Principal{ID: "alice", Roles: []string{"user"}}
	before := mustSubscribe(t, e, alice, live("msgs"))

	// every read connection is taken, e.g. by slow request handlers
	var held []*sqlite.Conn
	for range size {
		c, err := db.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	release := func() {
		for _, c := range held {
			c.Done()
		}
		held = nil
	}
	defer release()

	// a write wakes the dispatcher while the pool is empty
	mustExec(t, e, `INSERT INTO msgs (room, body) VALUES (1, 'while busy')`)
	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	// events keep flowing to existing subscribers
	ev, err := nextOrErr(ctx, before)
	if err != nil {
		t.Fatalf("event while the pool is busy: %v", err)
	}
	if decode(t, ev.Record)["body"] != "while busy" {
		t.Fatalf("got %s", ev.Record)
	}

	// new live subscribers get in
	after, err := e.Subscribe(ctx, alice, live("msgs"))
	if err != nil {
		t.Fatalf("subscribe while the pool is busy: %v", err)
	}
	defer after.Close()

	// reducer calls complete; they need the writer, not the read pool
	if _, err := e.Call(ctx, alice, "post", []byte(`{"Body":"call"}`)); err != nil {
		t.Fatalf("reducer call while the pool is busy: %v", err)
	}
	ev, err = nextOrErr(ctx, after)
	if err != nil {
		t.Fatalf("event of the call while the pool is busy: %v", err)
	}
	if decode(t, ev.Record)["body"] != "call" {
		t.Fatalf("got %s", ev.Record)
	}

	before.Close() // takes the dispatcher's lock as well
}

func nextOrErr(ctx context.Context, s *Subscriber) (*Event, error) {
	for {
		ev, err := s.Next(ctx)
		if err != nil || !ev.IsCheckpoint() {
			return ev, err
		}
	}
}

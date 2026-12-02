package realtime

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"ella.to/sqlite"
)

// newDB opens a fresh file database (WAL needs a real file).
func newDB(t testing.TB) *sqlite.Database {
	t.Helper()
	db, err := sqlite.New(t.Context(),
		sqlite.WithFile(filepath.Join(t.TempDir(), "test.db")),
		sqlite.WithPoolSize(8),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// newEngine creates an engine with test friendly defaults.
func newEngine(t testing.TB, db *sqlite.Database, opts ...Option) *Engine {
	t.Helper()
	if db == nil {
		db = newDB(t)
	}
	e, err := New(t.Context(), db, append([]Option{WithPollInterval(20 * time.Millisecond), WithLogger(slog.New(slog.DiscardHandler))}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func mustScript(t testing.TB, db *sqlite.Database, sql string) {
	t.Helper()
	if err := sqlite.RunScript(t.Context(), db, sql); err != nil {
		t.Fatal(err)
	}
}

// mustExec runs one statement through Engine.Write.
func mustExec(t testing.TB, e *Engine, sql string, args ...any) {
	t.Helper()
	if err := execSQL(t.Context(), e, sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func execSQL(ctx context.Context, e *Engine, sql string, args ...any) error {
	return e.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, sql, args...)
		if err != nil {
			return err
		}
		_, err = stmt.Step()
		return err
	})
}

func mustTrack(t testing.TB, e *Engine, table string, opts ...TrackOption) {
	t.Helper()
	if err := e.Track(t.Context(), table, opts...); err != nil {
		t.Fatal(err)
	}
}

func mustPolicy(t testing.TB, e *Engine, table string, p Policy) {
	t.Helper()
	if err := e.AddPolicy(table, p); err != nil {
		t.Fatal(err)
	}
}

func mustSubscribe(t testing.TB, e *Engine, p *Principal, req Request) *Subscriber {
	t.Helper()
	s, err := e.Subscribe(t.Context(), p, req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func live(tables ...string) Request {
	req := Request{Since: -1}
	for _, tb := range tables {
		req.Tables = append(req.Tables, TableRequest{Table: tb})
	}
	return req
}

// nextEvent returns the next non-checkpoint event or fails after a timeout.
func nextEvent(t testing.TB, s *Subscriber) *Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for {
		ev, err := s.Next(ctx)
		if err != nil {
			t.Fatalf("waiting for event: %v", err)
		}
		if !ev.IsCheckpoint() {
			return ev
		}
	}
}

// expectNoEvent fails if a non-checkpoint event arrives within d.
func expectNoEvent(t testing.TB, s *Subscriber, d time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	for {
		ev, err := s.Next(ctx)
		if err != nil {
			return
		}
		if !ev.IsCheckpoint() {
			t.Fatalf("unexpected event: %s %s", ev.Op, ev.Data)
		}
	}
}

func decode(t testing.TB, raw json.RawMessage) map[string]any {
	t.Helper()
	if raw == nil {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	return m
}

var admin = &Principal{ID: "root", Roles: []string{"admin"}}

func parseRaw(raw string) (url.Values, error) { return url.ParseQuery(raw) }

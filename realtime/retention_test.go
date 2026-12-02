package realtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"ella.to/sqlite"
)

func logSize(t *testing.T, e *Engine) (count, minID int64) {
	t.Helper()
	err := e.DB().Read(t.Context(), func(ctx context.Context, conn *sqlite.Conn) (err error) {
		if count, err = readInt(ctx, conn, `SELECT count(*) FROM _realtime_changes`); err != nil {
			return err
		}
		minID, err = readInt(ctx, conn, `SELECT coalesce(min(id), 0) FROM _realtime_changes`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return count, minID
}

func bulkInsert(t *testing.T, e *Engine, n int) {
	t.Helper()
	err := e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		for range n {
			stmt, err := conn.Prepare(ctx, `INSERT INTO t (owner) VALUES ('x')`)
			if err != nil {
				return err
			}
			if _, err := stmt.Step(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPruneByRows(t *testing.T) {
	e := counterEngine(t, WithRetention(Retention{MaxRows: 10, Interval: time.Hour}))
	bulkInsert(t, e, 25)
	waitHead(t, e, 25)
	n, err := e.Prune(t.Context())
	if err != nil || n != 15 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	if count, minID := logSize(t, e); count != 10 || minID != 16 {
		t.Fatalf("count=%d min=%d", count, minID)
	}
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
	waitHead(t, e, 26)
}

func TestPruneNeverReusesIDs(t *testing.T) {
	e := counterEngine(t)
	bulkInsert(t, e, 5)
	waitHead(t, e, 5)
	if n, err := e.PruneUpTo(t.Context(), 1000); err != nil || n != 4 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	// had the log been emptied, SQLite would hand out id 1 again and every
	// client cursor would point at the wrong change
	s := mustSubscribe(t, e, admin, live("t"))
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
	if ev := nextEvent(t, s); ev.ID != 6 {
		t.Fatalf("id = %d, want 6", ev.ID)
	}
}

func TestPruneByAge(t *testing.T) {
	e := counterEngine(t, WithRetention(Retention{MaxAge: time.Hour, Interval: time.Hour}))
	bulkInsert(t, e, 5)
	// age the first three changes
	err := e.DB().Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(`UPDATE _realtime_changes SET ts = ts - 7200000 WHERE id <= 3`)
	})
	if err != nil {
		t.Fatal(err)
	}
	waitHead(t, e, 5)
	if n, err := e.Prune(t.Context()); err != nil || n != 3 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	// everything too old
	err = e.DB().Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(`UPDATE _realtime_changes SET ts = ts - 7200000`)
	})
	if err != nil {
		t.Fatal(err)
	}
	// the newest change always survives: it anchors the id sequence
	if n, err := e.Prune(t.Context()); err != nil || n != 1 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	if count, minID := logSize(t, e); count != 1 || minID != 5 {
		t.Fatalf("count = %d min = %d", count, minID)
	}
}

func TestPruneLargeBacklogInChunks(t *testing.T) {
	e := counterEngine(t)
	bulkInsert(t, e, pruneChunk*2+10)
	waitHead(t, e, pruneChunk*2+10)
	n, err := e.PruneUpTo(t.Context(), pruneChunk*2+5)
	if err != nil || n != pruneChunk*2+5 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	if count, minID := logSize(t, e); count != 5 || minID != pruneChunk*2+6 {
		t.Fatalf("count=%d min=%d", count, minID)
	}
}

func TestPruneNeverOutrunsTheDispatcher(t *testing.T) {
	e := counterEngine(t, WithPollInterval(0))
	s := mustSubscribe(t, e, admin, live("t"))
	// written behind the dispatcher's back and not yet delivered
	err := e.DB().Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(`INSERT INTO t (owner) VALUES ('x'), ('y');`)
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := e.PruneUpTo(t.Context(), 100); err != nil || n != 0 {
		t.Fatalf("pruned %d undelivered changes, %v", n, err)
	}
	e.Notify()
	nextEvent(t, s)
	nextEvent(t, s)
}

func TestPruneLoopRunsInBackground(t *testing.T) {
	e := counterEngine(t, WithRetention(Retention{MaxRows: 1, Interval: 10 * time.Millisecond}))
	bulkInsert(t, e, 5)
	waitHead(t, e, 5)
	deadline := time.Now().Add(3 * time.Second)
	for {
		if count, _ := logSize(t, e); count == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("background pruning did not run")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOptionValidation(t *testing.T) {
	db := newDB(t)
	for name, opt := range map[string]Option{
		"poll":       WithPollInterval(-1),
		"batch":      WithBatchSize(0),
		"buffer":     WithSubscriberBuffer(0),
		"checkpoint": WithCheckpointInterval(-1),
		"retention":  WithRetention(Retention{MaxAge: -1}),
	} {
		if _, err := New(t.Context(), db, opt); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

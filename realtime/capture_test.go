package realtime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"ella.to/sqlite"
)

// trackedEngine sets up an engine with one table, tracked and fully readable
// by "admin", plus a live admin subscription.
func trackedEngine(t *testing.T, ddl, table string, opts ...TrackOption) (*Engine, *Subscriber) {
	t.Helper()
	e := newEngine(t, nil)
	mustScript(t, e.DB(), ddl)
	mustTrack(t, e, table, opts...)
	mustPolicy(t, e, table, Policy{Name: "admin", Roles: []string{"admin"}})
	return e, mustSubscribe(t, e, admin, live(table))
}

func TestCaptureInsertUpdateDelete(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, score REAL, active INTEGER)`, "users")

	mustExec(t, e, `INSERT INTO users (id, name, score, active) VALUES (1, 'ann', 1.5, 1)`)
	ev := nextEvent(t, s)
	if ev.Op != OpInsert || ev.Table != "users" || ev.OldRecord != nil {
		t.Fatalf("insert event: %+v", ev)
	}
	if got := string(ev.Record); got != `{"id":1,"name":"ann","score":1.5,"active":1}` {
		t.Fatalf("record = %s", got)
	}

	mustExec(t, e, `UPDATE users SET name = 'bob' WHERE id = 1`)
	ev = nextEvent(t, s)
	if ev.Op != OpUpdate {
		t.Fatalf("op = %s", ev.Op)
	}
	if decode(t, ev.Record)["name"] != "bob" || decode(t, ev.OldRecord)["name"] != "ann" {
		t.Fatalf("update images: %s / %s", ev.Record, ev.OldRecord)
	}

	mustExec(t, e, `DELETE FROM users WHERE id = 1`)
	ev = nextEvent(t, s)
	if ev.Op != OpDelete || ev.Record != nil || decode(t, ev.OldRecord)["name"] != "bob" {
		t.Fatalf("delete event: %+v %s", ev, ev.Data)
	}
	if ev.Time().Before(time.Now().Add(-time.Minute)) {
		t.Fatalf("timestamp looks wrong: %v", ev.Time())
	}
}

func TestCaptureIDsAreMonotonic(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, "t")
	for i := range 50 {
		mustExec(t, e, `INSERT INTO t (v) VALUES (?)`, i)
	}
	var last int64
	for range 50 {
		ev := nextEvent(t, s)
		if ev.ID <= last {
			t.Fatalf("ids not increasing: %d after %d", ev.ID, last)
		}
		last = ev.ID
	}
}

func TestCaptureNullsBlobsAndUnicode(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT, data BLOB, any_col)`, "t")
	mustExec(t, e, `INSERT INTO t (id, note, data, any_col) VALUES (1, NULL, ?, ?)`, []byte{0xde, 0xad}, "héllo \"quoted\" 🌍")
	ev := nextEvent(t, s)
	rec := decode(t, ev.Record)
	if rec["note"] != nil {
		t.Fatalf("note should be null: %v", rec["note"])
	}
	if rec["data"] != "DEAD" {
		t.Fatalf("blob should be hex encoded, got %v", rec["data"])
	}
	if rec["any_col"] != "héllo \"quoted\" 🌍" {
		t.Fatalf("unicode text mangled: %v", rec["any_col"])
	}

	// a blob in a column declared TEXT must not break the write
	mustExec(t, e, `UPDATE t SET note = ? WHERE id = 1`, []byte{1})
	ev = nextEvent(t, s)
	if decode(t, ev.Record)["note"] != "01" {
		t.Fatalf("blob in text column: %s", ev.Record)
	}
}

func TestCaptureStrictTable(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, b BLOB) STRICT`, "t")
	mustExec(t, e, `INSERT INTO t VALUES (1, 'x', x'ff')`)
	if got := string(nextEvent(t, s).Record); got != `{"id":1,"name":"x","b":"FF"}` {
		t.Fatalf("record = %s", got)
	}
}

func TestCaptureCompositeKeyWithoutRowid(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE members (room_id INTEGER, user_id TEXT, role TEXT, PRIMARY KEY (room_id, user_id)) WITHOUT ROWID`,
		"members", ExcludeColumns("role"))
	mustExec(t, e, `INSERT INTO members VALUES (1, 'u1', 'owner')`)
	if got := string(nextEvent(t, s).Record); got != `{"room_id":1,"user_id":"u1"}` {
		t.Fatalf("record = %s", got)
	}
	e.mu.RLock()
	pk := e.tables["members"].pk
	e.mu.RUnlock()
	if strings.Join(pk, ",") != "room_id,user_id" {
		t.Fatalf("pk = %v", pk)
	}
}

func TestCaptureTableWithoutPrimaryKeyExposesRowid(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE logs (line TEXT)`, "logs")
	mustExec(t, e, `INSERT INTO logs VALUES ('a')`)
	if got := string(nextEvent(t, s).Record); got != `{"line":"a","rowid":1}` {
		t.Fatalf("record = %s", got)
	}
	mustExec(t, e, `DELETE FROM logs`)
	if got := string(nextEvent(t, s).OldRecord); got != `{"line":"a","rowid":1}` {
		t.Fatalf("old record = %s", got)
	}
}

func TestCaptureColumnSelection(t *testing.T) {
	ddl := `CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT, password_hash TEXT, last_login INTEGER)`

	t.Run("exclude", func(t *testing.T) {
		e, s := trackedEngine(t, ddl, "accounts", ExcludeColumns("password_hash"))
		mustExec(t, e, `INSERT INTO accounts VALUES (1, 'a@x', 'secret', 0)`)
		if got := string(nextEvent(t, s).Record); got != `{"id":1,"email":"a@x","last_login":0}` {
			t.Fatalf("record = %s", got)
		}
		// changing only an excluded column produces no event at all
		mustExec(t, e, `UPDATE accounts SET password_hash = 'other'`)
		expectNoEvent(t, s, 150*time.Millisecond)
	})

	t.Run("include", func(t *testing.T) {
		e, s := trackedEngine(t, ddl, "accounts", Columns("email"))
		mustExec(t, e, `INSERT INTO accounts VALUES (1, 'a@x', 'secret', 0)`)
		// the primary key is always included
		if got := string(nextEvent(t, s).Record); got != `{"id":1,"email":"a@x"}` {
			t.Fatalf("record = %s", got)
		}
	})

	t.Run("excluding the primary key fails", func(t *testing.T) {
		e := newEngine(t, nil)
		mustScript(t, e.DB(), ddl)
		if err := e.Track(t.Context(), "accounts", ExcludeColumns("id")); !errors.Is(err, ErrInvalid) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("unknown column fails", func(t *testing.T) {
		e := newEngine(t, nil)
		mustScript(t, e.DB(), ddl)
		if err := e.Track(t.Context(), "accounts", Columns("nope")); !errors.Is(err, ErrInvalid) {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestCaptureNoopUpdates(t *testing.T) {
	ddl := `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`

	e, s := trackedEngine(t, ddl, "t")
	mustExec(t, e, `INSERT INTO t VALUES (1, 'a')`)
	nextEvent(t, s)
	mustExec(t, e, `UPDATE t SET v = 'a'`)
	expectNoEvent(t, s, 150*time.Millisecond)

	e, s = trackedEngine(t, ddl, "t", EmitNoopUpdates())
	mustExec(t, e, `INSERT INTO t VALUES (1, 'a')`)
	nextEvent(t, s)
	mustExec(t, e, `UPDATE t SET v = 'a'`)
	if ev := nextEvent(t, s); ev.Op != OpUpdate {
		t.Fatalf("expected the no-op update, got %s", ev.Op)
	}
}

func TestCaptureTrackOps(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`, "t", TrackOps(OpInsert|OpDelete))
	mustExec(t, e, `INSERT INTO t VALUES (1, 'a')`)
	mustExec(t, e, `UPDATE t SET v = 'b'`)
	mustExec(t, e, `DELETE FROM t`)
	if ev := nextEvent(t, s); ev.Op != OpInsert {
		t.Fatalf("got %s", ev.Op)
	}
	if ev := nextEvent(t, s); ev.Op != OpDelete {
		t.Fatalf("update should not be captured, got %s", ev.Op)
	}
}

func TestCaptureRollbackProducesNoEvent(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`, "t")
	boom := errors.New("boom")
	err := e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `INSERT INTO t (v) VALUES ('ghost')`)
		if err != nil {
			return err
		}
		if _, err := stmt.Step(); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	mustExec(t, e, `INSERT INTO t (v) VALUES ('real')`)
	ev := nextEvent(t, s)
	if decode(t, ev.Record)["v"] != "real" {
		t.Fatalf("rolled back row leaked: %s", ev.Data)
	}
}

func TestCaptureMultiRowStatementAndTransaction(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, "t")
	err := e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(`
			INSERT INTO t (v) VALUES (1), (2), (3);
			UPDATE t SET v = v * 10;
			DELETE FROM t WHERE v = 20;`)
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []Op{OpInsert, OpInsert, OpInsert, OpUpdate, OpUpdate, OpUpdate, OpDelete}
	for i, op := range want {
		if ev := nextEvent(t, s); ev.Op != op {
			t.Fatalf("event %d: got %s want %s", i, ev.Op, op)
		}
	}
}

func TestCaptureWideTable(t *testing.T) {
	const n = 150 // more than maxJSONPairs, several json_insert chunks
	cols := make([]string, n)
	for i := range cols {
		cols[i] = fmt.Sprintf("c%d INTEGER", i)
	}
	e, s := trackedEngine(t, `CREATE TABLE wide (id INTEGER PRIMARY KEY, `+strings.Join(cols, ", ")+`)`, "wide")
	mustExec(t, e, `INSERT INTO wide (id, c0, c75, c149) VALUES (1, 0, 75, NULL)`)
	rec := decode(t, nextEvent(t, s).Record)
	if len(rec) != n+1 {
		t.Fatalf("got %d columns, want %d", len(rec), n+1)
	}
	if rec["c75"] != float64(75) {
		t.Fatalf("c75 = %v", rec["c75"])
	}
	if v, ok := rec["c149"]; !ok || v != nil {
		t.Fatalf("NULL column dropped or wrong: %v %v", v, ok)
	}
}

func TestCaptureOddColumnNames(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, "first name" TEXT, "it's" TEXT, "a""b" TEXT)`, "t")
	mustExec(t, e, `INSERT INTO t VALUES (1, 'x', 'y', 'z')`)
	rec := decode(t, nextEvent(t, s).Record)
	if rec["first name"] != "x" || rec["it's"] != "y" || rec[`a"b`] != "z" {
		t.Fatalf("record = %v", rec)
	}
}

func TestCaptureRetrackAfterSchemaChange(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)`, "t")
	mustScript(t, e.DB(), `ALTER TABLE t ADD COLUMN b TEXT`)
	mustTrack(t, e, "t") // refresh the triggers
	mustExec(t, e, `INSERT INTO t VALUES (1, 'x', 'y')`)
	if got := string(nextEvent(t, s).Record); got != `{"id":1,"a":"x","b":"y"}` {
		t.Fatalf("record = %s", got)
	}
}

func TestCaptureExternalWriterIsPolled(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`, "t")
	// a write that bypasses Engine.Write: only polling can see it
	err := e.DB().Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(`INSERT INTO t (v) VALUES ('external')`)
	})
	if err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, s); decode(t, ev.Record)["v"] != "external" {
		t.Fatalf("got %s", ev.Data)
	}
}

func TestCaptureNotifyWithoutPolling(t *testing.T) {
	e := newEngine(t, nil, WithPollInterval(0))
	mustScript(t, e.DB(), `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	mustTrack(t, e, "t")
	mustPolicy(t, e, "t", Policy{Roles: []string{"admin"}})
	s := mustSubscribe(t, e, admin, live("t"))

	mustScript(t, e.DB(), `INSERT INTO t DEFAULT VALUES`)
	expectNoEvent(t, s, 100*time.Millisecond) // polling is off
	e.Notify()
	nextEvent(t, s)
}

func TestUntrack(t *testing.T) {
	e, s := trackedEngine(t, `CREATE TABLE t (id INTEGER PRIMARY KEY)`, "t")
	if err := e.Untrack(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	mustExec(t, e, `INSERT INTO t DEFAULT VALUES`)
	expectNoEvent(t, s, 100*time.Millisecond)

	var n int64
	err := e.DB().Read(t.Context(), func(ctx context.Context, conn *sqlite.Conn) (err error) {
		n, err = readInt(ctx, conn, `SELECT count(*) FROM sqlite_master WHERE type = 'trigger'`)
		return err
	})
	if err != nil || n != 0 {
		t.Fatalf("triggers left: %d (%v)", n, err)
	}
	if _, err := e.Subscribe(t.Context(), admin, live("t")); !errors.Is(err, ErrUnknownTable) {
		t.Fatalf("err = %v", err)
	}
	if len(e.Tables()) != 0 {
		t.Fatalf("tables = %v", e.Tables())
	}
}

func TestTrackValidation(t *testing.T) {
	e := newEngine(t, nil)
	for _, name := range []string{"", "1abc", "a-b", "a b", `x";DROP TABLE y;--`, "sqlite_master", "_realtime_changes"} {
		if err := e.Track(t.Context(), name); !errors.Is(err, ErrInvalid) {
			t.Errorf("Track(%q) err = %v", name, err)
		}
	}
	if err := e.Track(t.Context(), "missing"); !errors.Is(err, ErrInvalid) {
		t.Errorf("missing table err = %v", err)
	}
	mustScript(t, e.DB(), `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	if err := e.Track(t.Context(), "t", TrackOps(0)); err == nil {
		t.Error("tracking no operations should fail")
	}
	if err := e.Track(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	if err := e.Track(t.Context(), "t"); err != nil {
		t.Fatalf("Track must be idempotent: %v", err)
	}
}

func TestEngineRestartKeepsCursor(t *testing.T) {
	db := newDB(t)
	mustScript(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)

	e1, err := New(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	mustTrack(t, e1, "t")
	mustExec(t, e1, `INSERT INTO t DEFAULT VALUES`)
	mustExec(t, e1, `INSERT INTO t DEFAULT VALUES`)
	e1.Close()

	e2 := newEngine(t, db)
	if e2.Head() != 2 {
		t.Fatalf("head after restart = %d, want 2", e2.Head())
	}
	mustTrack(t, e2, "t")
	mustPolicy(t, e2, "t", Policy{Roles: []string{"admin"}})
	// a client that saw change 1 before the restart gets change 2 replayed
	s := mustSubscribe(t, e2, admin, Request{Tables: []TableRequest{{Table: "t"}}, Since: 1})
	if ev := nextEvent(t, s); ev.ID != 2 {
		t.Fatalf("replayed id = %d", ev.ID)
	}
}

func TestRetrackKeepsLiveSubscriptionsConsistent(t *testing.T) {
	e := newEngine(t, nil)
	mustScript(t, e.DB(), `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)`)
	mustTrack(t, e, "t")
	mustPolicy(t, e, "t", Policy{Roles: []string{"user"}, Columns: []string{"b"}})
	s := mustSubscribe(t, e, &Principal{ID: "u", Roles: []string{"user"}}, live("t"))

	// re-tracking without column a shifts b's position in the layout; the
	// live subscription must still project b, and only b
	mustTrack(t, e, "t", ExcludeColumns("a"))
	mustExec(t, e, `INSERT INTO t VALUES (1, 'hidden', 'shown')`)
	if got := string(nextEvent(t, s).Record); got != `{"id":1,"b":"shown"}` {
		t.Fatalf("record = %s", got)
	}
	// and new subscriptions use the new layout
	s2 := mustSubscribe(t, e, &Principal{ID: "u", Roles: []string{"user"}}, live("t"))
	mustExec(t, e, `INSERT INTO t VALUES (2, 'hidden', 'shown')`)
	if got := string(nextEvent(t, s2).Record); got != `{"id":2,"b":"shown"}` {
		t.Fatalf("record = %s", got)
	}
}

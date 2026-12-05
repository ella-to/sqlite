package realtime

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"ella.to/sqlite"
)

func nextUpdate(t *testing.T, s *Subscriber) *TxUpdate {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for {
		u, err := s.NextTx(ctx)
		if err != nil {
			t.Fatalf("waiting for update: %v", err)
		}
		if !u.IsCheckpoint() {
			return u
		}
	}
}

func txEngine(t *testing.T, opts ...Option) *Engine {
	t.Helper()
	e := newEngine(t, nil, opts...)
	mustScript(t, e.DB(), `
		CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner TEXT, balance INTEGER);
		CREATE TABLE transfers (id INTEGER PRIMARY KEY, owner TEXT, src INTEGER, dst INTEGER, amount INTEGER);`)
	for _, tb := range []string{"accounts", "transfers"} {
		mustTrack(t, e, tb)
		mustPolicy(t, e, tb, Policy{Name: "admin", Roles: []string{"admin"}})
		mustPolicy(t, e, tb, Policy{Name: "own", Roles: []string{"user"}, Rule: Owner("owner")})
	}
	return e
}

func script(t *testing.T, e *Engine, sql string) TxResult {
	t.Helper()
	res, err := e.WriteTx(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(sql)
	})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestTransactionIsDeliveredAsOneUpdate(t *testing.T) {
	e := txEngine(t)
	s := mustSubscribe(t, e, admin, live("accounts", "transfers"))
	res := script(t, e, `
		INSERT INTO accounts VALUES (1, 'a', 100), (2, 'b', 0);
		INSERT INTO transfers VALUES (1, 'a', 1, 2, 30);
		UPDATE accounts SET balance = balance - 30 WHERE id = 1;
		UPDATE accounts SET balance = balance + 30 WHERE id = 2;`)

	u := nextUpdate(t, s)
	if len(u.Events) != 5 || u.Tx != res.Tx || u.ID != res.ID || u.ID != 5 {
		t.Fatalf("update: tx=%d id=%d events=%d, want tx=%d id=%d", u.Tx, u.ID, len(u.Events), res.Tx, res.ID)
	}
	for _, ev := range u.Events {
		if ev.Tx != res.Tx || !strings.Contains(string(ev.Data), `"tx":`) {
			t.Fatalf("event without tx: %s", ev.Data)
		}
	}
	// the next transaction has a new id
	res2 := script(t, e, `DELETE FROM transfers`)
	if u := nextUpdate(t, s); u.Tx != res2.Tx || u.Tx == res.Tx || len(u.Events) != 1 {
		t.Fatalf("second update: %+v", u)
	}
}

func TestTransactionIsNeverSplitByBatchSize(t *testing.T) {
	e := txEngine(t, WithBatchSize(2))
	s := mustSubscribe(t, e, admin, live("accounts"))
	script(t, e, `INSERT INTO accounts (owner) VALUES ('a'), ('b'), ('c'), ('d'), ('e'), ('f'), ('g');`)
	script(t, e, `INSERT INTO accounts (owner) VALUES ('h');`)
	if u := nextUpdate(t, s); len(u.Events) != 7 {
		t.Fatalf("got %d events, want the whole transaction", len(u.Events))
	}
	if u := nextUpdate(t, s); len(u.Events) != 1 || u.ID != 8 {
		t.Fatalf("second update: %d events id %d", len(u.Events), u.ID)
	}
}

func TestPartiallyVisibleTransaction(t *testing.T) {
	e := txEngine(t)
	alice := mustSubscribe(t, e, &Principal{ID: "a", Roles: []string{"user"}}, live("accounts"))
	script(t, e, `INSERT INTO accounts VALUES (1, 'a', 1), (2, 'b', 2), (3, 'a', 3), (4, 'b', 4);`)
	u := nextUpdate(t, alice)
	if len(u.Events) != 2 || u.Events[0].ID != 1 || u.Events[1].ID != 3 || u.ID != 4 {
		t.Fatalf("update id=%d events=%d", u.ID, len(u.Events))
	}
	// only the last frame carries the SSE id, and it is the end of the
	// whole transaction, beyond the last change alice can see
	frames := string(u.AppendFrames(nil))
	if strings.Count(frames, "id: ") != 1 || !strings.Contains(frames, "id: 4\nevent: change") {
		t.Fatalf("frames:\n%s", frames)
	}
	if strings.Index(frames, `"id":1`) > strings.Index(frames, "id: 4") {
		t.Fatalf("first change must come first:\n%s", frames)
	}
}

func TestSingleChangeUpdatesAreShared(t *testing.T) {
	e := txEngine(t)
	a := mustSubscribe(t, e, admin, live("accounts"))
	b := mustSubscribe(t, e, admin, live("accounts"))
	script(t, e, `INSERT INTO accounts VALUES (1, 'x', 0)`)
	if ua, ub := nextUpdate(t, a), nextUpdate(t, b); ua != ub {
		t.Fatal("identical views should share one update and its frame")
	}
}

func TestWritesOutsideEngineHaveNoTx(t *testing.T) {
	e := txEngine(t)
	s := mustSubscribe(t, e, admin, live("accounts"))
	script(t, e, `INSERT INTO accounts VALUES (1, 'x', 0)`)
	nextUpdate(t, s)

	// a failed Engine.Write must not leave its marker behind either
	boom := errors.New("boom")
	err := e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		if err := conn.ExecScript(`INSERT INTO accounts VALUES (2, 'y', 0)`); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatal(err)
	}
	err = e.DB().Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(`INSERT INTO accounts VALUES (3, 'z', 0), (4, 'w', 0)`)
	})
	if err != nil {
		t.Fatal(err)
	}
	// unknown transaction boundaries: each change on its own, tx 0
	for _, id := range []int64{2, 3} {
		u := nextUpdate(t, s)
		if u.Tx != 0 || len(u.Events) != 1 || u.ID != id {
			t.Fatalf("external write update: tx=%d events=%d id=%d", u.Tx, len(u.Events), u.ID)
		}
	}
}

func TestReplayKeepsTransactionsTogether(t *testing.T) {
	e := txEngine(t)
	script(t, e, `INSERT INTO accounts (owner) VALUES ('a');`)
	res := script(t, e, strings.Repeat(`INSERT INTO accounts (owner) VALUES ('b');`, replayPageSize+10))
	waitHead(t, e, res.ID)
	s := mustSubscribe(t, e, admin, since(1, "accounts"))
	u := nextUpdate(t, s)
	if len(u.Events) != replayPageSize+10 || u.Tx != res.Tx {
		t.Fatalf("replayed %d events in tx %d, want %d in tx %d", len(u.Events), u.Tx, replayPageSize+10, res.Tx)
	}
}

func TestNextFlattensButCursorStaysOnBoundaries(t *testing.T) {
	e := txEngine(t)
	s := mustSubscribe(t, e, admin, live("accounts"))
	script(t, e, `INSERT INTO accounts (owner) VALUES ('a'), ('b'), ('c');`)
	for i, want := range []int64{0, 0, 3} {
		ev := nextEvent(t, s)
		if ev.ID != int64(i+1) {
			t.Fatalf("event %d id %d", i, ev.ID)
		}
		if s.Cursor() != want {
			t.Fatalf("after event %d cursor = %d, want %d", i+1, s.Cursor(), want)
		}
	}
}

func TestMigratesChangeLogWithoutTx(t *testing.T) {
	db := newDB(t)
	mustScript(t, db, `
		CREATE TABLE _realtime_changes (id INTEGER PRIMARY KEY, tbl TEXT NOT NULL, op INTEGER NOT NULL, old TEXT, new TEXT, ts INTEGER NOT NULL);
		INSERT INTO _realtime_changes (tbl, op, new, ts) VALUES ('t', 1, '{"id":1}', 0);
		CREATE TABLE t (id INTEGER PRIMARY KEY);`)
	e := newEngine(t, db)
	mustTrack(t, e, "t")
	mustPolicy(t, e, "t", Policy{Roles: []string{"admin"}})
	s := mustSubscribe(t, e, admin, since(0, "t"))
	if u := nextUpdate(t, s); u.Tx != 0 || u.ID != 1 {
		t.Fatalf("old change: %+v", u)
	}
	res := script(t, e, `INSERT INTO t DEFAULT VALUES`)
	if u := nextUpdate(t, s); u.Tx != res.Tx || res.Tx == 0 {
		t.Fatalf("new change tx = %d, want %d", u.Tx, res.Tx)
	}
}

func TestReplayUpdateEndsWhereTheTransactionEnds(t *testing.T) {
	// a transaction writes accounts, then transfers: a replay of accounts
	// alone must still report the transaction's true end, like live does
	e := txEngine(t)
	res := script(t, e, `
		INSERT INTO accounts VALUES (1, 'a', 1);
		INSERT INTO transfers (owner, amount) VALUES ('a', 5);
		INSERT INTO transfers (owner, amount) VALUES ('a', 6);`)
	script(t, e, `INSERT INTO transfers (owner, amount) VALUES ('a', 7);`)
	waitHead(t, e, 4)
	s := mustSubscribe(t, e, admin, since(0, "accounts"))
	if u := nextUpdate(t, s); u.ID != res.ID || u.ID != 3 || len(u.Events) != 1 {
		t.Fatalf("replayed update id = %d events = %d, want the transaction end %d", u.ID, len(u.Events), res.ID)
	}
}

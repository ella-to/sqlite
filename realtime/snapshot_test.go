package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"ella.to/sqlite"
)

func snapshotRows(t *testing.T, s *Subscriber, table string) []string {
	t.Helper()
	snap := s.Snapshot()
	if snap == nil {
		t.Fatal("no snapshot")
	}
	for _, ts := range snap.Tables {
		if ts.Table == table {
			out := make([]string, len(ts.Rows))
			for i, r := range ts.Rows {
				out[i] = string(r)
			}
			return out
		}
	}
	t.Fatalf("table %s missing from snapshot", table)
	return nil
}

func TestSnapshotAppliesPoliciesAndMasks(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Name: "own", Roles: []string{"user"}, Rule: Owner("owner_id"), Columns: []string{"owner_id", "title"}})
	script(t, e, `
		INSERT INTO docs (id, owner_id, title, salary) VALUES (1, 'alice', 'a1', 10), (2, 'bob', 'b1', 20), (3, 'alice', 'a2', 30);`)

	s := mustSubscribe(t, e, &Principal{ID: "alice", Roles: []string{"user"}}, Request{Snapshot: true, Tables: []TableRequest{{Table: "docs"}}})
	got := snapshotRows(t, s, "docs")
	want := []string{`{"id":1,"owner_id":"alice","title":"a1"}`, `{"id":3,"owner_id":"alice","title":"a2"}`}
	if !slices.Equal(got, want) {
		t.Fatalf("rows = %v", got)
	}
	if s.Snapshot().Cursor != 3 || !slices.Equal(s.Snapshot().Tables[0].Key, []string{"id"}) {
		t.Fatalf("snapshot meta = %+v", s.Snapshot())
	}
}

func TestSnapshotThenLiveWithoutGapOrDuplicate(t *testing.T) {
	// the writer below outpaces this test, which only reads at the end
	e := counterEngine(t, WithSubscriberBuffer(1<<20))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { // a steady stream of writes while snapshots are taken
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				execSQL(ctx, e, `INSERT INTO t (owner) VALUES ('x')`)
			}
		}
	}()
	time.Sleep(20 * time.Millisecond)

	s := mustSubscribe(t, e, admin, Request{Snapshot: true, Tables: []TableRequest{{Table: "t"}}})
	seen := map[int64]bool{}
	for _, r := range snapshotRows(t, s, "t") {
		var row struct{ ID int64 }
		json.Unmarshal([]byte(r), &row)
		seen[row.ID] = true
	}
	time.Sleep(50 * time.Millisecond)
	close(stop)
	<-done
	var head int64
	e.DB().Read(ctx, func(ctx context.Context, conn *sqlite.Conn) (err error) {
		head, err = readInt(ctx, conn, `SELECT max(id) FROM t`)
		return err
	})
	for int64(len(seen)) < head {
		ev := nextEvent(t, s)
		var row struct{ ID int64 }
		json.Unmarshal(ev.Record, &row)
		if seen[row.ID] {
			t.Fatalf("row %d delivered twice (snapshot and live)", row.ID)
		}
		seen[row.ID] = true
	}
}

// TestSnapshotPushdownNeverHidesRows compares, for many filters and
// policies, the snapshot (SQL pushdown + Go check) with a pure Go
// evaluation of every row: pushdown may only pre-select, never decide.
func TestSnapshotPushdownNeverHidesRows(t *testing.T) {
	e := newEngine(t, nil)
	mustScript(t, e.DB(), `
		CREATE TABLE items (
			id     INTEGER PRIMARY KEY,
			n      INTEGER,
			r      REAL,
			txt    TEXT,
			anyv,
			owner  TEXT,
			org    INTEGER
		);
		CREATE TABLE mem (org INTEGER, user TEXT);
		INSERT INTO mem VALUES (1, 'u1');
		INSERT INTO items (n, r, txt, anyv, owner, org) VALUES
			(1, 1.5, 'a', 1, 'u1', 1),
			(2, 2.0, '042', '42', 'u2', 1),
			(42, 2.5, '42', 42, 'u1', 2),
			(NULL, NULL, NULL, NULL, NULL, NULL),
			(7, 7.0, 'zz', 'zz', 'u3', 3),
			(-3, -0.5, 'A', x'00', 'u1', 1),
			('abc', 'abc', 'abc', 'abc', 'u2', '1');`)
	mustTrack(t, e, "items")

	u1 := &Principal{ID: "u1", Roles: []string{"user"}, Claims: map[string]any{"org": float64(1), "orgs": "1"}}
	filters := [][]Cond{
		nil,
		{{Column: "n", Op: CmpEq, Value: "42"}},
		{{Column: "n", Op: CmpGt, Value: "2"}},
		{{Column: "n", Op: CmpEq, Value: "abc"}},
		{{Column: "r", Op: CmpLte, Value: "2"}},
		{{Column: "txt", Op: CmpEq, Value: "42"}},
		{{Column: "txt", Op: CmpEq, Value: 42}}, // number vs TEXT: Go only
		{{Column: "txt", Op: CmpGte, Value: "a"}},
		{{Column: "anyv", Op: CmpEq, Value: "42"}}, // no affinity: Go only
		{{Column: "n", Op: CmpIn, Values: []any{"1", "7", "abc"}}},
		{{Column: "txt", Op: CmpIs}},
		{{Column: "txt", Op: CmpIs, Negate: true}, {Column: "n", Op: CmpNeq, Value: "7"}},
		{{Column: "n", Op: CmpIs, Value: true}},
	}
	rules := []Rule{
		nil,
		Owner("owner"),
		Eq("org", Claim("org")),
		Eq("org", Claim("orgs")),
		Or(Owner("owner"), Gt("n", 5)),
		And(Owner("owner"), Func(func(p *Principal, r Row) bool { return r.Int("n") > 0 })),
		Not(Owner("owner")),
		Exists(`SELECT 1 FROM mem WHERE org = ? AND user = ?`, Col("org"), UserID()),
		Or(HasRole("user"), None()),
		And(HasRole("nobody"), Owner("owner")),
		In("owner", "u2", UserID()),
	}

	for ri, rule := range rules {
		e.mu.Lock()
		e.policies["items"] = nil
		e.mu.Unlock()
		mustPolicy(t, e, "items", Policy{Name: fmt.Sprint("r", ri), Roles: []string{"user"}, Rule: rule})
		for fi, where := range filters {
			name := fmt.Sprintf("rule%d/filter%d", ri, fi)
			req := Request{Snapshot: true, Tables: []TableRequest{{Table: "items", Where: where}}}
			s, err := e.Subscribe(t.Context(), u1, req)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			got := snapshotRows(t, s, "items")
			s.Close()

			want := expectedRows(t, e, u1, req)
			if !slices.Equal(got, want) {
				ts := s.tables["items"]
				q, args := ts.snapshotSQL(u1, s.roles)
				t.Errorf("%s:\n got  %v\n want %v\n sql  %s %v", name, got, want, q, args)
			}
		}
	}
}

// expectedRows evaluates every row in Go only, as the live path does.
func expectedRows(t *testing.T, e *Engine, p *Principal, req Request) []string {
	t.Helper()
	s := &Subscriber{e: e, principal: p, tables: map[string]*tableSub{}}
	if err := e.compile(s, req); err != nil {
		t.Fatal(err)
	}
	ts := s.tables["items"]
	ec := newEvalCtx(t.Context(), e.db)
	ec.roles = s.roles
	defer ec.release()
	var out []string
	err := e.db.Read(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.PrepareTransient(ctx, "SELECT "+ts.info.imageSQL+" FROM items AS t")
		if err != nil {
			return err
		}
		defer stmt.Finalize()
		for {
			ok, err := stmt.Step()
			if err != nil || !ok {
				return err
			}
			raw := []byte(stmt.ColumnText(0))
			c := &Change{Table: "items", Op: OpInsert, New: raw}
			vis, cols, err := ts.visible(ec, p, c, false)
			if err != nil || !vis {
				continue
			}
			rec, _ := c.project(ts.info, false, cols)
			out = append(out, string(rec))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if out == nil {
		out = []string{}
	}
	return out
}

func TestSnapshotPushdownUsesIndexes(t *testing.T) {
	e := policyEngine(t)
	mustScript(t, e.DB(), `CREATE INDEX docs_org ON docs(org_id)`)
	mustPolicy(t, e, "docs", Policy{Roles: []string{"user"}, Rule: Eq("org_id", Claim("org"))})
	p := &Principal{ID: "u", Roles: []string{"user"}, Claims: map[string]any{"org": float64(7)}}
	s := mustSubscribe(t, e, p, Request{Snapshot: true, Tables: []TableRequest{{Table: "docs"}}})
	q, args := s.tables["docs"].snapshotSQL(p, s.roles)
	var plan []string
	e.DB().Read(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.PrepareTransient(ctx, "EXPLAIN QUERY PLAN "+q, args...)
		if err != nil {
			return err
		}
		defer stmt.Finalize()
		for {
			ok, err := stmt.Step()
			if err != nil || !ok {
				return err
			}
			plan = append(plan, stmt.GetText("detail"))
		}
	})
	if !strings.Contains(strings.Join(plan, ";"), "USING INDEX docs_org") {
		t.Fatalf("snapshot query does not use the index: %v\n%s", plan, q)
	}
}

func TestSnapshotLimit(t *testing.T) {
	e := counterEngine(t, WithSnapshotLimit(3))
	script(t, e, `INSERT INTO t (owner) VALUES ('a'), ('b'), ('c');`)
	mustSubscribe(t, e, admin, Request{Snapshot: true, Tables: []TableRequest{{Table: "t"}}})
	script(t, e, `INSERT INTO t (owner) VALUES ('d');`)
	_, err := e.Subscribe(t.Context(), admin, Request{Snapshot: true, Tables: []TableRequest{{Table: "t"}}})
	if !errors.Is(err, ErrSnapshotTooLarge) || StatusCode(err) != 413 {
		t.Fatalf("err = %v", err)
	}
	// rows hidden by policies do not count
	mustSubscribe(t, e, &Principal{ID: "nobody", Roles: []string{"user"}}, Request{Snapshot: true, Tables: []TableRequest{{Table: "t"}}})
	if _, err := New(t.Context(), e.DB(), WithSnapshotLimit(0)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v", err)
	}
}

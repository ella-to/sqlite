package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"ella.to/sqlite"
)

func TestCompare(t *testing.T) {
	n := func(s string) json.Number { return json.Number(s) }
	tests := []struct {
		a, b any
		want int
		ok   bool
	}{
		{n("1"), n("1"), 0, true},
		{n("1"), n("2"), -1, true},
		{n("2.5"), n("2"), 1, true},
		{n("42"), "42", 0, true}, // INTEGER column vs JWT string claim
		{"42", n("42"), 0, true},
		{n("42"), 42, 0, true},
		{n("42"), int64(43), -1, true},
		{n("1.0"), 1, 0, true},
		{"abc", "abd", -1, true},
		{"abc", "abc", 0, true},
		{n("5"), "abc", -1, true}, // numbers sort before text, like SQLite
		{"abc", 5, 1, true},
		{true, n("1"), 0, true},
		{false, n("0"), 0, true},
		{nil, nil, 0, false}, // NULL is never comparable
		{nil, "x", 0, false},
		{n("1"), nil, 0, false},
		{uint64(1 << 63), n("1"), 1, true},
		{n("9223372036854775807"), int64(9223372036854775807), 0, true}, // no float rounding
		{n("9223372036854775807"), int64(9223372036854775806), 1, true},
	}
	for _, tt := range tests {
		got, ok := compare(tt.a, tt.b)
		if ok != tt.ok || (ok && got != tt.want) {
			t.Errorf("compare(%#v, %#v) = %d, %v; want %d, %v", tt.a, tt.b, got, ok, tt.want, tt.ok)
		}
	}
}

func TestCondMatch(t *testing.T) {
	alice := &Principal{ID: "alice", Claims: map[string]any{"org": float64(7), "tier": "gold"}}
	row := Row{"id": json.Number("1"), "owner": "alice", "org_id": json.Number("7"),
		"score": json.Number("10"), "status": "open", "deleted_at": nil, "flag": json.Number("1")}

	tests := []struct {
		name string
		rule Rule
		want bool
	}{
		{"eq literal", Eq("status", "open"), true},
		{"eq miss", Eq("status", "closed"), false},
		{"eq number vs string", Eq("score", "10"), true},
		{"neq", Neq("status", "closed"), true},
		{"neq null is false", Neq("deleted_at", "x"), false},
		{"lt", Lt("score", 11), true},
		{"lte", Lte("score", 10), true},
		{"gt", Gt("score", 10), false},
		{"gte", Gte("score", 10), true},
		{"in", In("status", "draft", "open"), true},
		{"in miss", In("status", "draft"), false},
		{"in mixed types", In("id", "1", 2), true},
		{"is null", IsNull("deleted_at"), true},
		{"not null", NotNull("owner"), true},
		{"not null on null", NotNull("deleted_at"), false},
		{"is true", Cond{Column: "flag", Op: CmpIs, Value: true}, true},
		{"is false", Cond{Column: "flag", Op: CmpIs, Value: false}, false},
		{"missing column never matches", Eq("nope", "x"), false},
		{"owner", Owner("owner"), true},
		{"user id", Eq("owner", UserID()), true},
		{"claim number vs integer column", Eq("org_id", Claim("org")), true},
		{"missing claim is null", Eq("org_id", Claim("missing")), false},
		{"and", And(Eq("status", "open"), Owner("owner")), true},
		{"and short circuit", And(Eq("status", "closed"), Owner("owner")), false},
		{"or", Or(Eq("status", "closed"), Owner("owner")), true},
		{"or none", Or(Eq("status", "closed"), Eq("owner", "bob")), false},
		{"not", Not(Eq("status", "closed")), true},
		{"all", All(), true},
		{"none", None(), false},
		{"func", Func(func(p *Principal, r Row) bool { return r.Int("score") > 5 && p.Claim("tier") == "gold" }), true},
		{"empty and", And(), true},
		{"empty or", Or(), false},
	}
	ec := newEvalCtx(t.Context(), nil)
	for _, tt := range tests {
		got, err := tt.rule.eval(ec, alice, row)
		if err != nil {
			t.Errorf("%s: %v", tt.name, err)
		}
		if got != tt.want {
			t.Errorf("%s: got %v want %v", tt.name, got, tt.want)
		}
	}
}

func TestRowAccessors(t *testing.T) {
	r := Row{"n": json.Number("12"), "s": "x", "null": nil, "f": json.Number("1.5")}
	if r.Int("n") != 12 || r.String("n") != "12" || r.String("s") != "x" || r.String("null") != "" || r.Int("s") != 0 || r.Int("f") != 1 {
		t.Fatalf("accessors broken: %d %q %q %q", r.Int("n"), r.String("n"), r.String("s"), r.String("null"))
	}
}

func TestParseOps(t *testing.T) {
	for in, want := range map[string]Op{"": OpAll, "*": OpAll, "insert": OpInsert, "INSERT, delete": OpInsert | OpDelete, "update": OpUpdate} {
		got, err := ParseOps(in)
		if err != nil || got != want {
			t.Errorf("ParseOps(%q) = %v, %v", in, got, err)
		}
	}
	if _, err := ParseOps("upsert"); !errors.Is(err, ErrInvalid) {
		t.Errorf("err = %v", err)
	}
	if (OpInsert | OpDelete).String() != "INSERT|DELETE" {
		t.Errorf("String = %s", (OpInsert | OpDelete).String())
	}
}

// policyEngine has a "docs" table with a typical multi-tenant setup.
func policyEngine(t *testing.T, opts ...Option) *Engine {
	t.Helper()
	e := newEngine(t, nil, opts...)
	mustScript(t, e.DB(), `
		CREATE TABLE docs (
			id       INTEGER PRIMARY KEY,
			owner_id TEXT,
			org_id   INTEGER,
			title    TEXT,
			body     TEXT,
			public   INTEGER NOT NULL DEFAULT 0,
			salary   INTEGER
		);`)
	mustTrack(t, e, "docs")
	return e
}

func TestPolicyDenyByDefault(t *testing.T) {
	e := policyEngine(t)
	_, err := e.Subscribe(t.Context(), &Principal{ID: "u", Roles: []string{"user"}}, live("docs"))
	if !errors.Is(err, ErrForbidden) {
		t.Fatalf("err = %v", err)
	}
}

func TestPolicyValidation(t *testing.T) {
	e := policyEngine(t)
	cases := map[string]struct {
		table string
		p     Policy
		want  error
	}{
		"no roles":           {"docs", Policy{Name: "x"}, ErrInvalid},
		"untracked table":    {"nope", Policy{Roles: []string{"a"}}, ErrUnknownTable},
		"unknown column":     {"docs", Policy{Roles: []string{"a"}, Columns: []string{"nope"}}, ErrInvalid},
		"rule unknown col":   {"docs", Policy{Roles: []string{"a"}, Rule: Eq("nope", 1)}, ErrInvalid},
		"nested unknown col": {"docs", Policy{Roles: []string{"a"}, Rule: Or(Owner("owner_id"), Not(Eq("nope", 1)))}, ErrInvalid},
		"exists unknown col": {"docs", Policy{Roles: []string{"a"}, Rule: Exists(`SELECT 1`, Col("nope"))}, ErrInvalid},
	}
	for name, c := range cases {
		if err := e.AddPolicy(c.table, c.p); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", name, err, c.want)
		}
	}
}

func TestPolicyRetrackDroppingColumnUsedByPolicyFails(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Name: "own", Roles: []string{"user"}, Rule: Owner("owner_id")})
	if err := e.Track(t.Context(), "docs", ExcludeColumns("owner_id")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v", err)
	}
}

func TestRowLevelSecurityOwner(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Name: "own", Roles: []string{"user"}, Rule: Owner("owner_id")})

	alice := mustSubscribe(t, e, &Principal{ID: "alice", Roles: []string{"user"}}, live("docs"))
	bob := mustSubscribe(t, e, &Principal{ID: "bob", Roles: []string{"user"}}, live("docs"))

	mustExec(t, e, `INSERT INTO docs (id, owner_id, title) VALUES (1, 'alice', 'a1')`)
	mustExec(t, e, `INSERT INTO docs (id, owner_id, title) VALUES (2, 'bob', 'b1')`)

	if ev := nextEvent(t, alice); decode(t, ev.Record)["title"] != "a1" {
		t.Fatalf("alice got %s", ev.Data)
	}
	if ev := nextEvent(t, bob); decode(t, ev.Record)["title"] != "b1" {
		t.Fatalf("bob got %s", ev.Data)
	}
	expectNoEvent(t, alice, 100*time.Millisecond)
	expectNoEvent(t, bob, 50*time.Millisecond)
}

func TestVisibilityTransitions(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Name: "own", Roles: []string{"user"}, Rule: Owner("owner_id")})
	alice := mustSubscribe(t, e, &Principal{ID: "alice", Roles: []string{"user"}}, live("docs"))
	bob := mustSubscribe(t, e, &Principal{ID: "bob", Roles: []string{"user"}}, live("docs"))

	mustExec(t, e, `INSERT INTO docs (id, owner_id, title) VALUES (1, 'alice', 'shared')`)
	nextEvent(t, alice)

	// ownership moves from alice to bob
	mustExec(t, e, `UPDATE docs SET owner_id = 'bob' WHERE id = 1`)

	ev := nextEvent(t, alice)
	if ev.Op != OpDelete || ev.Record != nil || decode(t, ev.OldRecord)["owner_id"] != "alice" {
		t.Fatalf("alice should see the row leave as a DELETE of what she knew: %s", ev.Data)
	}
	ev = nextEvent(t, bob)
	if ev.Op != OpInsert || ev.OldRecord != nil || decode(t, ev.Record)["owner_id"] != "bob" {
		t.Fatalf("bob should see the row enter as an INSERT without the old image: %s", ev.Data)
	}
	if strings.Contains(string(ev.Data), "alice") {
		t.Fatalf("bob must not learn the previous owner: %s", ev.Data)
	}
}

func TestColumnLevelSecurity(t *testing.T) {
	e := policyEngine(t)
	// everyone sees public docs, but only id/title
	mustPolicy(t, e, "docs", Policy{Name: "public", Roles: []string{"*"}, Rule: Eq("public", 1), Columns: []string{"title"}})
	// members of the org additionally see the body
	mustPolicy(t, e, "docs", Policy{Name: "org", Roles: []string{"member"}, Rule: Eq("org_id", Claim("org")), Columns: []string{"title", "body"}})
	// hr sees everything
	mustPolicy(t, e, "docs", Policy{Name: "hr", Roles: []string{"hr"}})

	anon := mustSubscribe(t, e, &Principal{Roles: []string{"anon"}}, live("docs"))
	member := mustSubscribe(t, e, &Principal{ID: "m", Roles: []string{"member"}, Claims: map[string]any{"org": float64(7)}}, live("docs"))
	hr := mustSubscribe(t, e, &Principal{ID: "h", Roles: []string{"hr"}}, live("docs"))

	mustExec(t, e, `INSERT INTO docs VALUES (1, 'o', 7, 'T', 'B', 1, 100000)`)

	if got := string(nextEvent(t, anon).Record); got != `{"id":1,"title":"T"}` {
		t.Fatalf("anon record = %s", got)
	}
	if got := string(nextEvent(t, member).Record); got != `{"id":1,"title":"T","body":"B"}` {
		t.Fatalf("member record (union of policies) = %s", got)
	}
	if rec := decode(t, nextEvent(t, hr).Record); rec["salary"] != float64(100000) {
		t.Fatalf("hr record = %v", rec)
	}

	// an update of a column hidden from anon produces nothing for anon
	mustExec(t, e, `UPDATE docs SET salary = 1 WHERE id = 1`)
	if ev := nextEvent(t, hr); ev.Op != OpUpdate {
		t.Fatalf("hr op = %s", ev.Op)
	}
	expectNoEvent(t, anon, 100*time.Millisecond)
	expectNoEvent(t, member, 20*time.Millisecond)

	// a visible update carries masked images on both sides
	mustExec(t, e, `UPDATE docs SET title = 'T2', salary = 2 WHERE id = 1`)
	ev := nextEvent(t, anon)
	if string(ev.Record) != `{"id":1,"title":"T2"}` || string(ev.OldRecord) != `{"id":1,"title":"T"}` {
		t.Fatalf("anon update = %s", ev.Data)
	}
}

func TestColumnMaskFollowsEachImage(t *testing.T) {
	// old image visible through a narrow policy, new image through a wide
	// one: the old record must still be masked with the narrow column set
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Name: "narrow", Roles: []string{"user"}, Rule: Eq("public", 0), Columns: []string{"title"}})
	mustPolicy(t, e, "docs", Policy{Name: "wide", Roles: []string{"user"}, Rule: Eq("public", 1), Columns: []string{"title", "body"}})
	s := mustSubscribe(t, e, &Principal{ID: "u", Roles: []string{"user"}}, live("docs"))

	mustExec(t, e, `INSERT INTO docs (id, title, body, public) VALUES (1, 't', 'secret body', 0)`)
	nextEvent(t, s)
	mustExec(t, e, `UPDATE docs SET public = 1, title = 't2' WHERE id = 1`)
	ev := nextEvent(t, s)
	if string(ev.OldRecord) != `{"id":1,"title":"t"}` {
		t.Fatalf("old record leaked hidden columns: %s", ev.OldRecord)
	}
	if string(ev.Record) != `{"id":1,"title":"t2","body":"secret body"}` {
		t.Fatalf("record = %s", ev.Record)
	}
}

func TestRoleInheritance(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Name: "user", Roles: []string{"user"}, Rule: Owner("owner_id")})
	mustPolicy(t, e, "docs", Policy{Name: "mod", Roles: []string{"moderator"}, Rule: Eq("public", 1)})
	if err := e.DefineRole("moderator", "user"); err != nil {
		t.Fatal(err)
	}
	if err := e.DefineRole("admin", "moderator"); err != nil {
		t.Fatal(err)
	}
	if err := e.DefineRole("user", "admin"); err != nil { // cycles must not hang
		t.Fatal(err)
	}
	if err := e.DefineRole(""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v", err)
	}

	adm := mustSubscribe(t, e, &Principal{ID: "root", Roles: []string{"admin"}}, live("docs"))
	mustExec(t, e, `INSERT INTO docs (id, owner_id, public) VALUES (1, 'root', 0)`) // via user policy
	mustExec(t, e, `INSERT INTO docs (id, owner_id, public) VALUES (2, 'x', 1)`)    // via moderator policy
	mustExec(t, e, `INSERT INTO docs (id, owner_id, public) VALUES (3, 'x', 0)`)    // neither
	if ev := nextEvent(t, adm); ev.ID != 1 {
		t.Fatalf("got %d", ev.ID)
	}
	if ev := nextEvent(t, adm); decode(t, ev.Record)["id"] != float64(2) {
		t.Fatalf("got %s", ev.Data)
	}
	expectNoEvent(t, adm, 100*time.Millisecond)
}

func TestHasRoleRule(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Roles: []string{"*"}, Rule: Or(Owner("owner_id"), HasRole("auditor"))})
	e.DefineRole("lead", "auditor")
	lead := mustSubscribe(t, e, &Principal{ID: "l", Roles: []string{"lead"}}, live("docs"))
	other := mustSubscribe(t, e, &Principal{ID: "o", Roles: []string{"user"}}, live("docs"))
	mustExec(t, e, `INSERT INTO docs (id, owner_id) VALUES (1, 'x')`)
	nextEvent(t, lead)
	expectNoEvent(t, other, 100*time.Millisecond)
}

func TestExistsRuleMembership(t *testing.T) {
	e := newEngine(t, nil)
	mustScript(t, e.DB(), `
		CREATE TABLE members (room_id INTEGER, user_id TEXT, PRIMARY KEY (room_id, user_id));
		CREATE TABLE messages (id INTEGER PRIMARY KEY, room_id INTEGER, body TEXT);
		INSERT INTO members VALUES (1, 'alice'), (2, 'bob');`)
	mustTrack(t, e, "messages")
	mustPolicy(t, e, "messages", Policy{Name: "members", Roles: []string{"user"},
		Rule: Exists(`SELECT 1 FROM members WHERE room_id = ? AND user_id = ?`, Col("room_id"), UserID())})

	alice := mustSubscribe(t, e, &Principal{ID: "alice", Roles: []string{"user"}}, live("messages"))
	mustExec(t, e, `INSERT INTO messages (room_id, body) VALUES (2, 'for bob')`)
	mustExec(t, e, `INSERT INTO messages (room_id, body) VALUES (1, 'for alice')`)
	if ev := nextEvent(t, alice); decode(t, ev.Record)["body"] != "for alice" {
		t.Fatalf("got %s", ev.Data)
	}

	// membership is checked live: joining room 2 takes effect immediately
	mustExec(t, e, `INSERT INTO members VALUES (2, 'alice')`)
	mustExec(t, e, `INSERT INTO messages (room_id, body) VALUES (2, 'welcome')`)
	if ev := nextEvent(t, alice); decode(t, ev.Record)["body"] != "welcome" {
		t.Fatalf("got %s", ev.Data)
	}
}

func TestExistsRuleIsMemoisedPerBatch(t *testing.T) {
	var calls atomic.Int64
	testExistsHook = func() { calls.Add(1) }
	t.Cleanup(func() { testExistsHook = nil })

	e := newEngine(t, nil, WithPollInterval(0))
	mustScript(t, e.DB(), `CREATE TABLE m (id INTEGER PRIMARY KEY, room INTEGER)`)
	mustTrack(t, e, "m")
	mustPolicy(t, e, "m", Policy{Roles: []string{"user"}, Rule: Exists(`SELECT 1 WHERE ? = 1`, Col("room"))})
	subs := make([]*Subscriber, 10)
	for i := range subs {
		subs[i] = mustSubscribe(t, e, &Principal{ID: "u", Roles: []string{"user"}}, live("m"))
	}
	// 20 changes in one transaction land in one batch: 10 subscribers x 20
	// events with the same arguments should cost a single query
	err := e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(strings.Repeat(`INSERT INTO m (room) VALUES (1);`, 20))
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range subs {
		for range 20 {
			nextEvent(t, s)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("exists query ran %d times, want 1", n)
	}
}

func TestExistsRuleErrorFailsClosed(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Roles: []string{"user"}, Rule: Exists(`SELECT 1 FROM no_such_table WHERE x = ?`, Col("id"))})
	s := mustSubscribe(t, e, &Principal{ID: "u", Roles: []string{"user"}}, live("docs"))
	mustExec(t, e, `INSERT INTO docs (id) VALUES (1)`)
	expectNoEvent(t, s, 150*time.Millisecond)
}

func TestClientFilters(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Roles: []string{"user"}})
	s := mustSubscribe(t, e, &Principal{ID: "u", Roles: []string{"user"}}, Request{Since: -1, Tables: []TableRequest{{
		Table: "docs",
		Where: []Cond{{Column: "org_id", Op: CmpEq, Value: "7"}, {Column: "public", Op: CmpEq, Value: "1"}},
	}}})
	mustExec(t, e, `INSERT INTO docs (id, org_id, public) VALUES (1, 7, 0)`)
	mustExec(t, e, `INSERT INTO docs (id, org_id, public) VALUES (2, 8, 1)`)
	mustExec(t, e, `INSERT INTO docs (id, org_id, public) VALUES (3, 7, 1)`)
	if ev := nextEvent(t, s); decode(t, ev.Record)["id"] != float64(3) {
		t.Fatalf("got %s", ev.Data)
	}
	// filters drive transitions too: leaving the filter is a DELETE
	mustExec(t, e, `UPDATE docs SET public = 0 WHERE id = 3`)
	if ev := nextEvent(t, s); ev.Op != OpDelete {
		t.Fatalf("op = %s", ev.Op)
	}
}

func TestClientFilterOnHiddenColumnIsForbidden(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Name: "public", Roles: []string{"user"}, Columns: []string{"title"}})
	// filtering on salary would let the client probe a column it cannot see
	_, err := e.Subscribe(t.Context(), &Principal{ID: "u", Roles: []string{"user"}}, Request{Since: -1, Tables: []TableRequest{{
		Table: "docs", Where: []Cond{{Column: "salary", Op: CmpGt, Value: "100000"}},
	}}})
	if !errors.Is(err, ErrForbidden) {
		t.Fatalf("err = %v", err)
	}
	// filtering on a visible column is fine
	mustSubscribe(t, e, &Principal{ID: "u", Roles: []string{"user"}}, Request{Since: -1, Tables: []TableRequest{{
		Table: "docs", Where: []Cond{{Column: "title", Op: CmpEq, Value: "x"}},
	}}})
	// unknown columns are rejected
	_, err = e.Subscribe(t.Context(), &Principal{ID: "u", Roles: []string{"user"}}, Request{Since: -1, Tables: []TableRequest{{
		Table: "docs", Where: []Cond{{Column: "nope", Op: CmpEq, Value: "x"}},
	}}})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v", err)
	}
}

func TestOpsFilterAppliesAfterTransitions(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Roles: []string{"user"}, Rule: Eq("public", 1)})
	s := mustSubscribe(t, e, &Principal{ID: "u", Roles: []string{"user"}}, Request{Since: -1, Tables: []TableRequest{{Table: "docs", Ops: OpInsert}}})
	mustExec(t, e, `INSERT INTO docs (id, public) VALUES (1, 0)`)
	mustExec(t, e, `UPDATE docs SET public = 1`) // enters the view: delivered as INSERT
	mustExec(t, e, `UPDATE docs SET title = 'x'`)
	mustExec(t, e, `DELETE FROM docs`)
	if ev := nextEvent(t, s); ev.Op != OpInsert || ev.ID != 2 {
		t.Fatalf("got %s %d", ev.Op, ev.ID)
	}
	expectNoEvent(t, s, 100*time.Millisecond)
}

func TestWithoutOldRecord(t *testing.T) {
	e := policyEngine(t, WithOldRecord(false))
	mustPolicy(t, e, "docs", Policy{Roles: []string{"admin"}})
	s := mustSubscribe(t, e, admin, live("docs"))
	mustExec(t, e, `INSERT INTO docs (id, title) VALUES (1, 'a')`)
	mustExec(t, e, `UPDATE docs SET title = 'b'`)
	mustExec(t, e, `DELETE FROM docs`)
	nextEvent(t, s)
	if ev := nextEvent(t, s); ev.OldRecord != nil || strings.Contains(string(ev.Data), "old_record") {
		t.Fatalf("update should not carry the old record: %s", ev.Data)
	}
	if ev := nextEvent(t, s); ev.OldRecord == nil {
		t.Fatal("delete must keep the old record")
	}
}

func TestEventsAreSharedAcrossIdenticalViews(t *testing.T) {
	e := policyEngine(t)
	mustPolicy(t, e, "docs", Policy{Roles: []string{"user"}, Columns: []string{"title"}})
	a := mustSubscribe(t, e, &Principal{ID: "a", Roles: []string{"user"}}, live("docs"))
	b := mustSubscribe(t, e, &Principal{ID: "b", Roles: []string{"user"}}, live("docs"))
	mustExec(t, e, `INSERT INTO docs (id, title) VALUES (1, 'x')`)
	if ea, eb := nextEvent(t, a), nextEvent(t, b); ea != eb {
		t.Fatal("identical views should share one encoded event")
	}
}

// The memo of an Exists rule must tell argument lists apart whatever bytes
// their values hold: mixing two up would grant one principal's access to
// another.
func TestExistsMemoSeparatesArguments(t *testing.T) {
	db := newDB(t)
	mustScript(t, db, `CREATE TABLE grants (a TEXT, b TEXT); `)
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Done()
	allowed := [2]string{"x\x00string:y", "z"}
	stmt, err := conn.Prepare(t.Context(), `INSERT INTO grants VALUES (?, ?)`, allowed[0], allowed[1])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stmt.Step(); err != nil {
		t.Fatal(err)
	}

	rule := Exists(`SELECT 1 FROM grants WHERE a = ? AND b = ?`, Col("a"), Claim("b"))
	ec := newEvalCtx(t.Context(), conn)
	for _, tc := range []struct {
		args [2]string
		want bool
	}{
		{allowed, true},
		{[2]string{"x", "y\x00string:z"}, false},
		{allowed, true},
	} {
		got, err := rule.eval(ec, &Principal{Claims: map[string]any{"b": tc.args[1]}}, Row{"a": tc.args[0]})
		if err != nil || got != tc.want {
			t.Fatalf("%q: got %v, %v; want %v", tc.args, got, err, tc.want)
		}
	}
}

package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type deposit struct {
	Account int64 `json:"account"`
	Amount  int64 `json:"amount"`
}

func bankEngine(t *testing.T, opts ...Option) *Engine {
	t.Helper()
	e := txEngine(t, opts...)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(Reducer(e, "open_account", func(rc *ReducerContext, in struct{ Balance int64 }) error {
		return rc.Exec(`INSERT INTO accounts (owner, balance) VALUES (?, ?)`, rc.Sender.ID, in.Balance)
	}, AllowRoles("user")))
	must(Reducer(e, "deposit", func(rc *ReducerContext, in deposit) error {
		if in.Amount <= 0 {
			return Reject("amount must be positive, got %d", in.Amount)
		}
		var owner string
		if err := rc.QueryRow(`SELECT owner FROM accounts WHERE id = ?`, []any{in.Account}, &owner); err != nil {
			return Reject("no account %d", in.Account)
		}
		if owner != rc.Sender.ID {
			return Reject("not your account")
		}
		if err := rc.Exec(`UPDATE accounts SET balance = balance + ? WHERE id = ?`, in.Amount, in.Account); err != nil {
			return err
		}
		return rc.Exec(`INSERT INTO transfers (owner, dst, amount) VALUES (?, ?, ?)`, rc.Sender.ID, in.Account, in.Amount)
	}, AllowRoles("user")))
	must(Reducer(e, "audit", func(rc *ReducerContext, _ struct{}) error {
		return rc.Exec(`INSERT INTO transfers (owner, amount) VALUES ('system', 0)`)
	}, AllowRoles("auditor")))
	must(Reducer(e, "boom", func(rc *ReducerContext, _ struct{}) error {
		if err := rc.Exec(`INSERT INTO accounts (owner) VALUES ('ghost')`); err != nil {
			return err
		}
		return errors.New("database exploded at 0x1234")
	}, AllowRoles("*")))
	return e
}

var alice = &Principal{ID: "alice", Roles: []string{"user"}}

func call(t *testing.T, e *Engine, p *Principal, name, args string) (TxResult, error) {
	t.Helper()
	return e.Call(t.Context(), p, name, json.RawMessage(args))
}

func TestReducerRegistration(t *testing.T) {
	e := bankEngine(t)
	cases := map[string]error{
		"bad-name":     Reducer(e, "bad-name", func(*ReducerContext, struct{}) error { return nil }, AllowRoles("*")),
		"no roles":     Reducer(e, "noroles", func(*ReducerContext, struct{}) error { return nil }),
		"duplicate":    Reducer(e, "deposit", func(*ReducerContext, struct{}) error { return nil }, AllowRoles("*")),
		"empty string": Reducer(e, "", func(*ReducerContext, struct{}) error { return nil }, AllowRoles("*")),
	}
	for name, err := range cases {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if got := strings.Join(e.Reducers(), ","); got != "audit,boom,deposit,open_account" {
		t.Fatalf("reducers = %s", got)
	}
}

func TestReducerCommitsOneTransaction(t *testing.T) {
	e := bankEngine(t)
	s := mustSubscribe(t, e, alice, live("accounts", "transfers"))
	if _, err := call(t, e, alice, "open_account", `{"Balance": 10}`); err != nil {
		t.Fatal(err)
	}
	nextUpdate(t, s)
	res, err := call(t, e, alice, "deposit", `{"account": 1, "amount": 5}`)
	if err != nil {
		t.Fatal(err)
	}
	u := nextUpdate(t, s)
	if u.Tx != res.Tx || u.ID != res.ID || len(u.Events) != 2 {
		t.Fatalf("update %+v for result %+v", u, res)
	}
	if u.Events[0].Table != "accounts" || u.Events[1].Table != "transfers" {
		t.Fatalf("tables: %s %s", u.Events[0].Table, u.Events[1].Table)
	}
	if decode(t, u.Events[0].Record)["balance"] != float64(15) {
		t.Fatalf("balance: %s", u.Events[0].Record)
	}
}

func TestReducerRejectionsRollBack(t *testing.T) {
	e := bankEngine(t)
	s := mustSubscribe(t, e, admin, live("accounts", "transfers"))
	call(t, e, alice, "open_account", `{}`)
	nextUpdate(t, s)
	bob := &Principal{ID: "bob", Roles: []string{"user"}}

	cases := []struct {
		name, reducer, args string
		p                   *Principal
		want                error
		msg                 string
	}{
		{"validation", "deposit", `{"account":1,"amount":-1}`, alice, ErrRejected, "amount must be positive, got -1"},
		{"ownership", "deposit", `{"account":1,"amount":1}`, bob, ErrRejected, "not your account"},
		{"missing row", "deposit", `{"account":9,"amount":1}`, alice, ErrRejected, "no account 9"},
		{"unknown field", "deposit", `{"account":1,"amount":1,"extra":true}`, alice, ErrInvalid, ""},
		{"bad json", "deposit", `{`, alice, ErrInvalid, ""},
		{"wrong role", "audit", `{}`, alice, ErrForbidden, ""},
		{"anonymous", "deposit", `{}`, nil, ErrForbidden, ""},
		{"unknown reducer", "nope", `{}`, alice, ErrUnknownReducer, ""},
		{"internal error", "boom", ``, alice, nil, "database exploded"},
	}
	for _, c := range cases {
		_, err := call(t, e, c.p, c.reducer, c.args)
		if err == nil || (c.want != nil && !errors.Is(err, c.want)) || (c.msg != "" && !strings.Contains(err.Error(), c.msg)) {
			t.Errorf("%s: err = %v", c.name, err)
		}
	}
	// none of them left a trace
	expectNoEvent(t, s, 100*time.Millisecond)
}

func TestReducerContext(t *testing.T) {
	e := txEngine(t)
	var got *ReducerContext
	err := Reducer(e, "inspect", func(rc *ReducerContext, args map[string]any) error {
		got = rc
		if args["x"] != float64(1) {
			return Reject("args = %v", args)
		}
		var n int64
		var s string
		if err := rc.QueryRow(`SELECT 41 + 1, 'hi'`, nil, &n, &s); err != nil || n != 42 || s != "hi" {
			return Reject("QueryRow: %v %d %q", err, n, s)
		}
		var bad struct{}
		if err := rc.QueryRow(`SELECT 1`, nil, &bad); !errors.Is(err, ErrInvalid) {
			return Reject("scan into struct: %v", err)
		}
		return nil
	}, AllowRoles("user"))
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	if _, err := call(t, e, alice, "inspect", `{"x":1}`); err != nil {
		t.Fatal(err)
	}
	if got.Sender != alice || got.Timestamp.Before(before.Add(-time.Second)) || got.Ctx == nil || got.Conn == nil {
		t.Fatalf("context = %+v", got)
	}
}

func TestReducerCallerSeesOwnWriteEvenWhenInvisible(t *testing.T) {
	// checkpoints are otherwise rare: the caller must still be told
	// promptly that the stream has passed its transaction
	e := bankEngine(t, WithCheckpointInterval(time.Hour))
	if err := Reducer(e, "admin_note", func(rc *ReducerContext, _ struct{}) error {
		return rc.Exec(`INSERT INTO accounts (owner) VALUES ('someone-else')`)
	}, AllowRoles("user")); err != nil {
		t.Fatal(err)
	}
	s := mustSubscribe(t, e, alice, live("accounts"))
	res, err := call(t, e, alice, "admin_note", `{}`)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	u, err := s.NextTx(ctx)
	if err != nil {
		t.Fatalf("no checkpoint for the caller: %v", err)
	}
	if !u.IsCheckpoint() || u.ID < res.ID {
		t.Fatalf("got %+v, want checkpoint >= %d", u, res.ID)
	}
}

func callServer(t *testing.T, e *Engine) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("POST /call/{reducer}", e.CallHandler(&JWT{Secret: testSecret}))
	mux.Handle("/raw/", e.CallHandler(&JWT{Secret: testSecret}))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

func post(t *testing.T, url, tok, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest("POST", url, strings.NewReader(body))
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(b))
}

func TestCallHandler(t *testing.T) {
	e := bankEngine(t)
	u := callServer(t, e)
	tok := token(t, "alice", "user")

	if code, body := post(t, u+"/call/open_account", tok, `{"Balance":3}`); code != 200 || !strings.Contains(body, `"tx":`) || !strings.Contains(body, `"id":1`) {
		t.Fatalf("ok call: %d %s", code, body)
	}
	cases := []struct {
		name, path, tok, body string
		code                  int
		contains              string
	}{
		{"reject", "/call/deposit", tok, `{"account":1,"amount":0}`, 400, `"error":"amount must be positive, got 0"`},
		{"bad args", "/call/deposit", tok, `[1]`, 400, "arguments of deposit"},
		{"no token", "/call/deposit", "", `{}`, 401, "unauthorized"},
		{"forbidden", "/call/audit", tok, `{}`, 403, "forbidden"},
		{"unknown", "/call/nope", tok, `{}`, 404, "unknown reducer"},
		{"internal error is not leaked", "/call/boom", tok, ``, 500, `"error":"internal error"`},
		{"too large", "/call/deposit", tok, `{"x":"` + strings.Repeat("a", maxCallBody) + `"}`, 413, "too large"},
		{"last path segment", "/raw/open_account", tok, `{}`, 200, `"tx":`},
	}
	for _, c := range cases {
		code, body := post(t, u+c.path, c.tok, c.body)
		if code != c.code || !strings.Contains(body, c.contains) {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
	}
	resp, err := http.Get(u + "/raw/open_account")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 405 {
		t.Errorf("GET: %d", resp.StatusCode)
	}
}

func TestClientLifecycleHooks(t *testing.T) {
	e := newEngine(t, nil)
	mustScript(t, e.DB(), `CREATE TABLE online (user TEXT PRIMARY KEY, since INTEGER) WITHOUT ROWID`)
	mustTrack(t, e, "online")
	mustPolicy(t, e, "online", Policy{Roles: []string{"*"}})
	e.OnClientConnected(func(rc *ReducerContext) error {
		if rc.Sender.ID == "banned" {
			return Reject("banned")
		}
		return rc.Exec(`INSERT OR REPLACE INTO online VALUES (?, ?)`, rc.Sender.ID, rc.Timestamp.Unix())
	})
	e.OnClientDisconnected(func(rc *ReducerContext) error {
		return rc.Exec(`DELETE FROM online WHERE user = ?`, rc.Sender.ID)
	})
	srv := httptest.NewServer(e.Handler(&JWT{Secret: testSecret}))
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })

	watcher := mustSubscribe(t, e, admin, live("online"))

	// alice connects in cache mode: her own presence row is already in her
	// snapshot because the hook ran before the subscription
	c := dial(t, srv.URL+"?table=online&snapshot=1", token(t, "alice", "user"), "")
	m := c.next()
	if m.Event != EventSnapshot || !strings.Contains(m.Data, `"user":"alice"`) {
		t.Fatalf("snapshot = %+v", m)
	}
	if ev := nextEvent(t, watcher); ev.Op != OpInsert {
		t.Fatalf("watcher: %s", ev.Data)
	}

	c.r.Close()
	if ev := nextEvent(t, watcher); ev.Op != OpDelete || decode(t, ev.OldRecord)["user"] != "alice" {
		t.Fatalf("disconnect hook: %s", ev.Data)
	}

	req, _ := http.NewRequest("GET", srv.URL+"?table=online", nil)
	req.Header.Set("Authorization", "Bearer "+token(t, "banned", "user"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 403 || !strings.Contains(string(body), "banned") {
		t.Fatalf("banned: %d %s", resp.StatusCode, body)
	}
}

func TestHTTPCacheMode(t *testing.T) {
	e, u := httpEngine(t)
	script(t, e, `INSERT INTO msgs (owner, body, secret) VALUES ('alice', 'one', 's'), ('bob', 'two', 's');`)

	c := dial(t, u+"?table=msgs&snapshot=1", token(t, "alice", "user"), "")
	m := c.next()
	if m.Event != EventSnapshot || m.Id != "" ||
		m.Data != `{"seq":0,"table":"msgs","key":["id"],"rows":[{"id":1,"owner":"alice","body":"one"}]}` {
		t.Fatalf("snapshot frame = %+v", m)
	}
	m = c.next()
	if m.Event != EventReady || m.Id != "2" || !strings.Contains(m.Data, `"snapshot":true`) {
		t.Fatalf("ready = %+v", m)
	}

	// a transaction: all frames but the last carry no id
	res := script(t, e, `
		INSERT INTO msgs (owner, body) VALUES ('alice', 'three');
		INSERT INTO msgs (owner, body) VALUES ('bob', 'hidden');
		INSERT INTO msgs (owner, body) VALUES ('alice', 'four');
		INSERT INTO msgs (owner, body) VALUES ('bob', 'hidden');`)
	first, second := c.next(), c.next()
	if first.Id != "" || second.Id != "6" || !strings.Contains(first.Data, `"tx":`) {
		t.Fatalf("transaction frames: %+v / %+v (tx %d)", first, second, res.Tx)
	}

	// reconnecting with a cursor resumes, no snapshot
	c2 := dial(t, u+"?table=msgs&snapshot=1", token(t, "alice", "user"), "2")
	if m := c2.next(); m.Event != EventReady || strings.Contains(m.Data, `"snapshot":true`) {
		t.Fatalf("resume ready = %+v", m)
	}
	if _, d := c2.change(); d["record"].(map[string]any)["body"] != "three" {
		t.Fatalf("resume: %v", d)
	}

	// a pruned cursor gets a fresh snapshot, not a reset
	if _, err := e.PruneUpTo(t.Context(), 5); err != nil {
		t.Fatal(err)
	}
	c3 := dial(t, u+"?table=msgs&snapshot=1", token(t, "alice", "user"), "1")
	if m := c3.next(); m.Event != EventSnapshot || !strings.Contains(m.Data, `"four"`) {
		t.Fatalf("re-snapshot = %+v", m)
	}
	if m := c3.next(); m.Event != EventReady || m.Id != "6" {
		t.Fatalf("re-snapshot ready = %+v", m)
	}
	// without cache mode the same cursor still gets a reset
	c4 := dial(t, u+"?table=msgs", token(t, "alice", "user"), "1")
	if m := c4.next(); m.Event != EventReset {
		t.Fatalf("plain mode: %+v", m)
	}
}

func TestHTTPSnapshotChunks(t *testing.T) {
	e, u := httpEngine(t)
	script(t, e, strings.Repeat(`INSERT INTO msgs (owner, body) VALUES ('x', 'b');`, snapshotChunk*2+1))
	c := dial(t, u+"?table=msgs&snapshot=1", token(t, "root", "admin"), "")
	total := 0
	for seq := 0; seq < 3; seq++ {
		m := c.next()
		var d struct {
			Seq  int
			Rows []json.RawMessage
		}
		json.Unmarshal([]byte(m.Data), &d)
		if m.Event != EventSnapshot || d.Seq != seq {
			t.Fatalf("chunk %d: %s %d", seq, m.Event, d.Seq)
		}
		total += len(d.Rows)
	}
	if total != snapshotChunk*2+1 {
		t.Fatalf("rows = %d", total)
	}
	if m := c.next(); m.Event != EventReady {
		t.Fatalf("ready: %+v", m)
	}
}

func TestParseQuerySnapshot(t *testing.T) {
	for raw, want := range map[string]bool{"table=t": false, "table=t&snapshot=1": true, "table=t&snapshot=true": true, "table=t&snapshot=0": false} {
		q, _ := parseRaw(raw)
		req, err := ParseQuery(q)
		if err != nil || req.Snapshot != want {
			t.Errorf("%s: %v %v", raw, req.Snapshot, err)
		}
	}
	q, _ := parseRaw("table=t&snapshot=yes")
	if _, err := ParseQuery(q); !errors.Is(err, ErrInvalid) {
		t.Errorf("err = %v", err)
	}
}

package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"ella.to/sqlite"
	"ella.to/sse"
)

// muxEngine has two tables a client typically watches together.
func muxEngine(t *testing.T, opts ...Option) (*Engine, string) {
	t.Helper()
	e := newEngine(t, nil, opts...)
	mustScript(t, e.DB(), `
		CREATE TABLE cards (id INTEGER PRIMARY KEY, board TEXT, title TEXT);
		CREATE TABLE notes (id INTEGER PRIMARY KEY, owner TEXT, body TEXT, secret TEXT);`)
	mustTrack(t, e, "cards")
	mustTrack(t, e, "notes")
	mustPolicy(t, e, "cards", Policy{Name: "everyone", Roles: []string{"user"}})
	mustPolicy(t, e, "notes", Policy{Name: "own", Roles: []string{"user"}, Rule: Owner("owner"), Columns: []string{"owner", "body"}})
	srv := httptest.NewServer(e.Handler(&JWT{Secret: testSecret}))
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	return e, srv.URL
}

func connectURL(base string, specs ...string) string {
	u := base + "?connect=1"
	if len(specs) > 0 {
		u += "&subs=" + url.QueryEscape("["+strings.Join(specs, ",")+"]")
	}
	return u
}

// connID reads the connected frame.
func connID(t *testing.T, c *sseConn) string {
	t.Helper()
	m := c.next()
	var hello struct{ Conn string }
	if m.Event != EventConnected || json.Unmarshal([]byte(m.Data), &hello) != nil || len(hello.Conn) < 20 {
		t.Fatalf("connected frame = %+v", m)
	}
	return hello.Conn
}

func control(t *testing.T, base, tok string, req string) (int, string) {
	t.Helper()
	r, _ := http.NewRequest("POST", base, strings.NewReader(req))
	r.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(b))
}

// expectFrames reads frames and compares "event id" pairs (id "-" for none).
func expectFrames(t *testing.T, c *sseConn, want ...string) []*sse.Message {
	t.Helper()
	var got []*sse.Message
	for i, w := range want {
		m := c.next()
		got = append(got, m)
		id := m.Id
		if id == "" {
			id = "-"
		}
		if m.Event+" "+id != w && !(strings.HasSuffix(w, " *") && strings.HasPrefix(m.Event+" ", strings.TrimSuffix(w, "*"))) {
			t.Fatalf("frame %d = %q %q (data %s), want %q", i, m.Event, id, m.Data, w)
		}
	}
	return got
}

func TestConnectionCarriesManySubscriptions(t *testing.T) {
	e, base := muxEngine(t)
	script(t, e, `INSERT INTO cards (board, title) VALUES ('b', 'one'); INSERT INTO notes (owner, body) VALUES ('alice', 'mine');`)

	c := dial(t, connectURL(base,
		`{"id":"cards","tables":[{"table":"cards"}],"snapshot":true}`,
		`{"id":"notes","tables":[{"table":"notes","ops":["insert","update"]}]}`,
	), token(t, "alice", "user"), "")
	connID(t, c)
	// a subscription without snapshot is announced at once; a snapshot is
	// written at its cursor's place among the updates
	frames := expectFrames(t, c, "notes:ready -", "cards:snapshot -", "cards:ready 2")
	if !strings.Contains(frames[1].Data, `"title":"one"`) {
		t.Fatalf("snapshot: %s", frames[1].Data)
	}
	if e.Connections() != 1 || e.Subscribers() != 2 {
		t.Fatalf("connections=%d subscribers=%d", e.Connections(), e.Subscribers())
	}

	// one transaction touching both subscriptions: one unit, one closing id
	res := script(t, e, `
		INSERT INTO cards (board, title) VALUES ('b', 'two');
		INSERT INTO notes (owner, body, secret) VALUES ('alice', 'hello', 'hidden');
		INSERT INTO notes (owner, body) VALUES ('bob', 'not for alice');
		INSERT INTO cards (board, title) VALUES ('b', 'three');`)
	frames = expectFrames(t, c, "cards:change -", "cards:change -", "notes:change 6")
	if res.ID != 6 || !strings.Contains(frames[2].Data, `"body":"hello"`) || strings.Contains(frames[2].Data, "hidden") {
		t.Fatalf("unit: %+v (tx %+v)", frames, res)
	}
	// later transactions touching one subscription only
	script(t, e, `UPDATE notes SET body = 'edited' WHERE id = 2`)
	expectFrames(t, c, "notes:change 7")
	script(t, e, `DELETE FROM notes WHERE id = 2`) // ops filter: no deletes for notes
	script(t, e, `DELETE FROM cards WHERE id = 1`)
	expectFrames(t, c, "cards:change 9")
}

func TestConnectionControl(t *testing.T) {
	e, base := muxEngine(t)
	alice := token(t, "alice", "user")
	script(t, e, `INSERT INTO cards (board, title) VALUES ('a', 'a1'), ('b', 'b1');`)

	c := dial(t, connectURL(base), alice, "")
	conn := connID(t, c)

	// add a subscription while the stream is open
	code, body := control(t, base, alice, `{"conn":"`+conn+`","subscribe":[{"id":"board","tables":[{"table":"cards","where":{"board":"eq.a"}}],"snapshot":true}]}`)
	if code != 200 || body != `{"subscribed":[{"id":"board","start":2}]}` {
		t.Fatalf("subscribe: %d %s", code, body)
	}
	frames := expectFrames(t, c, "board:snapshot -", "board:ready 2")
	if !strings.Contains(frames[0].Data, "a1") || strings.Contains(frames[0].Data, "b1") {
		t.Fatalf("filtered snapshot: %s", frames[0].Data)
	}

	// replace it with another filter: a fresh snapshot, nothing from the old one
	code, _ = control(t, base, alice, `{"conn":"`+conn+`","subscribe":[{"id":"board","tables":[{"table":"cards","where":{"board":"eq.b"}}],"snapshot":true}]}`)
	if code != 200 {
		t.Fatalf("replace: %d", code)
	}
	frames = expectFrames(t, c, "board:snapshot -", "board:ready 2")
	if !strings.Contains(frames[0].Data, "b1") || strings.Contains(frames[0].Data, "a1") {
		t.Fatalf("replaced snapshot: %s", frames[0].Data)
	}
	script(t, e, `INSERT INTO cards (board, title) VALUES ('a', 'a2'); INSERT INTO cards (board, title) VALUES ('b', 'b2');`)
	if frames := expectFrames(t, c, "board:change 4"); !strings.Contains(frames[0].Data, "b2") {
		t.Fatalf("after replace: %s", frames[0].Data)
	}

	// unsubscribe: announced, then silence for that subscription
	if code, _ := control(t, base, alice, `{"conn":"`+conn+`","unsubscribe":["board"]}`); code != 200 {
		t.Fatalf("unsubscribe: %d", code)
	}
	expectFrames(t, c, "board:unsubscribed -")
	if e.Subscribers() != 0 {
		t.Fatalf("subscribers = %d", e.Subscribers())
	}

	// a batch is atomic: the forbidden second subscription voids the first
	code, body = control(t, base, alice, `{"conn":"`+conn+`","subscribe":[{"id":"ok","tables":[{"table":"cards"}]},{"id":"bad","tables":[{"table":"notes","where":{"secret":"eq.x"}}]}]}`)
	if code != 403 || !strings.Contains(body, `subscription \"bad\"`) || e.Subscribers() != 0 {
		t.Fatalf("atomic batch: %d %s, subscribers=%d", code, body, e.Subscribers())
	}

	cases := []struct {
		name, tok, body string
		code            int
	}{
		{"unknown connection", alice, `{"conn":"nope","unsubscribe":["x"]}`, 410},
		{"someone else's connection", token(t, "bob", "user"), `{"conn":"` + conn + `","unsubscribe":["x"]}`, 410},
		{"bad id", alice, `{"conn":"` + conn + `","subscribe":[{"id":"has space","tables":[{"table":"cards"}]}]}`, 400},
		{"no table", alice, `{"conn":"` + conn + `","subscribe":[{"id":"x","tables":[]}]}`, 400},
		{"unknown table", alice, `{"conn":"` + conn + `","subscribe":[{"id":"x","tables":[{"table":"nope"}]}]}`, 404},
		{"bad filter", alice, `{"conn":"` + conn + `","subscribe":[{"id":"x","tables":[{"table":"cards","where":{"board":"zz.1"}}]}]}`, 400},
		{"duplicate id", alice, `{"conn":"` + conn + `","subscribe":[{"id":"x","tables":[{"table":"cards"}]},{"id":"x","tables":[{"table":"cards"}]}]}`, 400},
		{"unknown field", alice, `{"conn":"` + conn + `","subscribe":[],"extra":1}`, 400},
		{"not json", alice, `{`, 400},
		{"no token", "", `{"conn":"` + conn + `"}`, 401},
	}
	for _, tc := range cases {
		if code, body := control(t, base, tc.tok, tc.body); code != tc.code {
			t.Errorf("%s: %d %s, want %d", tc.name, code, body, tc.code)
		}
	}
}

func TestConnectionSubscriptionLimit(t *testing.T) {
	_, base := muxEngine(t, WithMaxSubscriptionsPerConnection(2))
	alice := token(t, "alice", "user")
	c := dial(t, connectURL(base, `{"id":"a","tables":[{"table":"cards"}]}`, `{"id":"b","tables":[{"table":"cards"}]}`), alice, "")
	conn := connID(t, c)
	if code, body := control(t, base, alice, `{"conn":"`+conn+`","subscribe":[{"id":"c","tables":[{"table":"cards"}]}]}`); code != 400 || !strings.Contains(body, "at most 2") {
		t.Fatalf("limit: %d %s", code, body)
	}
	// replacing an existing subscription is not an extra one
	if code, _ := control(t, base, alice, `{"conn":"`+conn+`","subscribe":[{"id":"a","tables":[{"table":"notes"}]}]}`); code != 200 {
		t.Fatalf("replace at limit: %d", code)
	}
}

func TestConnectionResumesEachSubscriptionFromItsCursor(t *testing.T) {
	e, base := muxEngine(t)
	alice := token(t, "alice", "user")
	script(t, e, `INSERT INTO cards (title) VALUES ('c1')`)                // 1
	script(t, e, `INSERT INTO notes (owner, body) VALUES ('alice', 'n1')`) // 2
	script(t, e, `INSERT INTO cards (title) VALUES ('c2')`)                // 3
	script(t, e, `INSERT INTO notes (owner, body) VALUES ('alice', 'n2')`) // 4
	waitHead(t, e, 4)

	// cards was seen up to 1, notes up to 4: only c2 is replayed
	c := dial(t, connectURL(base,
		`{"id":"cards","tables":[{"table":"cards"}],"snapshot":true,"since":1}`,
		`{"id":"notes","tables":[{"table":"notes"}],"snapshot":true,"since":4}`,
	), alice, "")
	connID(t, c)
	frames := expectFrames(t, c, "cards:ready -", "notes:ready -", "cards:change 3", "cards:checkpoint 4")
	if !strings.Contains(frames[2].Data, "c2") {
		t.Fatalf("replay: %s", frames[2].Data)
	}

	// a pruned cursor: cache mode gets a snapshot, plain mode a reset
	if _, err := e.PruneUpTo(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	c2 := dial(t, connectURL(base,
		`{"id":"cache","tables":[{"table":"cards"}],"snapshot":true,"since":1}`,
		`{"id":"plain","tables":[{"table":"cards"}],"since":1}`,
	), alice, "")
	connID(t, c2)
	expectFrames(t, c2, "plain:reset -", "cache:snapshot -", "cache:ready 4")
}

func TestConnectionInitialSubscriptionErrors(t *testing.T) {
	_, base := muxEngine(t)
	alice := token(t, "alice", "user")
	for raw, want := range map[string]int{
		`not json`: 400,
		`[{"id":"x","tables":[{"table":"nope"}]}]`:                            404,
		`[{"id":"x","tables":[{"table":"notes","where":{"secret":"eq.1"}}]}]`: 403,
	} {
		req, _ := http.NewRequest("GET", base+"?connect=1&subs="+url.QueryEscape(raw), nil)
		req.Header.Set("Authorization", "Bearer "+alice)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: %d, want %d", raw, resp.StatusCode, want)
		}
	}
	req, _ := http.NewRequest("GET", base+"?connect=1", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Errorf("no token: %d", resp.StatusCode)
	}
}

func TestConnectionLifecycleRunsOncePerClient(t *testing.T) {
	e, base := muxEngine(t)
	var connects, disconnects int
	e.OnClientConnected(func(rc *ReducerContext) error { connects++; return nil })
	e.OnClientDisconnected(func(rc *ReducerContext) error { disconnects++; return nil })

	c := dial(t, connectURL(base,
		`{"id":"a","tables":[{"table":"cards"}]}`,
		`{"id":"b","tables":[{"table":"notes"}]}`,
		`{"id":"c","tables":[{"table":"cards","where":{"board":"eq.x"}}]}`,
	), token(t, "alice", "user"), "")
	connID(t, c)
	expectFrames(t, c, "a:ready -", "b:ready -", "c:ready -")
	c.r.Close()
	deadline := time.Now().Add(2 * time.Second)
	for e.Connections() != 0 || e.Subscribers() != 0 || disconnects != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("connections=%d subscribers=%d disconnects=%d", e.Connections(), e.Subscribers(), disconnects)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if connects != 1 {
		t.Fatalf("connects = %d", connects)
	}
}

func TestConnectionEndsWhenASubscriptionFallsBehind(t *testing.T) {
	e, base := muxEngine(t)
	c := dial(t, connectURL(base, `{"id":"a","tables":[{"table":"cards"}]}`), token(t, "alice", "user"), "")
	first := connID(t, c)
	expectFrames(t, c, "a:ready -")

	// what the hub does to a subscriber whose queue overflows
	e.hub.mu.Lock()
	for s := range e.hub.subs {
		e.hub.removeLocked(s)
		s.fail(ErrSlowConsumer)
		e.hub.touchLocked(s)
	}
	e.hub.wakeConnsLocked()
	e.hub.mu.Unlock()

	// the stream ends; the client reconnects and gets a new connection
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		m := c.next()
		if m.Event == EventConnected {
			if strings.Contains(m.Data, first) {
				t.Fatal("reconnected to the same connection")
			}
			return
		}
	}
	t.Fatal("the connection did not end")
}

func TestSubscriptionSpec(t *testing.T) {
	since := int64(5)
	spec := SubscriptionSpec{ID: "x", Snapshot: true, Since: &since, Tables: []TableSpec{{
		Table: "cards", Ops: []string{"insert"},
		Where: map[string]any{"board": "eq.7", "title": []any{"neq.a", "neq.b"}},
	}}}
	req, err := spec.Request()
	if err != nil || req.Since != 5 || !req.Snapshot || req.Tables[0].Ops != OpInsert || len(req.Tables[0].Where) != 3 {
		t.Fatalf("request = %+v, %v", req, err)
	}
	neg := int64(-1)
	for name, bad := range map[string]SubscriptionSpec{
		"id":     {ID: "a:b", Tables: spec.Tables},
		"since":  {ID: "x", Since: &neg, Tables: spec.Tables},
		"table":  {ID: "x", Tables: []TableSpec{{Table: "bad-name"}}},
		"ops":    {ID: "x", Tables: []TableSpec{{Table: "t", Ops: []string{"upsert"}}}},
		"where":  {ID: "x", Tables: []TableSpec{{Table: "t", Where: map[string]any{"c": 1}}}},
		"list":   {ID: "x", Tables: []TableSpec{{Table: "t", Where: map[string]any{"c": []any{1}}}}},
		"filter": {ID: "x", Tables: []TableSpec{{Table: "t", Where: map[string]any{"c": "eq"}}}},
	} {
		if _, err := bad.Request(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestConnectionNeverSplitsATransactionAcrossSubscriptions(t *testing.T) {
	e, base := muxEngine(t)
	c := dial(t, connectURL(base,
		`{"id":"cards","tables":[{"table":"cards"}]}`,
		`{"id":"notes","tables":[{"table":"notes"}]}`,
	), token(t, "alice", "user"), "")
	connID(t, c)
	expectFrames(t, c, "cards:ready -", "notes:ready -")

	// pause between the queueing of a transaction's parts, so the writer
	// often drains in the middle of a dispatch
	testDispatchHook = func() { time.Sleep(50 * time.Microsecond) }
	// and a slow client: the writer is still busy when the next batch is
	// dispatched, then picks up a pending wake in the middle of it
	testFlushHook = func() { time.Sleep(200 * time.Microsecond) }
	t.Cleanup(func() { testDispatchHook, testFlushHook = nil, nil })

	const n = 300
	ctx := t.Context()
	go func() {
		for i := range n {
			_, err := e.WriteTx(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
				return conn.ExecScript(fmt.Sprintf(`INSERT INTO cards (title) VALUES ('c%d'); INSERT INTO notes (owner, body) VALUES ('alice', 'n%d');`, i, i))
			})
			if err != nil {
				return
			}
		}
	}()
	var unit []string
	for units := 0; units < n; {
		m := c.next()
		if strings.HasSuffix(m.Event, ":checkpoint") {
			continue
		}
		unit = append(unit, m.Event)
		if m.Id == "" {
			continue
		}
		if strings.Join(unit, ",") != "cards:change,notes:change" {
			t.Fatalf("unit %d split or merged across transactions: %v (id %s)", units, unit, m.Id)
		}
		unit = nil
		units++
	}
}

// A control request can close a subscription while the writer is busy with
// it. That ends the subscription, never the connection and the others on it.
func TestConnectionSurvivesClosingWhileWriting(t *testing.T) {
	const (
		cards = `{"id":"cards","tables":[{"table":"cards"}],"snapshot":true}`
		notes = `{"id":"notes","tables":[{"table":"notes"}]}`
	)
	for _, tc := range []struct {
		name  string
		close func(c *connection) error
		want  []string
	}{
		{"unsubscribe", func(c *connection) error {
			c.remove([]string{"cards"})
			return nil
		}, []string{"cards:unsubscribed -"}},
		{"replace", func(c *connection) error {
			v, err := c.newView(context.Background(), "cards", live("cards"))
			if err != nil {
				return err
			}
			return c.add([]*connView{v})
		}, []string{"cards:ready -"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				e    *Engine
				once sync.Once
			)
			result := make(chan error, 1)
			// runs on the writer, between its write and its check of the
			// subscriptions it wrote
			testFlushHook = func() {
				once.Do(func() {
					e.connsMu.Lock()
					var c *connection
					for _, c = range e.conns {
					}
					e.connsMu.Unlock()
					result <- tc.close(c)
				})
			}
			t.Cleanup(func() { testFlushHook = nil })

			var base string
			e, base = muxEngine(t)
			c := dial(t, connectURL(base, cards, notes), token(t, "alice", "user"), "")
			connID(t, c)
			expectFrames(t, c, "notes:ready -", "cards:snapshot -", "cards:ready 0")
			if err := <-result; err != nil {
				t.Fatal(err)
			}
			// a dropped connection would show as another "connected" frame
			expectFrames(t, c, tc.want...)
			script(t, e, `INSERT INTO notes (owner, body) VALUES ('alice', 'still here')`)
			// any id: a checkpoint of "cards" may close the transaction
			expectFrames(t, c, "notes:change *")
		})
	}
}

// The same while the writer replays the history of the closed subscription.
func TestNextUnitSkipsClosedSubscription(t *testing.T) {
	e, _ := muxEngine(t)
	script(t, e, `INSERT INTO cards (board, title) VALUES ('b', 'one')`)
	script(t, e, `INSERT INTO notes (owner, body) VALUES ('alice', 'two')`)

	c := e.openConnection(&Principal{ID: "alice", Roles: []string{"user"}})
	defer c.close()
	var views []*connView
	for _, table := range []string{"cards", "notes"} {
		req := live(table)
		req.Since = 0
		v, err := c.newView(t.Context(), table, req)
		if err != nil {
			t.Fatal(err)
		}
		views = append(views, v)
	}
	if err := c.add(views); err != nil {
		t.Fatal(err)
	}
	// the replay is only needed for what the hub had dispatched already
	for _, v := range views {
		if !v.sub.replaying {
			v.sub.replaying, v.sub.replayNext, v.sub.start = true, 0, 2
		}
	}
	c.remove([]string{"cards"})

	unit, err := nextUnit(t.Context(), views, 2)
	if err != nil {
		t.Fatalf("one closed subscription failed the connection: %v", err)
	}
	if len(unit) != 1 || unit[0].view != "notes" {
		t.Fatalf("unit = %+v", unit)
	}

	// falling behind still ends the connection: the client must resume
	views[1].sub.fail(ErrSlowConsumer)
	views[1].sub.replaying, views[1].sub.replayNext, views[1].sub.start = true, 0, 2
	if _, err := nextUnit(t.Context(), views, 2); !errors.Is(err, ErrSlowConsumer) {
		t.Fatalf("err = %v, want ErrSlowConsumer", err)
	}
}

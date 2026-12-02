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
	"strconv"
	"strings"
	"testing"
	"time"

	"ella.to/sse"
)

func TestParseQuery(t *testing.T) {
	q, _ := url.ParseQuery(`table=messages:insert,update&table=rooms&messages.room_id=eq.42&messages.status=in.(open, closed)` +
		`&messages.deleted_at=is.null&rooms.score=gte.10&since=7&access_token=x`)
	req, err := ParseQuery(q)
	if err != nil {
		t.Fatal(err)
	}
	if req.Since != 7 || len(req.Tables) != 2 {
		t.Fatalf("req = %+v", req)
	}
	msgs, rooms := req.Tables[0], req.Tables[1]
	if msgs.Table != "messages" || msgs.Ops != OpInsert|OpUpdate || len(msgs.Where) != 3 {
		t.Fatalf("messages = %+v", msgs)
	}
	if rooms.Ops != OpAll || len(rooms.Where) != 1 || rooms.Where[0].Op != CmpGte {
		t.Fatalf("rooms = %+v", rooms)
	}
	for _, w := range msgs.Where {
		if w.Column == "status" && fmt.Sprint(w.Values) != "[open closed]" {
			t.Fatalf("in values = %v", w.Values)
		}
	}

	q, _ = url.ParseQuery("table=t")
	if req, err := ParseQuery(q); err != nil || req.Since != -1 {
		t.Fatalf("default since = %d, %v", req.Since, err)
	}
}

func TestParseQueryErrors(t *testing.T) {
	for _, raw := range []string{
		"",                       // no table
		"table=t&table=t",        // duplicate
		"table=t:upsert",         // bad op
		"table=bad-name",         // invalid identifier
		"table=t&since=-1",       // negative since
		"table=t&since=abc",      // bad since
		"table=t&other.col=eq.1", // filter on unsubscribed table
		"table=t&t.col=1",        // missing operator
		"table=t&t.col=like.x",   // unknown operator
		"table=t&t.col=in.1,2",   // in without parens
		"table=t&t.col=in.()",    // empty in
		"table=t&t.col=is.maybe", // bad is value
		"table=t&t.=eq.1",        // empty column
	} {
		q, _ := url.ParseQuery(raw)
		if _, err := ParseQuery(q); !errors.Is(err, ErrInvalid) {
			t.Errorf("%q: err = %v", raw, err)
		}
	}
}

func TestParseFilterIs(t *testing.T) {
	for expr, want := range map[string]Cond{
		"is.null":    {Column: "c", Op: CmpIs},
		"is.NOTNULL": {Column: "c", Op: CmpIs, Negate: true},
		"is.true":    {Column: "c", Op: CmpIs, Value: true},
		"is.false":   {Column: "c", Op: CmpIs, Value: false},
		"eq.a.b":     {Column: "c", Op: CmpEq, Value: "a.b"}, // dots in values survive
	} {
		got, err := ParseFilter("c", expr)
		if err != nil || fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: got %+v, %v", expr, got, err)
		}
	}
}

func TestStatusCode(t *testing.T) {
	for err, want := range map[error]int{
		ErrUnauthorized:                   401,
		fmt.Errorf("x: %w", ErrForbidden): 403,
		ErrUnknownTable:                   404,
		ErrInvalid:                        400,
		&HistoryGoneError{}:               410,
		ErrClosed:                         503,
		context.Canceled:                  408,
		errors.New("boom"):                500,
	} {
		if got := StatusCode(err); got != want {
			t.Errorf("%v: %d want %d", err, got, want)
		}
	}
}

// httpEngine returns an engine with a "msgs" table and a test server.
func httpEngine(t *testing.T, opts ...HandlerOption) (*Engine, string) {
	t.Helper()
	e := newEngine(t, nil)
	mustScript(t, e.DB(), `CREATE TABLE msgs (id INTEGER PRIMARY KEY, owner TEXT, body TEXT, secret TEXT)`)
	mustTrack(t, e, "msgs")
	mustPolicy(t, e, "msgs", Policy{Name: "admin", Roles: []string{"admin"}})
	mustPolicy(t, e, "msgs", Policy{Name: "own", Roles: []string{"user"}, Rule: Owner("owner"), Columns: []string{"owner", "body"}})

	mux := http.NewServeMux()
	mux.Handle("/realtime", e.Handler(&JWT{Secret: testSecret, Anonymous: &Principal{Roles: []string{"anon"}}},
		append([]HandlerOption{WithPing(50 * time.Millisecond)}, opts...)...))
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return e, srv.URL + "/realtime"
}

func token(t *testing.T, sub string, roles ...string) string {
	return sign(t, map[string]any{"sub": sub, "roles": roles, "exp": time.Now().Add(time.Hour).Unix()})
}

type sseConn struct {
	t *testing.T
	r *sse.HttpReceiver
}

func dial(t *testing.T, rawURL, tok string, lastID string) *sseConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	opts := []sse.HttpReceiverOption{sse.WithHttpReceiverContext(ctx), sse.WithHttpReceiverRetry(1, 10*time.Millisecond)}
	if tok != "" {
		opts = append(opts, sse.WithHttpReceiverHeader("Authorization", "Bearer "+tok))
	}
	if lastID != "" {
		opts = append(opts, sse.WithHttpReceiverLastEventID(lastID))
	}
	r, err := sse.CreateHttpReceiver(rawURL, opts...)
	if err != nil {
		t.Fatalf("dial %s: %v", rawURL, err)
	}
	t.Cleanup(func() { r.Close() })
	return &sseConn{t: t, r: r}
}

// next returns the next message with an event name (pings are comments).
func (c *sseConn) next() *sse.Message {
	c.t.Helper()
	for {
		m, err := c.r.Receive()
		if err != nil {
			c.t.Fatalf("receive: %v", err)
		}
		if m.Event != "" {
			return m
		}
	}
}

// change returns the next change event, decoded.
func (c *sseConn) change() (*sse.Message, map[string]any) {
	c.t.Helper()
	for {
		m := c.next()
		if m.Event == EventChange {
			var data map[string]any
			if err := json.Unmarshal([]byte(m.Data), &data); err != nil {
				c.t.Fatal(err)
			}
			return m, data
		}
	}
}

func TestHTTPStream(t *testing.T) {
	e, u := httpEngine(t)
	c := dial(t, u+"?table=msgs", token(t, "root", "admin"), "")
	if m := c.next(); m.Event != EventReady || m.Id != "" || !strings.Contains(m.Data, `"start":0`) {
		t.Fatalf("ready = %+v", m)
	}
	mustExec(t, e, `INSERT INTO msgs (owner, body, secret) VALUES ('alice', 'hi', 's')`)
	m, data := c.change()
	if m.Id != "1" || data["type"] != "INSERT" || data["table"] != "msgs" {
		t.Fatalf("change = %+v", m)
	}
	rec := data["record"].(map[string]any)
	if rec["body"] != "hi" || rec["secret"] != "s" {
		t.Fatalf("record = %v", rec)
	}
}

func TestHTTPRowAndColumnSecurity(t *testing.T) {
	e, u := httpEngine(t)
	alice := dial(t, u+"?table=msgs", token(t, "alice", "user"), "")
	bob := dial(t, u+"?table=msgs", token(t, "bob", "user"), "")
	alice.next() // ready
	bob.next()

	mustExec(t, e, `INSERT INTO msgs (owner, body, secret) VALUES ('alice', 'for alice', 's1')`)
	mustExec(t, e, `INSERT INTO msgs (owner, body, secret) VALUES ('bob', 'for bob', 's2')`)

	_, a := alice.change()
	_, b := bob.change()
	if a["record"].(map[string]any)["body"] != "for alice" || b["record"].(map[string]any)["body"] != "for bob" {
		t.Fatalf("alice=%v bob=%v", a, b)
	}
	if _, leaked := a["record"].(map[string]any)["secret"]; leaked {
		t.Fatal("hidden column leaked to alice")
	}
}

func TestHTTPFiltersFromQuery(t *testing.T) {
	e, u := httpEngine(t)
	c := dial(t, u+"?table=msgs:insert&msgs.body=in.(b,c)", token(t, "root", "admin"), "")
	c.next()
	for _, b := range []string{"a", "b", "c"} {
		mustExec(t, e, `INSERT INTO msgs (owner, body) VALUES ('x', ?)`, b)
	}
	mustExec(t, e, `DELETE FROM msgs`)
	for _, want := range []string{"b", "c"} {
		if _, d := c.change(); d["record"].(map[string]any)["body"] != want {
			t.Fatalf("got %v want %s", d, want)
		}
	}
}

func TestHTTPResumeWithLastEventID(t *testing.T) {
	e, u := httpEngine(t)
	for i := range 5 {
		mustExec(t, e, `INSERT INTO msgs (owner, body) VALUES ('x', ?)`, strconv.Itoa(i))
	}
	waitHead(t, e, 5)
	c := dial(t, u+"?table=msgs", token(t, "root", "admin"), "3")
	c.next() // ready
	for _, want := range []string{"4", "5"} {
		if m, _ := c.change(); m.Id != want {
			t.Fatalf("id = %s want %s", m.Id, want)
		}
	}
	// Last-Event-ID wins over the since query parameter
	c2 := dial(t, u+"?table=msgs&since=0", token(t, "root", "admin"), "4")
	c2.next()
	if m, _ := c2.change(); m.Id != "5" {
		t.Fatalf("id = %s", m.Id)
	}
}

func TestHTTPReconnectResumesAutomatically(t *testing.T) {
	e, u := httpEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// a proxy that cuts every stream after it has carried two changes,
	// standing in for flaky mobile networks
	target, _ := url.Parse(u)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, target.String()+"?"+r.URL.RawQuery, nil)
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), 502)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(resp.StatusCode)
		buf := make([]byte, 1)
		var acc strings.Builder
		for {
			if _, err := resp.Body.Read(buf); err != nil {
				return
			}
			acc.WriteByte(buf[0])
			w.Write(buf)
			if strings.HasSuffix(acc.String(), "\n\n") {
				w.(http.Flusher).Flush()
				if strings.Count(acc.String(), "event: change") >= 2 {
					return // drop the connection
				}
			}
		}
	}))
	defer func() { proxy.CloseClientConnections(); proxy.Close() }()

	r, err := sse.CreateHttpReceiver(proxy.URL+"?table=msgs",
		sse.WithHttpReceiverContext(ctx),
		sse.WithHttpReceiverRetry(5, 10*time.Millisecond),
		sse.WithHttpReceiverHeader("Authorization", "Bearer "+token(t, "root", "admin")))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	go func() {
		for i := range 7 {
			execSQL(ctx, e, `INSERT INTO msgs (owner, body) VALUES ('x', ?)`, strconv.Itoa(i))
			time.Sleep(5 * time.Millisecond)
		}
	}()
	var ids []string
	for len(ids) < 7 {
		m, err := r.Receive()
		if err != nil {
			t.Fatalf("after %v: %v", ids, err)
		}
		if m.Event == EventChange {
			ids = append(ids, m.Id)
		}
	}
	if strings.Join(ids, ",") != "1,2,3,4,5,6,7" {
		t.Fatalf("ids = %v (lost or duplicated changes across reconnects)", ids)
	}
}

func TestHTTPResetWhenHistoryIsGone(t *testing.T) {
	e, u := httpEngine(t)
	for range 3 {
		mustExec(t, e, `INSERT INTO msgs (owner) VALUES ('x')`)
	}
	waitHead(t, e, 3)
	if _, err := e.PruneUpTo(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	c := dial(t, u+"?table=msgs&since=1", token(t, "root", "admin"), "")
	m := c.next()
	if m.Event != EventReset || !strings.Contains(m.Data, `"pruned_upto":2`) {
		t.Fatalf("got %+v", m)
	}
}

func TestHTTPErrors(t *testing.T) {
	_, u := httpEngine(t)
	admin := token(t, "root", "admin")
	expired := sign(t, map[string]any{"sub": "x", "exp": time.Now().Add(-time.Hour).Unix()})
	cases := []struct {
		name, query, token string
		method             string
		want               int
	}{
		{"bad token", "?table=msgs", "garbage", "GET", 401},
		{"expired", "?table=msgs", expired, "GET", 401},
		{"anon has no policy", "?table=msgs", "", "GET", 403},
		{"filter on hidden column", "?table=msgs&msgs.secret=eq.x", token(t, "u", "user"), "GET", 403},
		{"unknown table", "?table=nope", admin, "GET", 404},
		{"missing table", "", admin, "GET", 400},
		{"bad filter", "?table=msgs&msgs.body=zz.1", admin, "GET", 400},
		{"future cursor via header", "?table=msgs", admin, "GET", 200}, // reset event, see below
		{"post", "?table=msgs", admin, "POST", 405},
	}
	for _, c := range cases {
		req, _ := http.NewRequest(c.method, u+c.query, nil)
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}
		if strings.HasPrefix(c.name, "future") {
			req.Header.Set("Last-Event-ID", "999")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		resp, err := http.DefaultClient.Do(req.WithContext(ctx))
		if err != nil {
			cancel()
			t.Fatalf("%s: %v", c.name, err)
		}
		if resp.StatusCode != c.want {
			body, _ := io.ReadAll(resp.Body)
			t.Errorf("%s: status %d want %d (%s)", c.name, resp.StatusCode, c.want, body)
		}
		if c.want == 401 && resp.Header.Get("WWW-Authenticate") == "" {
			t.Errorf("%s: missing WWW-Authenticate", c.name)
		}
		if c.want == 200 {
			body, _ := io.ReadAll(resp.Body) // the stream ends right after the reset
			if !strings.Contains(string(body), "event: reset") {
				t.Errorf("%s: body = %q", c.name, body)
			}
		}
		resp.Body.Close()
		cancel()
	}
	// a malformed Last-Event-ID is a client error
	req, _ := http.NewRequest("GET", u+"?table=msgs", nil)
	req.Header.Set("Authorization", "Bearer "+admin)
	req.Header.Set("Last-Event-ID", "abc")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Errorf("bad Last-Event-ID: %d", resp.StatusCode)
	}
}

func TestHTTPOnConnectHook(t *testing.T) {
	// a multi-tenant server can force filters the client cannot remove
	e, u := httpEngine(t, WithOnConnect(func(r *http.Request, p *Principal, req *Request) error {
		if r.URL.Query().Get("deny") != "" {
			return fmt.Errorf("%w: denied by hook", ErrForbidden)
		}
		for i := range req.Tables {
			req.Tables[i].Where = append(req.Tables[i].Where, Cond{Column: "owner", Op: CmpEq, Value: "tenant-a"})
		}
		return nil
	}))
	c := dial(t, u+"?table=msgs", token(t, "root", "admin"), "")
	c.next()
	mustExec(t, e, `INSERT INTO msgs (owner) VALUES ('tenant-b')`)
	mustExec(t, e, `INSERT INTO msgs (owner) VALUES ('tenant-a')`)
	if m, _ := c.change(); m.Id != "2" {
		t.Fatalf("id = %s", m.Id)
	}

	req, _ := http.NewRequest("GET", u+"?table=msgs&deny=1", nil)
	req.Header.Set("Authorization", "Bearer "+token(t, "root", "admin"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestHTTPClientDisconnectUnsubscribes(t *testing.T) {
	e, u := httpEngine(t)
	c := dial(t, u+"?table=msgs", token(t, "root", "admin"), "")
	c.next()
	if n := e.Subscribers(); n != 1 {
		t.Fatalf("subscribers = %d", n)
	}
	c.r.Close()
	deadline := time.Now().Add(2 * time.Second)
	for e.Subscribers() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("subscription leaked after client disconnect")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestHTTPEngineCloseEndsStreams(t *testing.T) {
	e, u := httpEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", u+"?table=msgs", nil)
	req.Header.Set("Authorization", "Bearer "+token(t, "root", "admin"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	e.Close()
	// the body ends instead of hanging
	if _, err := io.ReadAll(resp.Body); err != nil && ctx.Err() != nil {
		t.Fatalf("stream did not end: %v", err)
	}
}

func TestHTTPStreamEndsWhenTokenExpires(t *testing.T) {
	_, u := httpEngine(t)
	exp := time.Now().Add(1500 * time.Millisecond).Unix()
	tok := sign(t, map[string]any{"sub": "root", "roles": []string{"admin"}, "exp": exp})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", u+"?table=msgs", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	io.ReadAll(resp.Body) // returns once the server ends the stream
	if ctx.Err() != nil {
		t.Fatal("stream outlived its token")
	}
	if time.Now().Unix() < exp {
		t.Fatal("stream ended before the token expired")
	}
}

func TestHTTPMaxSubscribers(t *testing.T) {
	e := newEngine(t, nil, WithMaxSubscribers(1))
	mustScript(t, e.DB(), `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	mustTrack(t, e, "t")
	mustPolicy(t, e, "t", Policy{Roles: []string{"admin"}})
	mustSubscribe(t, e, admin, live("t"))
	_, err := e.Subscribe(t.Context(), admin, live("t"))
	if !errors.Is(err, ErrTooManySubscribers) || StatusCode(err) != 503 {
		t.Fatalf("err = %v", err)
	}
}

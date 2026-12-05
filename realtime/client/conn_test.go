package client_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
	"ella.to/sqlite/realtime/client"
)

// ledger has two tables that one reducer always changes together.
func ledger(t *testing.T) (*realtime.Engine, string, string) {
	t.Helper()
	ctx := t.Context()
	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(t.TempDir(), "db")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(sqlite.RunScript(ctx, db, `
		CREATE TABLE orders (id INTEGER PRIMARY KEY, owner TEXT, item TEXT);
		CREATE TABLE payments (id INTEGER PRIMARY KEY, owner TEXT, order_id INTEGER, amount INTEGER);
		CREATE TABLE notices (id INTEGER PRIMARY KEY, owner TEXT, text TEXT);`))
	e, err := realtime.New(ctx, db, realtime.WithLogger(slog.New(slog.DiscardHandler)))
	check(err)
	t.Cleanup(func() { e.Close() })
	for _, tb := range []string{"orders", "payments", "notices"} {
		check(e.Track(ctx, tb))
		check(e.AddPolicy(tb, realtime.Policy{Roles: []string{"user"}, Rule: realtime.Owner("owner")}))
	}
	check(realtime.Reducer(e, "buy", func(rc *realtime.ReducerContext, in struct{ Item string }) error {
		if err := rc.Exec(`INSERT INTO orders (owner, item) VALUES (?, ?)`, rc.Sender.ID, in.Item); err != nil {
			return err
		}
		return rc.Exec(`INSERT INTO payments (owner, order_id, amount) VALUES (?, last_insert_rowid(), 10)`, rc.Sender.ID)
	}, realtime.AllowRoles("user")))
	check(realtime.Reducer(e, "notify", func(rc *realtime.ReducerContext, in struct{ Text string }) error {
		return rc.Exec(`INSERT INTO notices (owner, text) VALUES (?, ?)`, rc.Sender.ID, in.Text)
	}, realtime.AllowRoles("user")))

	mux := http.NewServeMux()
	auth := &realtime.JWT{Secret: secret}
	mux.Handle("/realtime", e.Handler(auth)) // GET streams, POST controls connections
	mux.Handle("POST /call/{reducer}", e.CallHandler(auth))
	srv := httptest.NewServer(mux)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	return e, srv.URL + "/realtime", srv.URL + "/call"
}

func userToken(t *testing.T, user string) string {
	tok, err := realtime.SignJWT(secret, map[string]any{"sub": user, "roles": []string{"user"}})
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestConnCarriesManyCaches(t *testing.T) {
	e, stream, callURL := ledger(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tok := userToken(t, "alice")
	if _, err := client.Call(ctx, callURL, "buy", map[string]string{"Item": "book"}, client.WithToken(tok)); err != nil {
		t.Fatal(err)
	}

	conn, err := client.Connect(ctx, stream, client.WithToken(tok), client.WithCallURL(callURL))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// orders and payments always change together: inside any callback of
	// a transaction both caches already have it
	var mismatches atomic.Int64
	var po, pp atomic.Pointer[client.Cache] // read by callbacks on the connection goroutine
	consistent := func(c *client.Cache, cursor int64) {
		o, p := po.Load(), pp.Load()
		if o != nil && p != nil && o.Len("orders") != p.Len("payments") {
			mismatches.Add(1)
		}
	}
	orders, err := conn.Open(ctx, "orders", client.NewQuery().Table("orders"), client.OnTx(consistent))
	if err != nil {
		t.Fatal(err)
	}
	po.Store(orders)
	payments, err := conn.Open(ctx, "payments", client.NewQuery().Table("payments"), client.OnTx(consistent))
	if err != nil {
		t.Fatal(err)
	}
	pp.Store(payments)
	if orders.Len("orders") != 1 || payments.Len("payments") != 1 {
		t.Fatalf("snapshots: %d %d", orders.Len("orders"), payments.Len("payments"))
	}
	if e.Connections() != 1 || e.Subscribers() != 2 {
		t.Fatalf("server: connections=%d subscribers=%d, want 1 stream for 2 subscriptions", e.Connections(), e.Subscribers())
	}

	// Conn.Call waits for every cache
	for i := range 20 {
		if _, err := conn.Call(ctx, "buy", map[string]string{"Item": fmt.Sprint("item", i)}); err != nil {
			t.Fatal(err)
		}
	}
	if orders.Len("orders") != 21 || payments.Len("payments") != 21 {
		t.Fatalf("after calls: %d %d", orders.Len("orders"), payments.Len("payments"))
	}
	if n := mismatches.Load(); n != 0 {
		t.Fatalf("%d callbacks saw one cache ahead of the other", n)
	}

	// add a third subscription later, then drop it: the others keep going
	notices, err := conn.Open(ctx, "notices", client.NewQuery().Table("notices"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := notices.Call(ctx, "notify", map[string]string{"Text": "hi"}); err != nil {
		t.Fatal(err)
	}
	if notices.Len("notices") != 1 || e.Subscribers() != 3 {
		t.Fatalf("notices=%d subscribers=%d", notices.Len("notices"), e.Subscribers())
	}
	if err := notices.Close(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(notices.Err(), client.ErrUnsubscribed) {
		t.Fatalf("closed cache err = %v", notices.Err())
	}
	waitFor(t, func() bool { return e.Subscribers() == 2 })
	if _, err := conn.Call(ctx, "buy", map[string]string{"Item": "pen"}); err != nil {
		t.Fatal(err)
	}
	if orders.Len("orders") != 22 || e.Connections() != 1 {
		t.Fatalf("after unsubscribe: orders=%d connections=%d", orders.Len("orders"), e.Connections())
	}
}

func TestConnReusesSubscriptionIDs(t *testing.T) {
	_, stream, callURL := ledger(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	tok := userToken(t, "alice")
	conn, err := client.Connect(ctx, stream, client.WithToken(tok), client.WithCallURL(callURL))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// close and reopen the same id over and over, with writes in between:
	// leftovers of the old subscription must never reach the new one
	for i := range 25 {
		c, err := conn.Open(ctx, "orders", client.NewQuery().Table("orders"))
		if err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
		if c.Len("orders") != i {
			t.Fatalf("round %d: %d orders", i, c.Len("orders"))
		}
		if _, err := c.Call(ctx, "buy", map[string]string{"Item": fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConnOpenErrors(t *testing.T) {
	_, stream, _ := ledger(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := client.Connect(ctx, stream, client.WithToken(userToken(t, "alice")))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, err := conn.Open(ctx, "bad id", client.NewQuery().Table("orders")); err == nil {
		t.Fatal("bad id accepted")
	}
	if _, err := conn.Open(ctx, "x", client.NewQuery()); err == nil {
		t.Fatal("subscription without table accepted")
	}
	_, err = conn.Open(ctx, "x", client.NewQuery().Table("nope"))
	if ce, ok := errors.AsType[*client.CallError](err); !ok || ce.Status != 404 {
		t.Fatalf("unknown table: %v", err)
	}
	if _, err := conn.Open(ctx, "orders", client.NewQuery().Table("orders")); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Open(ctx, "orders", client.NewQuery().Table("orders")); err == nil {
		t.Fatal("duplicate subscription accepted")
	}

	// a stream for a principal without any policy is refused up front
	bad, err := realtime.SignJWT(secret, map[string]any{"sub": "x", "roles": []string{"guest"}})
	if err != nil {
		t.Fatal(err)
	}
	guest, err := client.Connect(ctx, stream, client.WithToken(bad))
	if err != nil {
		t.Fatal(err) // the connection itself is fine
	}
	defer guest.Close()
	_, err = guest.Open(ctx, "orders", client.NewQuery().Table("orders"))
	if ce, ok := errors.AsType[*client.CallError](err); !ok || ce.Status != 403 {
		t.Fatalf("guest: %v", err)
	}
}

// TestConnResumesThroughDroppedConnections cuts the stream every few
// frames; each subscription must resume from its own cursor and the caches
// must end equal to the database.
func TestConnResumesThroughDroppedConnections(t *testing.T) {
	e, stream, callURL := ledger(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	target, _ := url.Parse(stream)
	var connections atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, target.String()+"?"+r.URL.RawQuery, r.Body)
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), 502)
			return
		}
		defer resp.Body.Close()
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		if r.Method != http.MethodGet {
			buf := make([]byte, 64<<10)
			n, _ := resp.Body.Read(buf)
			w.Write(buf[:n])
			return
		}
		connections.Add(1)
		buf := make([]byte, 1)
		var frames int
		var prev byte
		for {
			if _, err := resp.Body.Read(buf); err != nil {
				return
			}
			w.Write(buf)
			if buf[0] == '\n' && prev == '\n' {
				w.(http.Flusher).Flush()
				if frames++; frames >= 7 {
					return // cut, often in the middle of a unit
				}
			}
			prev = buf[0]
		}
	}))
	defer func() { proxy.CloseClientConnections(); proxy.Close() }()

	tok := userToken(t, "alice")
	conn, err := client.Connect(ctx, proxy.URL, client.WithToken(tok), client.WithRetry(100, 5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// orders and payments change together: no callback may see them apart,
	// however the stream is cut and resumed
	var po, pp atomic.Pointer[client.Cache]
	var mismatches atomic.Int64
	consistent := func(c *client.Cache, cursor int64) {
		o, p := po.Load(), pp.Load()
		if o != nil && p != nil && o.Len("orders") != p.Len("payments") {
			mismatches.Add(1)
		}
	}
	open := func(id string) *client.Cache {
		for {
			c, err := conn.Open(ctx, id, client.NewQuery().Table(id), client.OnTx(consistent))
			if err == nil {
				return c
			}
			if ctx.Err() != nil {
				t.Fatalf("open %s: %v", id, err)
			}
			// a cut can land on the snapshot; the reconnect retries it,
			// but Open may also see the connection drop: try again
			time.Sleep(10 * time.Millisecond)
		}
	}
	orders := open("orders")
	po.Store(orders)
	payments := open("payments")
	pp.Store(payments)

	var last client.TxResult
	for i := range 40 {
		last, err = client.Call(ctx, callURL, "buy", map[string]string{"Item": fmt.Sprint(i)}, client.WithToken(tok))
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []*client.Cache{orders, payments} {
		if err := c.WaitFor(ctx, last.ID); err != nil {
			t.Fatalf("cache stuck at %d: %v", c.Cursor(), err)
		}
	}
	if connections.Load() < 3 {
		t.Fatalf("expected reconnects, got %d connections", connections.Load())
	}

	var want []string
	e.DB().Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `SELECT item FROM orders ORDER BY id`)
		if err != nil {
			return err
		}
		for {
			ok, err := stmt.Step()
			if err != nil || !ok {
				return err
			}
			want = append(want, stmt.ColumnText(0))
		}
	})
	var got []string
	rows, _ := client.Rows[struct{ Item string }](orders, "orders")
	for _, r := range rows {
		got = append(got, r.Item)
	}
	if !slices.Equal(got, want) || payments.Len("payments") != len(want) {
		t.Fatalf("diverged after %d connections:\n got  %v (%d payments)\n want %v", connections.Load(), got, payments.Len("payments"), want)
	}
	if n := mismatches.Load(); n != 0 {
		t.Fatalf("%d callbacks saw orders and payments apart", n)
	}
	t.Logf("converged through %d connections", connections.Load())
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

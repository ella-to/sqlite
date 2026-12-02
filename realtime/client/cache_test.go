package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
	"ella.to/sqlite/realtime/client"
)

type Card struct {
	ID    int64  `json:"id"`
	Board string `json:"board"`
	Title string `json:"title"`
	Pos   int    `json:"pos"`
}

// board sets up a kanban style table with reducers and returns the stream
// and call endpoints.
func board(t *testing.T) (*realtime.Engine, string, string) {
	t.Helper()
	ctx := t.Context()
	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(t.TempDir(), "db")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := sqlite.RunScript(ctx, db, `CREATE TABLE cards (id INTEGER PRIMARY KEY, board TEXT, title TEXT, pos INTEGER)`); err != nil {
		t.Fatal(err)
	}
	e, err := realtime.New(ctx, db, realtime.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(e.Track(ctx, "cards"))
	check(e.AddPolicy("cards", realtime.Policy{Roles: []string{"user"}, Rule: realtime.Eq("board", realtime.Claim("board"))}))
	check(realtime.Reducer(e, "add", func(rc *realtime.ReducerContext, in struct{ Title string }) error {
		if in.Title == "" {
			return realtime.Reject("title required")
		}
		return rc.Exec(`INSERT INTO cards (board, title, pos) VALUES (?, ?, (SELECT coalesce(max(pos), 0) + 1 FROM cards WHERE board = ?))`,
			rc.Sender.Claim("board"), in.Title, rc.Sender.Claim("board"))
	}, realtime.AllowRoles("user")))
	check(realtime.Reducer(e, "rename", func(rc *realtime.ReducerContext, in struct {
		ID    int64
		Title string
	}) error {
		return rc.Exec(`UPDATE cards SET title = ? WHERE id = ? AND board = ?`, in.Title, in.ID, rc.Sender.Claim("board"))
	}, realtime.AllowRoles("user")))
	check(realtime.Reducer(e, "remove", func(rc *realtime.ReducerContext, in struct{ ID int64 }) error {
		return rc.Exec(`DELETE FROM cards WHERE id = ? AND board = ?`, in.ID, rc.Sender.Claim("board"))
	}, realtime.AllowRoles("user")))
	// swap two cards: one transaction, two updates
	check(realtime.Reducer(e, "swap", func(rc *realtime.ReducerContext, in struct{ A, B int64 }) error {
		var posA, posB int64
		if err := rc.QueryRow(`SELECT pos FROM cards WHERE id = ?`, []any{in.A}, &posA); err != nil {
			return realtime.Reject("no card %d", in.A)
		}
		if err := rc.QueryRow(`SELECT pos FROM cards WHERE id = ?`, []any{in.B}, &posB); err != nil {
			return realtime.Reject("no card %d", in.B)
		}
		if err := rc.Exec(`UPDATE cards SET pos = ? WHERE id = ?`, posB, in.A); err != nil {
			return err
		}
		return rc.Exec(`UPDATE cards SET pos = ? WHERE id = ?`, posA, in.B)
	}, realtime.AllowRoles("user")))

	mux := http.NewServeMux()
	auth := &realtime.JWT{Secret: secret}
	mux.Handle("GET /realtime", e.Handler(auth))
	mux.Handle("POST /call/{reducer}", e.CallHandler(auth))
	srv := httptest.NewServer(mux)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	return e, srv.URL + "/realtime", srv.URL + "/call"
}

func boardToken(t *testing.T, user, boardName string) string {
	tok, err := realtime.SignJWT(secret, map[string]any{"sub": user, "roles": []string{"user"}, "board": boardName})
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

type recorder struct {
	mu  sync.Mutex
	log []string
}

func (r *recorder) add(format string, args ...any) {
	r.mu.Lock()
	r.log = append(r.log, fmt.Sprintf(format, args...))
	r.mu.Unlock()
}

func (r *recorder) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.log
	r.log = nil
	return out
}

func title(row json.RawMessage) string {
	var c Card
	json.Unmarshal(row, &c)
	return c.Title
}

func TestCacheSnapshotCallbacksAndOwnWrites(t *testing.T) {
	_, stream, callURL := board(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// bob prepares two cards before alice connects
	bob := boardToken(t, "bob", "team")
	for _, title := range []string{"design", "build"} {
		if _, err := client.Call(ctx, callURL, "add", map[string]string{"Title": title}, client.WithToken(bob)); err != nil {
			t.Fatal(err)
		}
	}

	rec := &recorder{}
	cache, err := client.Open(ctx, stream, client.NewQuery().Table("cards"),
		client.WithToken(boardToken(t, "alice", "team")),
		client.WithCallURL(callURL),
		client.OnInsert(func(table string, row json.RawMessage) { rec.add("insert %s", title(row)) }),
		client.OnUpdate(func(table string, old, new json.RawMessage) { rec.add("update %s->%s", title(old), title(new)) }),
		client.OnDelete(func(table string, row json.RawMessage) { rec.add("delete %s", title(row)) }),
		client.OnTx(func(_ *client.Cache, cursor int64) { rec.add("tx %d", cursor) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	// the snapshot is applied before Open returns
	cards, err := client.Rows[Card](cache, "cards")
	if err != nil || len(cards) != 2 || cards[0].Title != "design" || cards[1].Pos != 2 {
		t.Fatalf("snapshot rows = %+v, %v", cards, err)
	}
	if got := rec.take(); !slices.Equal(got, []string{"insert design", "insert build", "tx 2"}) {
		t.Fatalf("snapshot callbacks = %v", got)
	}

	// read your own writes: Call returns once the cache has the change
	res, err := cache.Call(ctx, "add", map[string]string{"Title": "ship"})
	if err != nil {
		t.Fatal(err)
	}
	if row, ok := cache.Get("cards", 3); !ok || title(row) != "ship" || cache.Cursor() < res.ID {
		t.Fatalf("own write not visible: %s %v cursor=%d", row, ok, cache.Cursor())
	}

	// a transaction touching two rows is applied atomically
	if _, err := cache.Call(ctx, "swap", map[string]int64{"A": 1, "B": 3}); err != nil {
		t.Fatal(err)
	}
	cards, _ = client.Rows[Card](cache, "cards")
	if cards[0].Pos != 3 || cards[2].Pos != 1 {
		t.Fatalf("after swap: %+v", cards)
	}
	if _, err := cache.Call(ctx, "remove", map[string]int64{"ID": 2}); err != nil {
		t.Fatal(err)
	}
	if cache.Len("cards") != 2 {
		t.Fatalf("len = %d", cache.Len("cards"))
	}
	got := rec.take()
	want := []string{"insert ship", "tx 3", "update design->design", "update ship->ship", "tx 5", "delete build", "tx 6"}
	if !slices.Equal(got, want) {
		t.Fatalf("callbacks = %v\nwant       %v", got, want)
	}

	// another board's cards never show up
	if _, err := client.Call(ctx, callURL, "add", map[string]string{"Title": "secret"}, client.WithToken(boardToken(t, "eve", "other"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Call(ctx, "rename", map[string]any{"ID": 1, "Title": "Design"}); err != nil {
		t.Fatal(err)
	}
	for _, c := range cache.Rows("cards") {
		if strings.Contains(string(c), "secret") {
			t.Fatal("row of another board leaked into the cache")
		}
	}

	// reducer errors come back as CallError
	_, err = cache.Call(ctx, "add", map[string]string{"Title": ""})
	if ce, ok := errors.AsType[*client.CallError](err); !ok || ce.Status != 400 || ce.Message != "title required" {
		t.Fatalf("err = %v", err)
	}
}

// TestCacheConvergesThroughDroppedConnections cuts the stream every few
// frames, often in the middle of a transaction, and checks that the cache
// ends up exactly equal to the database, never applying half a transaction.
func TestCacheConvergesThroughDroppedConnections(t *testing.T) {
	e, stream, callURL := board(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	target, _ := url.Parse(stream)
	var drops sync.WaitGroup
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		drops.Add(1)
		defer drops.Done()
		req, _ := http.NewRequestWithContext(r.Context(), "GET", target.String()+"?"+r.URL.RawQuery, nil)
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
		var frames int
		var prev byte
		for {
			if _, err := resp.Body.Read(buf); err != nil {
				return
			}
			w.Write(buf)
			if buf[0] == '\n' && prev == '\n' {
				w.(http.Flusher).Flush()
				if frames++; frames >= 5 {
					return // cut the connection, possibly mid transaction
				}
			}
			prev = buf[0]
		}
	}))
	defer func() { proxy.CloseClientConnections(); proxy.Close() }()

	tok := boardToken(t, "alice", "team")
	var applied sync.Mutex
	partial := false
	cache, err := client.Open(ctx, proxy.URL, client.NewQuery().Table("cards"),
		client.WithToken(tok), client.WithRetry(50, 5*time.Millisecond),
		client.OnTx(func(*client.Cache, int64) {}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	// every swap must be seen whole: positions stay a permutation
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			cards, _ := client.Rows[Card](cache, "cards")
			seen := map[int]bool{}
			for _, c := range cards {
				if seen[c.Pos] {
					applied.Lock()
					partial = true
					applied.Unlock()
				}
				seen[c.Pos] = true
			}
		}
	}()

	call := func(name string, args any) {
		t.Helper()
		if _, err := client.Call(ctx, callURL, name, args, client.WithToken(tok)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 6 {
		call("add", map[string]string{"Title": fmt.Sprint("card", i)})
	}
	for i := range 30 {
		call("swap", map[string]int64{"A": int64(i%6 + 1), "B": int64((i+2)%6 + 1)})
		if i%7 == 0 {
			call("rename", map[string]any{"ID": i%6 + 1, "Title": fmt.Sprint("renamed", i)})
		}
	}
	res, err := client.Call(ctx, callURL, "remove", map[string]int64{"ID": 6}, client.WithToken(tok))
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.WaitFor(ctx, res.ID); err != nil {
		t.Fatalf("cache stuck at %d: %v", cache.Cursor(), err)
	}
	close(stop)

	var want []Card
	err = e.DB().Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `SELECT id, board, title, pos FROM cards ORDER BY id`)
		if err != nil {
			return err
		}
		for {
			ok, err := stmt.Step()
			if err != nil || !ok {
				return err
			}
			want = append(want, Card{stmt.ColumnInt64(0), stmt.ColumnText(1), stmt.ColumnText(2), int(stmt.ColumnInt64(3))})
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := client.Rows[Card](cache, "cards")
	if !slices.Equal(got, want) {
		t.Fatalf("cache diverged:\n got  %+v\n want %+v", got, want)
	}
	applied.Lock()
	defer applied.Unlock()
	if partial {
		t.Fatal("a reader observed half of a swap transaction")
	}
}

func TestCacheRecoversFromPrunedCursor(t *testing.T) {
	e, stream, callURL := board(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tok := boardToken(t, "alice", "team")
	for i := range 3 {
		if _, err := client.Call(ctx, callURL, "add", map[string]string{"Title": fmt.Sprint(i)}, client.WithToken(tok)); err != nil {
			t.Fatal(err)
		}
	}
	for e.Head() < 3 {
		e.Notify()
		time.Sleep(time.Millisecond)
	}
	if _, err := e.PruneUpTo(ctx, 3); err != nil {
		t.Fatal(err)
	}
	// a cursor persisted long ago: the server answers with a new snapshot
	cache, err := client.Open(ctx, stream, client.NewQuery().Table("cards"), client.WithToken(tok), client.WithLastEventID(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	if cache.Len("cards") != 3 || cache.Cursor() != 3 {
		t.Fatalf("len=%d cursor=%d", cache.Len("cards"), cache.Cursor())
	}
}

func TestCallWithoutCallURL(t *testing.T) {
	_, stream, _ := board(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cache, err := client.Open(ctx, stream, nil, client.WithToken(boardToken(t, "a", "b")))
	if err == nil {
		defer cache.Close()
		t.Fatal("subscribing to no table should fail")
	}
	cache, err = client.Open(ctx, stream, client.NewQuery().Table("cards"), client.WithToken(boardToken(t, "a", "b")))
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	if _, err := cache.Call(ctx, "add", nil); err == nil || !strings.Contains(err.Error(), "WithCallURL") {
		t.Fatalf("err = %v", err)
	}
}

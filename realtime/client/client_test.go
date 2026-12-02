package client_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"ella.to/sqlite"
	"ella.to/sse"

	realtime "ella.to/sqlite/realtime"
	"ella.to/sqlite/realtime/client"
)

var secret = []byte("client-test-secret-0123456789abcdef")

type Todo struct {
	ID    int64  `json:"id"`
	Owner string `json:"owner"`
	Title string `json:"title"`
	Done  int    `json:"done"`
}

func setup(t *testing.T) (*realtime.Engine, string) {
	t.Helper()
	ctx := t.Context()
	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(t.TempDir(), "db")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := sqlite.RunScript(ctx, db, `CREATE TABLE todos (id INTEGER PRIMARY KEY, owner TEXT, title TEXT, done INTEGER DEFAULT 0)`); err != nil {
		t.Fatal(err)
	}
	e, err := realtime.New(ctx, db, realtime.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	if err := e.Track(ctx, "todos"); err != nil {
		t.Fatal(err)
	}
	if err := e.AddPolicy("todos", realtime.Policy{Roles: []string{"user"}, Rule: realtime.Owner("owner")}); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(e.Handler(&realtime.JWT{Secret: secret}))
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	return e, srv.URL
}

func tok(t *testing.T, sub string) string {
	s, err := realtime.SignJWT(secret, map[string]any{"sub": sub, "roles": []string{"user"}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func insert(t *testing.T, e *realtime.Engine, owner, title string) {
	t.Helper()
	err := e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `INSERT INTO todos (owner, title) VALUES (?, ?)`, owner, title)
		if err != nil {
			return err
		}
		_, err = stmt.Step()
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStreamDecodesChanges(t *testing.T) {
	e, url := setup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx, url, client.NewQuery().Table("todos", "insert"), client.WithToken(tok(t, "alice")))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	ready, err := stream.Next()
	if err != nil || ready.Kind != "ready" {
		t.Fatalf("ready = %+v, %v", ready, err)
	}
	insert(t, e, "bob", "not mine")
	insert(t, e, "alice", "buy milk")

	ev, err := stream.NextChange()
	if err != nil {
		t.Fatal(err)
	}
	todo, err := client.Decode[Todo](ev)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Type != "INSERT" || ev.Table != "todos" || todo.Title != "buy milk" || todo.Owner != "alice" {
		t.Fatalf("event %+v todo %+v", ev, todo)
	}
	if stream.Cursor() != ev.ID || ev.Time().IsZero() {
		t.Fatalf("cursor = %d id = %d", stream.Cursor(), ev.ID)
	}
}

func TestStreamFiltersAndResume(t *testing.T) {
	e, url := setup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, title := range []string{"a", "b", "c"} {
		insert(t, e, "alice", title)
	}

	// resume after change 1, only titles b and c
	stream, err := client.Subscribe(ctx, url,
		client.NewQuery().Table("todos").Where("todos", "title", "in", "b", "c").Since(1),
		client.WithTokenFunc(func() string { return tok(t, "alice") }))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	for _, want := range []string{"b", "c"} {
		ev, err := stream.NextChange()
		if err != nil {
			t.Fatal(err)
		}
		if todo, _ := client.Decode[Todo](ev); todo.Title != want {
			t.Fatalf("got %q want %q", todo.Title, want)
		}
	}

	// a stream restarted from a persisted cursor continues from there
	cursor := stream.Cursor()
	stream.Close()
	insert(t, e, "alice", "d")
	again, err := client.Subscribe(ctx, url, client.NewQuery().Table("todos"),
		client.WithToken(tok(t, "alice")), client.WithLastEventID(cursor))
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	ev, err := again.NextChange()
	if err != nil {
		t.Fatal(err)
	}
	if todo, _ := client.Decode[Todo](ev); todo.Title != "d" {
		t.Fatalf("got %q", todo.Title)
	}
}

func TestStreamReset(t *testing.T) {
	e, url := setup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	insert(t, e, "alice", "a")
	insert(t, e, "alice", "b")
	insert(t, e, "alice", "c")
	for e.Head() < 3 {
		e.Notify()
		time.Sleep(time.Millisecond)
	}
	if _, err := e.PruneUpTo(ctx, 3); err != nil { // keeps the newest: prunes 1-2
		t.Fatal(err)
	}
	stream, err := client.Subscribe(ctx, url, client.NewQuery().Table("todos"),
		client.WithToken(tok(t, "alice")), client.WithLastEventID(1))
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Next()
	var reset *client.ResetError
	if !errors.As(err, &reset) || !errors.Is(err, client.ErrReset) || reset.PrunedUpTo != 2 {
		t.Fatalf("err = %v", err)
	}
}

func TestStreamAuthError(t *testing.T) {
	_, url := setup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := client.Subscribe(ctx, url, client.NewQuery().Table("todos"), client.WithToken("bad"), client.WithRetry(1, 0))
	if err == nil {
		_, err = stream.Next()
	}
	var se *sse.StatusError
	if !errors.As(err, &se) || se.Code != 401 {
		t.Fatalf("err = %v", err)
	}
}

func TestDecodeDelete(t *testing.T) {
	ev := &client.Event{OldRecord: []byte(`{"id":3,"title":"gone"}`)}
	todo, err := client.Decode[Todo](ev)
	if err != nil || todo.ID != 3 {
		t.Fatalf("%+v %v", todo, err)
	}
	if _, err := client.Decode[Todo](&client.Event{}); err == nil {
		t.Fatal("expected error for empty event")
	}
}

func TestQueryEncode(t *testing.T) {
	q := client.NewQuery().Table("m", "insert", "update").Where("m", "room", "eq", 7).Where("m", "s", "in", "a", "b").Since(9)
	if got := q.Encode(); got != "m.room=eq.7&m.s=in.%28a%2Cb%29&since=9&table=m%3Ainsert%2Cupdate" {
		t.Fatalf("query = %s", got)
	}
}

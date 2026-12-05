package realtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"ella.to/sqlite"
)

// TestJSClient runs testdata/client_test.mjs with Node against a live
// server: snapshot, reducer calls with read-your-writes, transaction
// atomicity, access control and convergence through a flaky network.
func TestJSClient(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	e := newEngine(t, nil)
	mustScript(t, e.DB(), `CREATE TABLE cards (id INTEGER PRIMARY KEY, board TEXT, title TEXT, pos INTEGER)`)
	mustTrack(t, e, "cards")
	mustPolicy(t, e, "cards", Policy{Roles: []string{"user"}, Rule: Eq("board", Claim("board"))})
	add := func(rc *ReducerContext, in struct{ Title string }) error {
		if in.Title == "" {
			return Reject("title required")
		}
		b := rc.Sender.Claim("board")
		return rc.Exec(`INSERT INTO cards (board, title, pos) VALUES (?, ?, (SELECT coalesce(max(pos), 0) + 1 FROM cards WHERE board = ?))`, b, in.Title, b)
	}
	for _, err := range []error{
		Reducer(e, "add", add, AllowRoles("user")),
		Reducer(e, "rename", func(rc *ReducerContext, in struct {
			ID    int64
			Title string
		}) error {
			return rc.Exec(`UPDATE cards SET title = ? WHERE id = ? AND board = ?`, in.Title, in.ID, rc.Sender.Claim("board"))
		}, AllowRoles("user")),
		Reducer(e, "swap", func(rc *ReducerContext, in struct{ A, B int64 }) error {
			var pa, pb int64
			if err := rc.QueryRow(`SELECT pos FROM cards WHERE id = ?`, []any{in.A}, &pa); err != nil {
				return Reject("no card %d", in.A)
			}
			if err := rc.QueryRow(`SELECT pos FROM cards WHERE id = ?`, []any{in.B}, &pb); err != nil {
				return Reject("no card %d", in.B)
			}
			if err := rc.Exec(`UPDATE cards SET pos = ? WHERE id = ?`, pb, in.A); err != nil {
				return err
			}
			return rc.Exec(`UPDATE cards SET pos = ? WHERE id = ?`, pa, in.B)
		}, AllowRoles("user")),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	alice := &Principal{ID: "alice", Roles: []string{"user"}, Claims: map[string]any{"board": "team"}}
	for _, title := range []string{"design", "build"} {
		if _, err := e.Call(t.Context(), alice, "add", json.RawMessage(`{"Title":"`+title+`"}`)); err != nil {
			t.Fatal(err)
		}
	}

	auth := &JWT{Secret: testSecret}
	mux := http.NewServeMux()
	mux.Handle("GET /realtime", e.Handler(auth))
	mux.Handle("POST /call/{reducer}", e.CallHandler(auth))
	mux.Handle("GET /realtime.js", ClientScript())
	srv := httptest.NewServer(mux)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })

	// the module as served over HTTP, imported from a file by Node
	resp, err := http.Get(srv.URL + "/realtime.js")
	if err != nil || resp.Header.Get("Content-Type") != "text/javascript; charset=utf-8" {
		t.Fatalf("serving realtime.js: %v %v", err, resp.Header)
	}
	resp.Body.Close()
	dir := t.TempDir()
	module := filepath.Join(dir, "realtime.mjs")
	if err := os.WriteFile(module, ClientJS(), 0o644); err != nil {
		t.Fatal(err)
	}
	script, _ := filepath.Abs("testdata/client_test.mjs")

	tok := func(sub, board string) string {
		s, err := SignJWT(testSecret, map[string]any{"sub": sub, "roles": []string{"user"}, "board": board})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, node, script, "file://"+module, srv.URL, tok("alice", "team"), tok("eve", "other"), "bad-token")
	cmd.Env = append(os.Environ(), "DEBUG="+os.Getenv("DEBUG"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, out)
	}

	var result struct {
		Rows        []map[string]any
		Connections int
	}
	if err := json.Unmarshal(out, &result); err != nil {
		t.Fatalf("node output: %s", out)
	}
	// the browser side cache equals the database
	var want []string
	e.DB().Read(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `SELECT title || ':' || pos FROM cards WHERE board = 'team' ORDER BY id`)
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
	for _, r := range result.Rows {
		got = append(got, r["title"].(string)+":"+json.Number(jsonNum(r["pos"])).String())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("js cache %v, database %v", got, want)
	}
	t.Logf("js client converged through %d connections", result.Connections)
}

func jsonNum(v any) string { b, _ := json.Marshal(v); return string(b) }

// TestJSConnection runs testdata/connection_test.mjs: one stream carrying
// several subscriptions, replaced and removed on the fly, atomic across
// subscriptions, and resuming each from its cursor through a flaky network.
func TestJSConnection(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	e := newEngine(t, nil)
	mustScript(t, e.DB(), `
		CREATE TABLE left (id INTEGER PRIMARY KEY, n INTEGER);
		CREATE TABLE right (id INTEGER PRIMARY KEY, n INTEGER);`)
	for _, tb := range []string{"left", "right"} {
		mustTrack(t, e, tb)
		mustPolicy(t, e, tb, Policy{Roles: []string{"user"}})
	}
	err = Reducer(e, "pair", func(rc *ReducerContext, in struct{ N int }) error {
		if err := rc.Exec(`INSERT INTO left (n) VALUES (?)`, in.N); err != nil {
			return err
		}
		return rc.Exec(`INSERT INTO right (n) VALUES (?)`, in.N)
	}, AllowRoles("user"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Call(t.Context(), &Principal{ID: "a", Roles: []string{"user"}}, "pair", json.RawMessage(`{"N":1}`)); err != nil {
		t.Fatal(err)
	}

	auth := &JWT{Secret: testSecret}
	mux := http.NewServeMux()
	mux.Handle("/realtime", e.Handler(auth))
	mux.Handle("POST /call/{reducer}", e.CallHandler(auth))
	srv := httptest.NewServer(mux)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })

	module := filepath.Join(t.TempDir(), "realtime.mjs")
	if err := os.WriteFile(module, ClientJS(), 0o644); err != nil {
		t.Fatal(err)
	}
	script, _ := filepath.Abs("testdata/connection_test.mjs")
	tok, err := SignJWT(testSecret, map[string]any{"sub": "alice", "roles": []string{"user"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, node, script, "file://"+module, srv.URL, tok).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, out)
	}
	var result struct {
		Left    []int
		Streams int
	}
	if err := json.Unmarshal(out, &result); err != nil {
		t.Fatalf("node output: %s", out)
	}
	var want []int
	e.DB().Read(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `SELECT n FROM left ORDER BY id`)
		if err != nil {
			return err
		}
		for {
			ok, err := stmt.Step()
			if err != nil || !ok {
				return err
			}
			want = append(want, int(stmt.ColumnInt64(0)))
		}
	})
	if !slices.Equal(result.Left, want) {
		t.Fatalf("js cache %v, database %v", result.Left, want)
	}
	t.Logf("js connection converged through %d streams", result.Streams)
}

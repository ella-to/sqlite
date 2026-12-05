// Board is a collaborative kanban board built the SpacetimeDB way:
//
//		go run ./examples/board
//		open http://localhost:8080 in two windows, same board name
//
//	  - clients never write tables directly: every change is a reducer call
//	    (POST /call/<reducer>) validated on the server, run as one transaction
//	  - browsers keep a local cache with realtime.js: a snapshot first, then
//	    transactions applied atomically; render() only ever sees whole moves
//	  - a reducer call resolves once the caller's cache has its own write
//	  - the page holds ONE stream (openConnection) with two subscriptions,
//	    cards and presence; a transaction touching both applies to both at once
//	  - presence comes from the client connected/disconnected hooks: one per
//	    page, however many subscriptions it has
//	  - a JWT claim scopes everything to one board (row level security)
//
// The /api/login endpoint mints tokens for any name: it is for the demo only.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"flag"
	"log"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
)

//go:embed index.html
var indexHTML []byte

const schema = `
CREATE TABLE IF NOT EXISTS cards (
	id         INTEGER PRIMARY KEY,
	board      TEXT    NOT NULL,
	title      TEXT    NOT NULL,
	lane       TEXT    NOT NULL CHECK (lane IN ('todo', 'doing', 'done')),
	pos        INTEGER NOT NULL,
	updated_by TEXT    NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS cards_board ON cards(board, lane, pos);

CREATE TABLE IF NOT EXISTS presence (
	board TEXT NOT NULL,
	user  TEXT NOT NULL,
	since INTEGER NOT NULL,
	PRIMARY KEY (board, user)
) STRICT, WITHOUT ROWID;
`

var lanes = map[string]bool{"todo": true, "doing": true, "done": true}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dbPath := flag.String("db", "board.db", "database file")
	secret := flag.String("secret", "dev-secret-change-me-dev-secret-change-me", "JWT signing secret")
	flag.Parse()

	ctx := context.Background()
	db, err := sqlite.New(ctx, sqlite.WithFile(*dbPath))
	check(err)
	defer db.Close()
	check(sqlite.RunScript(ctx, db, schema))
	// presence rows of a previous run are stale: nobody is connected yet
	check(sqlite.RunScript(ctx, db, `DELETE FROM presence`))

	engine, err := realtime.New(ctx, db, realtime.WithRetention(realtime.Retention{MaxAge: time.Hour}))
	check(err)
	defer engine.Close()

	check(engine.Track(ctx, "cards"))
	check(engine.Track(ctx, "presence"))

	// everything is scoped to the board in the token
	sameBoard := realtime.Eq("board", realtime.Claim("board"))
	check(engine.AddPolicy("cards", realtime.Policy{Name: "board members", Roles: []string{"member"}, Rule: sameBoard}))
	check(engine.AddPolicy("presence", realtime.Policy{Name: "board members", Roles: []string{"member"}, Rule: sameBoard}))

	registerReducers(engine)

	engine.OnClientConnected(func(rc *realtime.ReducerContext) error {
		return rc.Exec(`INSERT OR REPLACE INTO presence (board, user, since) VALUES (?, ?, ?)`,
			board(rc), rc.Sender.ID, rc.Timestamp.UnixMilli())
	})
	engine.OnClientDisconnected(func(rc *realtime.ReducerContext) error {
		return rc.Exec(`DELETE FROM presence WHERE board = ? AND user = ?`, board(rc), rc.Sender.ID)
	})

	auth := &realtime.JWT{Secret: []byte(*secret)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	mux.Handle("GET /realtime.js", realtime.ClientScript())
	mux.Handle("/realtime", engine.Handler(auth)) // GET streams, POST manages subscriptions
	mux.Handle("POST /call/{reducer}", engine.CallHandler(auth))
	mux.HandleFunc("POST /api/login", login([]byte(*secret)))

	srv := &http.Server{Addr: *addr, Handler: mux}
	srv.RegisterOnShutdown(func() { engine.Close() })
	slog.Info("board listening", "addr", *addr)
	log.Fatal(srv.ListenAndServe())
}

func registerReducers(engine *realtime.Engine) {
	check(realtime.Reducer(engine, "add_card", func(rc *realtime.ReducerContext, in struct {
		Title string `json:"title"`
		Lane  string `json:"lane"`
	}) error {
		title := strings.TrimSpace(in.Title)
		if title == "" || len(title) > 200 {
			return realtime.Reject("a card needs a title of at most 200 characters")
		}
		if !lanes[in.Lane] {
			return realtime.Reject("unknown lane %q", in.Lane)
		}
		return rc.Exec(`INSERT INTO cards (board, title, lane, pos, updated_by)
			VALUES (?1, ?2, ?3, (SELECT coalesce(max(pos), 0) + 1 FROM cards WHERE board = ?1 AND lane = ?3), ?4)`,
			board(rc), title, in.Lane, rc.Sender.ID)
	}, realtime.AllowRoles("member")))

	// move_card renumbers both lanes: several rows change, and every client
	// applies them as one transaction, so no one ever renders a half move
	check(realtime.Reducer(engine, "move_card", func(rc *realtime.ReducerContext, in struct {
		ID   int64  `json:"id"`
		Lane string `json:"lane"`
		Pos  int64  `json:"pos"` // 1-based position in the target lane
	}) error {
		if !lanes[in.Lane] {
			return realtime.Reject("unknown lane %q", in.Lane)
		}
		var from string
		var fromPos int64
		if err := rc.QueryRow(`SELECT lane, pos FROM cards WHERE id = ? AND board = ?`, []any{in.ID, board(rc)}, &from, &fromPos); err != nil {
			return realtime.Reject("no card %d on this board", in.ID)
		}
		var count int64
		if err := rc.QueryRow(`SELECT count(*) FROM cards WHERE board = ? AND lane = ? AND id != ?`, []any{board(rc), in.Lane, in.ID}, &count); err != nil {
			return err
		}
		pos := min(max(in.Pos, 1), count+1)
		// close the gap in the source lane, open one in the target lane
		if err := rc.Exec(`UPDATE cards SET pos = pos - 1 WHERE board = ? AND lane = ? AND pos > ?`, board(rc), from, fromPos); err != nil {
			return err
		}
		if err := rc.Exec(`UPDATE cards SET pos = pos + 1 WHERE board = ? AND lane = ? AND pos >= ? AND id != ?`, board(rc), in.Lane, pos, in.ID); err != nil {
			return err
		}
		return rc.Exec(`UPDATE cards SET lane = ?, pos = ?, updated_by = ? WHERE id = ?`, in.Lane, pos, rc.Sender.ID, in.ID)
	}, realtime.AllowRoles("member")))

	check(realtime.Reducer(engine, "rename_card", func(rc *realtime.ReducerContext, in struct {
		ID    int64  `json:"id"`
		Title string `json:"title"`
	}) error {
		title := strings.TrimSpace(in.Title)
		if title == "" || len(title) > 200 {
			return realtime.Reject("a card needs a title of at most 200 characters")
		}
		return rc.Exec(`UPDATE cards SET title = ?, updated_by = ? WHERE id = ? AND board = ?`, title, rc.Sender.ID, in.ID, board(rc))
	}, realtime.AllowRoles("member")))

	check(realtime.Reducer(engine, "delete_card", func(rc *realtime.ReducerContext, in struct {
		ID int64 `json:"id"`
	}) error {
		var lane string
		var pos int64
		if err := rc.QueryRow(`SELECT lane, pos FROM cards WHERE id = ? AND board = ?`, []any{in.ID, board(rc)}, &lane, &pos); err != nil {
			return realtime.Reject("no card %d on this board", in.ID)
		}
		if err := rc.Exec(`DELETE FROM cards WHERE id = ?`, in.ID); err != nil {
			return err
		}
		return rc.Exec(`UPDATE cards SET pos = pos - 1 WHERE board = ? AND lane = ? AND pos > ?`, board(rc), lane, pos)
	}, realtime.AllowRoles("member")))
}

func board(rc *realtime.ReducerContext) string {
	b, _ := rc.Sender.Claim("board").(string)
	return b
}

// login mints a token for any name and board. Demo only!
func login(secret []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			User  string `json:"user"`
			Board string `json:"board"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || strings.TrimSpace(in.User) == "" || strings.TrimSpace(in.Board) == "" {
			http.Error(w, "user and board required", http.StatusBadRequest)
			return
		}
		token, err := realtime.SignJWT(secret, map[string]any{
			"sub":   strings.TrimSpace(in.User),
			"board": strings.TrimSpace(in.Board),
			"roles": []string{"member"},
			"exp":   time.Now().Add(12 * time.Hour).Unix(),
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"token": token})
	}
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

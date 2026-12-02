// Chat is a multi-room chat served to browsers over SSE.
//
//	go run ./examples/chat
//	open http://localhost:8080 in two browser windows, log in as different users
//
// It shows:
//   - relationship based access: messages are delivered only to room members
//     (realtime.Exists on room_members), joining/leaving takes effect live
//   - role hierarchy: "admin" inherits "user" and additionally sees every room
//   - snapshot + cursor: the page loads history and subscribes from the exact
//     change id of that history, so nothing is lost or duplicated
//   - reset handling when the resume cursor has been pruned
//
// The /api/login endpoint mints tokens for any name: it is for the demo only.
package main

import (
	"cmp"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
)

//go:embed index.html
var indexHTML []byte

const schema = `
CREATE TABLE IF NOT EXISTS rooms (
	id   INTEGER PRIMARY KEY,
	name TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS room_members (
	room_id INTEGER NOT NULL REFERENCES rooms(id),
	user_id TEXT    NOT NULL,
	PRIMARY KEY (room_id, user_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS messages (
	id         INTEGER PRIMARY KEY,
	room_id    INTEGER NOT NULL REFERENCES rooms(id),
	user_id    TEXT    NOT NULL,
	body       TEXT    NOT NULL,
	created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_room ON messages(room_id, id);
INSERT OR IGNORE INTO rooms (id, name) VALUES (1, 'general'), (2, 'random'), (3, 'secret');
`

type server struct {
	engine *realtime.Engine
	auth   *realtime.JWT
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dbPath := flag.String("db", "chat.db", "database file")
	secret := flag.String("secret", "dev-secret-change-me-dev-secret-change-me", "JWT signing secret")
	flag.Parse()

	ctx := context.Background()
	db, err := sqlite.New(ctx, sqlite.WithFile(*dbPath))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if err := sqlite.RunScript(ctx, db, schema); err != nil {
		log.Fatal(err)
	}

	engine, err := realtime.New(ctx, db,
		realtime.WithRetention(realtime.Retention{MaxAge: 24 * time.Hour, MaxRows: 100_000}),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close()

	must(engine.Track(ctx, "messages"))
	must(engine.Track(ctx, "room_members"))
	must(engine.Track(ctx, "rooms"))

	// roles: admin > user
	must(engine.DefineRole("admin", "user"))

	isMember := realtime.Exists(`SELECT 1 FROM room_members WHERE room_id = ? AND user_id = ?`,
		realtime.Col("room_id"), realtime.UserID())

	must(engine.AddPolicy("messages", realtime.Policy{Name: "members read their rooms", Roles: []string{"user"}, Rule: isMember}))
	must(engine.AddPolicy("messages", realtime.Policy{Name: "admins read everything", Roles: []string{"admin"}}))
	must(engine.AddPolicy("rooms", realtime.Policy{Name: "room directory is public", Roles: []string{"user"}}))
	must(engine.AddPolicy("room_members", realtime.Policy{Name: "own memberships", Roles: []string{"user"}, Rule: realtime.Owner("user_id")}))
	must(engine.AddPolicy("room_members", realtime.Policy{Name: "admins see all memberships", Roles: []string{"admin"}}))

	s := &server{engine: engine, auth: &realtime.JWT{Secret: []byte(*secret)}}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	mux.HandleFunc("POST /api/login", s.login)
	mux.HandleFunc("GET /api/rooms", s.authed(s.listRooms))
	mux.HandleFunc("GET /api/rooms/{id}/messages", s.authed(s.history))
	mux.HandleFunc("POST /api/rooms/{id}/messages", s.authed(s.post))
	mux.HandleFunc("POST /api/rooms/{id}/join", s.authed(s.join))
	mux.HandleFunc("POST /api/rooms/{id}/leave", s.authed(s.leave))
	mux.Handle("GET /realtime", engine.Handler(s.auth))

	srv := &http.Server{Addr: *addr, Handler: mux}
	// long lived SSE handlers end when the engine closes
	srv.RegisterOnShutdown(func() { engine.Close() })
	slog.Info("chat listening", "addr", *addr)
	log.Fatal(srv.ListenAndServe())
}

// login mints a token for any user name. Demo only!
func (s *server) login(w http.ResponseWriter, r *http.Request) {
	var in struct {
		User string `json:"user"`
		Role string `json:"role"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || strings.TrimSpace(in.User) == "" {
		http.Error(w, "user required", http.StatusBadRequest)
		return
	}
	if in.Role != "admin" {
		in.Role = "user"
	}
	token, err := realtime.SignJWT(s.auth.Secret, map[string]any{
		"sub": strings.TrimSpace(in.User), "roles": []string{in.Role}, "exp": time.Now().Add(12 * time.Hour).Unix(),
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]string{"token": token})
}

type handler func(w http.ResponseWriter, r *http.Request, p *realtime.Principal)

func (s *server) authed(h handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, err := s.auth.Authenticate(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		h(w, r, p)
	}
}

func (s *server) listRooms(w http.ResponseWriter, r *http.Request, p *realtime.Principal) {
	type room struct {
		ID     int64  `json:"id"`
		Name   string `json:"name"`
		Member bool   `json:"member"`
	}
	var rooms []room
	err := s.engine.DB().Read(r.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `SELECT r.id, r.name, EXISTS (SELECT 1 FROM room_members m WHERE m.room_id = r.id AND m.user_id = ?)
			FROM rooms r ORDER BY r.id`, p.ID)
		if err != nil {
			return err
		}
		for {
			ok, err := stmt.Step()
			if err != nil || !ok {
				return err
			}
			rooms = append(rooms, room{stmt.ColumnInt64(0), stmt.ColumnText(1), stmt.ColumnInt64(2) != 0})
		}
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, rooms)
}

// history returns the last messages of a room and the cursor to subscribe
// from, read in one snapshot.
func (s *server) history(w http.ResponseWriter, r *http.Request, p *realtime.Principal) {
	roomID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "bad room id", http.StatusBadRequest)
		return
	}
	type message struct {
		ID        int64  `json:"id"`
		RoomID    int64  `json:"room_id"`
		UserID    string `json:"user_id"`
		Body      string `json:"body"`
		CreatedAt int64  `json:"created_at"`
	}
	messages := []message{}
	cursor, err := s.engine.Snapshot(r.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		if !p.HasRole("admin") {
			if ok, err := member(ctx, conn, roomID, p.ID); err != nil || !ok {
				return cmp.Or(err, realtime.ErrForbidden)
			}
		}
		stmt, err := conn.Prepare(ctx, `SELECT id, room_id, user_id, body, created_at FROM
			(SELECT * FROM messages WHERE room_id = ? ORDER BY id DESC LIMIT 100) ORDER BY id`, roomID)
		if err != nil {
			return err
		}
		for {
			ok, err := stmt.Step()
			if err != nil || !ok {
				return err
			}
			messages = append(messages, message{stmt.ColumnInt64(0), stmt.ColumnInt64(1), stmt.ColumnText(2), stmt.ColumnText(3), stmt.ColumnInt64(4)})
		}
	})
	if err != nil {
		http.Error(w, err.Error(), realtime.StatusCode(err))
		return
	}
	writeJSON(w, map[string]any{"cursor": cursor, "messages": messages})
}

func (s *server) post(w http.ResponseWriter, r *http.Request, p *realtime.Principal) {
	roomID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "bad room id", http.StatusBadRequest)
		return
	}
	var in struct {
		Body string `json:"body"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || strings.TrimSpace(in.Body) == "" {
		http.Error(w, "body required", http.StatusBadRequest)
		return
	}
	err = s.engine.Write(r.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		if ok, err := member(ctx, conn, roomID, p.ID); err != nil || !ok {
			return cmp.Or(err, realtime.ErrForbidden)
		}
		stmt, err := conn.Prepare(ctx, `INSERT INTO messages (room_id, user_id, body, created_at) VALUES (?, ?, ?, ?)`,
			roomID, p.ID, in.Body, time.Now().UnixMilli())
		if err != nil {
			return err
		}
		_, err = stmt.Step()
		return err
	})
	if err != nil {
		http.Error(w, err.Error(), realtime.StatusCode(err))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) join(w http.ResponseWriter, r *http.Request, p *realtime.Principal) {
	s.membership(w, r, p, `INSERT OR IGNORE INTO room_members (room_id, user_id) VALUES (?, ?)`)
}

func (s *server) leave(w http.ResponseWriter, r *http.Request, p *realtime.Principal) {
	s.membership(w, r, p, `DELETE FROM room_members WHERE room_id = ? AND user_id = ?`)
}

func (s *server) membership(w http.ResponseWriter, r *http.Request, p *realtime.Principal, sql string) {
	roomID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "bad room id", http.StatusBadRequest)
		return
	}
	err = s.engine.Write(r.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, sql, roomID, p.ID)
		if err != nil {
			return err
		}
		_, err = stmt.Step()
		return err
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func member(ctx context.Context, conn *sqlite.Conn, roomID int64, userID string) (bool, error) {
	stmt, err := conn.Prepare(ctx, `SELECT 1 FROM room_members WHERE room_id = ? AND user_id = ?`, roomID, userID)
	if err != nil {
		return false, err
	}
	ok, err := stmt.Step()
	if err != nil {
		return false, err
	}
	return ok, stmt.Reset()
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func must(err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

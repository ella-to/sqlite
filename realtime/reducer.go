package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"ella.to/sqlite"
)

// Reducers are the write path of a realtime app, as in SpacetimeDB: named,
// typed Go functions that clients call. Each call runs in one transaction
// with the caller as Sender; its changes reach every subscriber as one
// transaction update, and the call returns the cursor at which the caller
// sees its own write.

// ErrRejected marks errors a reducer returns on purpose (validation, game
// rules, ...). Their message is sent to the client with status 400; any
// other error is reported as an internal error.
var ErrRejected = errors.New("realtime: rejected")

// ErrUnknownReducer is returned when calling a reducer that does not exist.
var ErrUnknownReducer = errors.New("realtime: unknown reducer")

// Reject returns an error that rolls the reducer's transaction back and is
// reported to the caller verbatim.
func Reject(format string, args ...any) error {
	return &rejectError{msg: fmt.Sprintf(format, args...)}
}

type rejectError struct{ msg string }

func (e *rejectError) Error() string { return e.msg }
func (e *rejectError) Unwrap() error { return ErrRejected }

// ReducerContext is what a reducer runs with.
type ReducerContext struct {
	Ctx context.Context
	// Conn is the write connection, inside the reducer's transaction.
	Conn *sqlite.Conn
	// Sender is the authenticated caller.
	Sender *Principal
	// Timestamp is the time the call started, the same for every
	// statement of the transaction.
	Timestamp time.Time
}

// Exec runs one statement in the reducer's transaction.
func (rc *ReducerContext) Exec(query string, args ...any) error {
	return execOne(rc.Ctx, rc.Conn, query, args...)
}

// QueryRow runs a query and scans the columns of its first row into dest
// (*string, *int64, *int, *float64, *bool, *[]byte, *json.RawMessage). It
// returns sqlite.ErrNotFound when there is no row.
func (rc *ReducerContext) QueryRow(query string, args []any, dest ...any) error {
	stmt, err := rc.Conn.Prepare(rc.Ctx, query, args...)
	if err != nil {
		return err
	}
	defer stmt.Reset()
	ok, err := stmt.Step()
	if err != nil {
		return err
	}
	if !ok {
		return sqlite.ErrNotFound
	}
	for i, d := range dest {
		switch d := d.(type) {
		case *string:
			*d = stmt.ColumnText(i)
		case *int64:
			*d = stmt.ColumnInt64(i)
		case *int:
			*d = int(stmt.ColumnInt64(i))
		case *float64:
			*d = stmt.ColumnFloat(i)
		case *bool:
			*d = stmt.ColumnInt64(i) != 0
		case *[]byte:
			*d = make([]byte, stmt.ColumnLen(i))
			stmt.ColumnBytes(i, *d)
		case *json.RawMessage:
			*d = make([]byte, stmt.ColumnLen(i))
			stmt.ColumnBytes(i, *d)
		default:
			return fmt.Errorf("%w: cannot scan into %T", ErrInvalid, d)
		}
	}
	return nil
}

type reducer struct {
	name  string
	roles []string
	call  func(rc *ReducerContext, args json.RawMessage) error
}

// ReducerOption configures a reducer.
type ReducerOption func(*reducer)

// AllowRoles lets principals with one of roles (directly or inherited)
// call the reducer; "*" allows everyone. Reducers without roles cannot be
// called: access is deny by default, like for tables.
func AllowRoles(roles ...string) ReducerOption {
	return func(r *reducer) { r.roles = append(r.roles, roles...) }
}

// Reducer registers fn as the reducer name. Args is decoded from the
// call's JSON body; unknown fields are rejected.
//
//	realtime.Reducer(engine, "send_message",
//		func(rc *realtime.ReducerContext, in struct{ RoomID int64; Body string }) error {
//			if strings.TrimSpace(in.Body) == "" {
//				return realtime.Reject("empty message")
//			}
//			return rc.Exec(`INSERT INTO messages (room_id, user_id, body) VALUES (?, ?, ?)`,
//				in.RoomID, rc.Sender.ID, in.Body)
//		}, realtime.AllowRoles("user"))
func Reducer[Args any](e *Engine, name string, fn func(rc *ReducerContext, args Args) error, opts ...ReducerOption) error {
	if !identRe.MatchString(name) {
		return fmt.Errorf("%w: reducer name %q must match %s", ErrInvalid, name, identRe)
	}
	r := &reducer{name: name}
	for _, opt := range opts {
		opt(r)
	}
	if len(r.roles) == 0 {
		return fmt.Errorf("%w: reducer %q allows no role (use AllowRoles(\"*\") for everyone)", ErrInvalid, name)
	}
	r.call = func(rc *ReducerContext, raw json.RawMessage) error {
		var args Args
		if len(bytes.TrimSpace(raw)) > 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&args); err != nil {
				return fmt.Errorf("%w: arguments of %s: %v", ErrInvalid, name, err)
			}
		}
		return fn(rc, args)
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if _, dup := e.reducers[name]; dup {
		return fmt.Errorf("%w: reducer %q registered twice", ErrInvalid, name)
	}
	e.reducers[name] = r
	return nil
}

// Reducers returns the names of the registered reducers.
func (e *Engine) Reducers() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	names := make([]string, 0, len(e.reducers))
	for n := range e.reducers {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// Call runs reducer name for principal p with JSON arguments. On success
// the transaction is committed and the result tells the caller which
// cursor reflects it; p's subscribers are sent a checkpoint at that cursor
// even when the write changed nothing they can see.
func (e *Engine) Call(ctx context.Context, p *Principal, name string, args json.RawMessage) (TxResult, error) {
	if p == nil {
		p = &Principal{}
	}
	e.mu.RLock()
	r, ok := e.reducers[name]
	roles := e.expandRoles(p.Roles)
	e.mu.RUnlock()
	if !ok {
		return TxResult{}, fmt.Errorf("%w: %q", ErrUnknownReducer, name)
	}
	if !slices.ContainsFunc(r.roles, func(role string) bool {
		_, has := roles[role]
		return role == "*" || has
	}) {
		return TxResult{}, fmt.Errorf("%w: not allowed to call %q", ErrForbidden, name)
	}
	return e.run(ctx, p, func(rc *ReducerContext) error { return r.call(rc, args) })
}

func (e *Engine) run(ctx context.Context, p *Principal, fn func(rc *ReducerContext) error) (TxResult, error) {
	select {
	case <-e.closed:
		return TxResult{}, ErrClosed
	default:
	}
	now := time.Now()
	res, err := e.WriteTx(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		return fn(&ReducerContext{Ctx: ctx, Conn: conn, Sender: p, Timestamp: now})
	})
	if err != nil {
		return TxResult{}, err
	}
	e.hub.requestCheckpoint(p.ID, res.ID)
	e.Notify()
	return res, nil
}

// OnClientConnected registers a hook that runs, as a transaction, when an
// SSE client connects (before its subscription starts, so the snapshot
// already reflects it). Returning an error refuses the connection. Use it
// for presence: mark the sender online.
func (e *Engine) OnClientConnected(fn func(rc *ReducerContext) error) {
	e.mu.Lock()
	e.onClientConnected = fn
	e.mu.Unlock()
}

// OnClientDisconnected registers a hook that runs, as a transaction, when
// an SSE client's stream ends for any reason.
func (e *Engine) OnClientDisconnected(fn func(rc *ReducerContext) error) {
	e.mu.Lock()
	e.onClientDisconnected = fn
	e.mu.Unlock()
}

func (e *Engine) lifecycle() (connected, disconnected func(rc *ReducerContext) error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.onClientConnected, e.onClientDisconnected
}

// maxCallBody bounds the arguments of one reducer call.
const maxCallBody = 1 << 20

// CallHandler serves reducer calls: POST <prefix>/<reducer> with the JSON
// arguments as body, authenticated like Handler. Mount it with a path
// wildcard named "reducer" (mux.Handle("POST /call/{reducer}", ...)) or
// let it take the last path segment.
//
// Responses are JSON: 200 {"tx":T,"id":N}, or {"error":"..."} with 400
// (Reject, bad arguments), 401, 403, 404 (unknown reducer) or 500.
func (e *Engine) CallHandler(auth Authenticator) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		if auth == nil {
			writeJSONError(w, http.StatusInternalServerError, "no authenticator configured")
			return
		}
		p, err := auth.Authenticate(r)
		if err != nil || p == nil {
			w.Header().Set("WWW-Authenticate", `Bearer realm="realtime"`)
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		name := r.PathValue("reducer")
		if name == "" {
			name = r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxCallBody))
		if err != nil {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "arguments too large")
			return
		}
		res, err := e.Call(r.Context(), p, name, body)
		if err != nil {
			code := callStatus(err)
			msg := err.Error()
			if code == http.StatusInternalServerError {
				e.log.Error("realtime: reducer failed", "reducer", name, "principal", p.ID, "error", err)
				msg = "internal error"
			}
			writeJSONError(w, code, msg)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res)
	})
}

func callStatus(err error) int {
	switch {
	case errors.Is(err, ErrRejected), errors.Is(err, ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, ErrUnknownReducer):
		return http.StatusNotFound
	}
	return StatusCode(err)
}

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// Package realtime turns an ella.to/sqlite database into a realtime backend,
// in the spirit of Supabase Realtime: every INSERT, UPDATE and DELETE on a
// tracked table is captured, filtered through role based access control and
// row level policies, and pushed to connected devices over Server-Sent Events
// (ella.to/sse).
//
// # How changes are captured
//
// Track installs AFTER INSERT/UPDATE/DELETE triggers on a table. The triggers
// append a JSON image of the row to the _realtime_changes log inside the same
// transaction as the write, so:
//
//   - a rolled back transaction never produces an event,
//   - writes from any connection (or another process) are captured,
//   - change ids are dense and monotonic (SQLite has a single writer), which
//     makes them usable as SSE event ids: a reconnecting client sends
//     Last-Event-ID and the missed events are replayed from the log.
//
// A single hub goroutine tails the log. Engine.Write wakes it right after the
// commit; writes made elsewhere are picked up by polling (WithPollInterval).
//
// # Security model
//
// Access is deny by default. A Policy grants a set of roles read access to a
// table, optionally limited to rows matching a Rule (row level security) and
// to a subset of columns (column level security). Policies are permissive:
// a row is visible when any applicable policy allows it, and the visible
// columns are the union of the allowing policies' columns.
//
// Visibility is evaluated for both the old and the new image of an UPDATE, so
// a row moving into a subscriber's view is delivered as an INSERT and a row
// moving out of it as a DELETE: client side caches stay correct and data the
// subscriber may not see never leaks.
package realtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"ella.to/sqlite"
)

var (
	// ErrClosed is returned when the engine or a subscriber has been closed.
	ErrClosed = errors.New("realtime: closed")
	// ErrSlowConsumer ends a subscriber that fell too far behind. The client
	// should reconnect with its last event id to resume from the log.
	ErrSlowConsumer = errors.New("realtime: subscriber too slow")
	// ErrForbidden is returned when the principal has no policy granting
	// access to a requested table, or filters on a column it may not see.
	ErrForbidden = errors.New("realtime: forbidden")
	// ErrUnknownTable is returned for tables that are not tracked.
	ErrUnknownTable = errors.New("realtime: table is not tracked")
	// ErrTooManySubscribers is returned when WithMaxSubscribers is reached.
	ErrTooManySubscribers = errors.New("realtime: too many subscribers")
	// ErrInvalid is returned for malformed requests, policies or options.
	ErrInvalid = errors.New("realtime: invalid argument")
	// ErrHistoryGone is returned (wrapped in *HistoryGoneError) when a client
	// asks to resume from a change that has already been pruned.
	ErrHistoryGone = errors.New("realtime: requested history is no longer available")
)

// HistoryGoneError reports that a resume cursor points before the retained
// part of the change log (or after its end, e.g. after a database restore).
// The client has to reload its state and subscribe again from a fresh cursor
// (see Engine.Snapshot).
type HistoryGoneError struct {
	Since      int64 // cursor the client asked for
	PrunedUpTo int64 // changes with id <= PrunedUpTo are gone
	Head       int64 // newest change id
}

func (e *HistoryGoneError) Error() string {
	return fmt.Sprintf("realtime: cannot resume from %d (pruned up to %d, head %d)", e.Since, e.PrunedUpTo, e.Head)
}

func (e *HistoryGoneError) Unwrap() error { return ErrHistoryGone }

// Op is a change operation. Ops are bit flags so a set of them can be used
// as a filter.
type Op uint8

const (
	OpInsert Op = 1 << iota
	OpUpdate
	OpDelete

	OpAll = OpInsert | OpUpdate | OpDelete
)

func (o Op) String() string {
	switch o {
	case OpInsert:
		return "INSERT"
	case OpUpdate:
		return "UPDATE"
	case OpDelete:
		return "DELETE"
	case 0:
		return "NONE"
	}
	var parts []string
	for _, op := range []Op{OpInsert, OpUpdate, OpDelete} {
		if o&op != 0 {
			parts = append(parts, op.String())
		}
	}
	return strings.Join(parts, "|")
}

// ParseOps parses a comma separated list of operations ("insert,update",
// case insensitive). "*" and the empty string mean all operations.
func ParseOps(s string) (Op, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "*" {
		return OpAll, nil
	}
	var ops Op
	for part := range strings.SplitSeq(s, ",") {
		switch strings.ToLower(strings.TrimSpace(part)) {
		case "insert":
			ops |= OpInsert
		case "update":
			ops |= OpUpdate
		case "delete":
			ops |= OpDelete
		case "*":
			ops |= OpAll
		default:
			return 0, fmt.Errorf("%w: unknown operation %q", ErrInvalid, part)
		}
	}
	return ops, nil
}

// Engine captures changes of tracked tables and fans them out to
// subscribers. Create it with New and stop it with Close (Close does not
// close the database).
type Engine struct {
	db   *sqlite.Database
	opts options
	log  *slog.Logger

	mu       sync.RWMutex
	tables   map[string]*tableInfo
	policies map[string][]*Policy
	roles    map[string][]string // role -> inherited roles
	reducers map[string]*reducer

	connsMu sync.Mutex
	conns   map[string]*connection

	onClientConnected    func(rc *ReducerContext) error
	onClientDisconnected func(rc *ReducerContext) error

	hub *hub

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	closed chan struct{}
	once   sync.Once
}

type options struct {
	pollInterval       time.Duration
	batchSize          int
	bufferSize         int
	checkpointInterval time.Duration
	sendOldRecord      bool
	maxSubscribers     int
	snapshotLimit      int
	maxViews           int
	retention          Retention
	logger             *slog.Logger
}

// Option configures an Engine.
type Option func(*options) error

// WithPollInterval sets how often the change log is polled for writes that
// did not go through Engine.Write (other connections or processes). Writes
// through Engine.Write are dispatched immediately regardless. Zero disables
// polling. Default 100ms.
func WithPollInterval(d time.Duration) Option {
	return func(o *options) error {
		if d < 0 {
			return fmt.Errorf("%w: negative poll interval", ErrInvalid)
		}
		o.pollInterval = d
		return nil
	}
}

// WithBatchSize sets how many changes the hub reads from the log at once.
// Default 512.
func WithBatchSize(n int) Option {
	return func(o *options) error {
		if n <= 0 {
			return fmt.Errorf("%w: batch size must be positive", ErrInvalid)
		}
		o.batchSize = n
		return nil
	}
}

// WithSubscriberBuffer sets how many events may be queued for one
// subscriber. A subscriber whose queue is full is closed with
// ErrSlowConsumer instead of slowing everyone else down; it can resume from
// the log. Default 1024.
func WithSubscriberBuffer(n int) Option {
	return func(o *options) error {
		if n <= 0 {
			return fmt.Errorf("%w: subscriber buffer must be positive", ErrInvalid)
		}
		o.bufferSize = n
		return nil
	}
}

// WithCheckpointInterval sets how often idle subscribers receive a
// checkpoint: an event carrying only the current change id, so a client that
// sees few of the changes does not replay a long stretch of irrelevant log
// after reconnecting. Default 5s; zero disables checkpoints.
func WithCheckpointInterval(d time.Duration) Option {
	return func(o *options) error {
		if d < 0 {
			return fmt.Errorf("%w: negative checkpoint interval", ErrInvalid)
		}
		o.checkpointInterval = d
		return nil
	}
}

// WithOldRecord controls whether UPDATE events carry the previous row image
// (old_record). DELETE events always carry it. Default true; disabling it
// halves the size of UPDATE events.
func WithOldRecord(send bool) Option {
	return func(o *options) error {
		o.sendOldRecord = send
		return nil
	}
}

// WithMaxSubscribers caps the number of concurrent subscribers; further
// subscriptions fail with ErrTooManySubscribers (HTTP 503). Zero, the
// default, means no limit.
func WithMaxSubscribers(n int) Option {
	return func(o *options) error {
		if n < 0 {
			return fmt.Errorf("%w: negative subscriber limit", ErrInvalid)
		}
		o.maxSubscribers = n
		return nil
	}
}

// WithRetention enables background pruning of the change log.
func WithRetention(r Retention) Option {
	return func(o *options) error {
		if r.MaxAge < 0 || r.MaxRows < 0 || r.Interval < 0 {
			return fmt.Errorf("%w: negative retention value", ErrInvalid)
		}
		o.retention = r
		return nil
	}
}

// WithLogger sets the logger used for background errors.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) error {
		o.logger = l
		return nil
	}
}

// New creates the change log schema (if needed) and starts the dispatcher.
func New(ctx context.Context, db *sqlite.Database, opts ...Option) (*Engine, error) {
	o := options{
		pollInterval:       100 * time.Millisecond,
		batchSize:          512,
		bufferSize:         1024,
		checkpointInterval: 5 * time.Second,
		sendOldRecord:      true,
		snapshotLimit:      100_000,
		maxViews:           64,
	}
	for _, opt := range opts {
		if err := opt(&o); err != nil {
			return nil, err
		}
	}
	if o.logger == nil {
		o.logger = slog.Default()
	}

	if err := sqlite.RunScript(ctx, db, schemaSQL); err != nil {
		return nil, fmt.Errorf("realtime: create schema: %w", err)
	}
	if err := migrate(ctx, db); err != nil {
		return nil, fmt.Errorf("realtime: migrate schema: %w", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		db:       db,
		opts:     o,
		log:      o.logger,
		tables:   map[string]*tableInfo{},
		policies: map[string][]*Policy{},
		roles:    map[string][]string{},
		reducers: map[string]*reducer{},
		conns:    map[string]*connection{},
		ctx:      runCtx,
		cancel:   cancel,
		closed:   make(chan struct{}),
	}

	head, err := e.head(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	// the dispatcher runs for the life of the engine: it gets a connection
	// of its own instead of competing for the pool with request handlers,
	// so a busy pool never stalls the delivery of events
	conn, err := db.OpenConn(runCtx)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("realtime: open dispatcher connection: %w", err)
	}
	e.hub = newHub(e, head, conn)

	e.wg.Go(e.hub.run)
	if o.retention.enabled() {
		e.wg.Go(e.pruneLoop)
	}
	return e, nil
}

// DB returns the underlying database.
func (e *Engine) DB() *sqlite.Database { return e.db }

// Write runs fn in a write transaction (sqlite.Database.Write) and, once it
// has committed, wakes the dispatcher so subscribers see the change without
// waiting for the next poll. Every change fn makes is delivered to
// subscribers as one transaction update.
func (e *Engine) Write(ctx context.Context, fn func(ctx context.Context, conn *sqlite.Conn) error) error {
	_, err := e.WriteTx(ctx, fn)
	return err
}

// TxResult identifies a committed transaction.
type TxResult struct {
	// Tx is the transaction id carried by its changes: the id of its first
	// change, or 0 if it changed no tracked table.
	Tx int64 `json:"tx"`
	// ID is the change log head after the commit. A client whose cursor
	// has reached ID sees the effects of the transaction.
	ID int64 `json:"id"`
}

// WriteTx is Write that also reports the transaction it committed.
func (e *Engine) WriteTx(ctx context.Context, fn func(ctx context.Context, conn *sqlite.Conn) error) (TxResult, error) {
	var res TxResult
	err := e.db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) (err error) {
		before, err := readHead(ctx, conn)
		if err != nil {
			return err
		}
		if err := fn(ctx, conn); err != nil {
			return err
		}
		// The changes this transaction captured are exactly the ids after
		// before (SQLite has one writer). Stamp them with the id of the
		// first one, unique since ids are never reused. Those rows live in
		// pages the transaction already wrote, so unlike a marker table
		// this costs no extra page write per commit.
		if err := execOne(ctx, conn, `UPDATE _realtime_changes SET tx = ? WHERE id > ?`, before+1, before); err != nil {
			return err
		}
		n, err := readInt(ctx, conn, `SELECT changes()`)
		if err != nil {
			return err
		}
		res.ID = before + n
		if n > 0 {
			res.Tx = before + 1
		}
		return nil
	})
	if err != nil {
		return TxResult{}, err
	}
	e.Notify()
	return res, nil
}

func execOne(ctx context.Context, conn *sqlite.Conn, query string, args ...any) error {
	stmt, err := conn.Prepare(ctx, query, args...)
	if err != nil {
		return err
	}
	_, err = stmt.Step()
	if err != nil {
		_ = stmt.Reset()
	}
	return err
}

// Notify wakes the dispatcher. Call it after committing writes made without
// Engine.Write to deliver them before the next poll. It never blocks.
func (e *Engine) Notify() { e.hub.notify() }

// Head returns the id of the newest change the dispatcher has delivered.
func (e *Engine) Head() int64 { return e.hub.lastID.Load() }

// Snapshot runs fn inside a read transaction and returns the change log
// cursor matching that snapshot. Load the initial state of a client inside
// fn and subscribe with Since set to the returned cursor: every change after
// the snapshot is delivered exactly once, none is lost or applied twice.
func (e *Engine) Snapshot(ctx context.Context, fn func(ctx context.Context, conn *sqlite.Conn) error) (cursor int64, err error) {
	err = e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		if fn != nil {
			if err := fn(ctx, conn); err != nil {
				return err
			}
		}
		// The head is read last, on purpose. In WAL mode the transaction
		// is one snapshot and the order does not matter. In shared cache
		// mode reads hold table locks: tables read by fn cannot change
		// before this transaction ends, so a head read afterwards is still
		// exact, while reading the log first could deadlock with a writer
		// that has locked a table fn needs and waits for the log.
		cursor, err = readHead(ctx, conn)
		return err
	})
	return cursor, err
}

// DefineRole declares that role inherits every policy granted to the
// inherited roles, e.g. DefineRole("admin", "moderator") and
// DefineRole("moderator", "user"). Inheritance is transitive.
func (e *Engine) DefineRole(role string, inherits ...string) error {
	if role == "" {
		return fmt.Errorf("%w: empty role", ErrInvalid)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.roles[role] = append(e.roles[role], inherits...)
	return nil
}

// expandRoles returns the principal's roles plus every inherited role.
// Caller holds e.mu (read).
func (e *Engine) expandRoles(roles []string) map[string]struct{} {
	out := make(map[string]struct{}, len(roles))
	stack := append([]string(nil), roles...)
	for len(stack) > 0 {
		r := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if _, ok := out[r]; ok {
			continue
		}
		out[r] = struct{}{}
		stack = append(stack, e.roles[r]...)
	}
	return out
}

// Close stops the dispatcher and ends every subscriber with ErrClosed. It
// does not close the database. Calling Close more than once is a no-op.
func (e *Engine) Close() error {
	e.once.Do(func() {
		close(e.closed)
		e.cancel()
		e.wg.Wait()
		e.hub.closeAll(ErrClosed)
	})
	return nil
}

var identRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func validTableName(name string) error {
	if !identRe.MatchString(name) {
		return fmt.Errorf("%w: table name %q must match %s", ErrInvalid, name, identRe)
	}
	lower := strings.ToLower(name)
	if strings.HasPrefix(lower, "sqlite_") || strings.HasPrefix(lower, "_realtime") {
		return fmt.Errorf("%w: table %q is reserved", ErrInvalid, name)
	}
	return nil
}

// Package client is a Go client for the realtime SSE endpoint, for services,
// CLIs and tests. It reconnects automatically and resumes from the last
// received event id, so no change is lost across network failures.
//
//	stream, err := client.Subscribe(ctx, "http://localhost:8080/realtime",
//		client.NewQuery().Table("messages").Where("messages", "room_id", "eq", 7),
//		client.WithToken(token))
//	defer stream.Close()
//	for {
//		ev, err := stream.Next()
//		...
//	}
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"ella.to/sse"
)

// Event is one event of the stream.
type Event struct {
	// Kind is the SSE event name: "change", "checkpoint", "ready" or
	// "snapshot".
	Kind      string
	ID        int64           `json:"id"`
	Table     string          `json:"table"`
	Type      string          `json:"type"` // INSERT, UPDATE or DELETE
	Record    json.RawMessage `json:"record"`
	OldRecord json.RawMessage `json:"old_record"`
	TS        int64           `json:"ts"`
	// Tx is the transaction id of a change; the changes of a transaction
	// arrive back to back.
	Tx int64 `json:"tx"`
	// Start is set on the "ready" event: the change id the subscription
	// went live at.
	Start int64 `json:"start"`
	// Snapshot is set on a "ready" event that completes a snapshot.
	Snapshot bool `json:"snapshot"`

	// Seq, Key and Rows are set on "snapshot" events: a chunk of the
	// visible rows of Table, whose primary key columns are Key. Seq 0
	// starts a new snapshot.
	Seq  int               `json:"seq"`
	Key  []string          `json:"key"`
	Rows []json.RawMessage `json:"rows"`

	// EventID is the SSE id of the frame, 0 if it had none. Only the last
	// change of a transaction carries one: it marks the transaction as
	// complete and is the cursor to resume from.
	EventID int64 `json:"-"`
}

// Time returns the commit time of a change.
func (e *Event) Time() time.Time { return time.UnixMilli(e.TS) }

// Decode unmarshals the record (or, for deletes, the old record) of a
// change into a T.
func Decode[T any](ev *Event) (T, error) {
	var v T
	raw := ev.Record
	if raw == nil {
		raw = ev.OldRecord
	}
	if raw == nil {
		return v, errors.New("client: event has no record")
	}
	err := json.Unmarshal(raw, &v)
	return v, err
}

// ErrReset is returned (wrapped in *ResetError) when the server cannot
// resume from the stream's cursor. Reload the state and subscribe again.
var ErrReset = errors.New("client: resume cursor no longer available")

// ResetError carries the details of a reset event.
type ResetError struct {
	Since      int64 `json:"since"`
	PrunedUpTo int64 `json:"pruned_upto"`
	Head       int64 `json:"head"`
}

func (e *ResetError) Error() string {
	return fmt.Sprintf("client: cannot resume from %d (pruned up to %d, head %d)", e.Since, e.PrunedUpTo, e.Head)
}

func (e *ResetError) Unwrap() error { return ErrReset }

// Query builds the subscription parameters of the SSE URL.
type Query struct{ v url.Values }

// NewQuery returns an empty query.
func NewQuery() *Query { return &Query{v: url.Values{}} }

// Table subscribes to table, optionally only to some operations
// ("insert", "update", "delete").
func (q *Query) Table(table string, ops ...string) *Query {
	if len(ops) > 0 {
		table += ":" + strings.Join(ops, ",")
	}
	q.v.Add("table", table)
	return q
}

// Where adds a filter: op is one of eq, neq, lt, lte, gt, gte, in, is. For
// "in" pass several values.
func (q *Query) Where(table, column, op string, values ...any) *Query {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = fmt.Sprint(v)
	}
	val := strings.Join(parts, ",")
	if op == "in" {
		val = "(" + val + ")"
	}
	q.v.Add(table+"."+column, op+"."+val)
	return q
}

// Snapshot asks for every visible row first (cache mode).
func (q *Query) Snapshot() *Query {
	q.v.Set("snapshot", "1")
	return q
}

// Since resumes after the given change id (e.g. a Snapshot cursor).
func (q *Query) Since(id int64) *Query {
	q.v.Set("since", strconv.FormatInt(id, 10))
	return q
}

// Encode returns the URL query string.
func (q *Query) Encode() string { return q.v.Encode() }

type config struct {
	token      func() string
	httpClient *http.Client
	retries    int
	retryDelay time.Duration
	lastID     string

	// Cache only
	callURL  string
	onInsert func(table string, row json.RawMessage)
	onUpdate func(table string, old, new json.RawMessage)
	onDelete func(table string, row json.RawMessage)
	onTx     func(c *Cache, cursor int64)
}

// Option configures Subscribe.
type Option func(*config)

// WithToken sends a static bearer token.
func WithToken(token string) Option {
	return func(c *config) { c.token = func() string { return token } }
}

// WithTokenFunc fetches the token before every (re)connect, so refreshed
// tokens are picked up.
func WithTokenFunc(fn func() string) Option {
	return func(c *config) { c.token = fn }
}

// WithHTTPClient sets the HTTP client. It must not have a Timeout, the
// stream is long lived.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *config) { c.httpClient = hc }
}

// WithRetry sets how many times a connection attempt is retried and the
// delay between attempts. Default 10 attempts, 1s apart.
func WithRetry(attempts int, delay time.Duration) Option {
	return func(c *config) { c.retries, c.retryDelay = attempts, delay }
}

// WithLastEventID resumes from a cursor persisted earlier (Stream.Cursor).
func WithLastEventID(id int64) Option {
	return func(c *config) { c.lastID = strconv.FormatInt(id, 10) }
}

// Stream is a live subscription.
type Stream struct {
	recv   *sse.HttpReceiver
	cursor int64
	msg    sse.Message
}

// Subscribe connects to the SSE endpoint. The first connection is made
// eagerly so authorization and request errors surface here, as
// *sse.StatusError (401, 403, 400, ...).
func Subscribe(ctx context.Context, endpoint string, q *Query, opts ...Option) (*Stream, error) {
	cfg := config{retries: 10, retryDelay: time.Second, httpClient: http.DefaultClient}
	for _, opt := range opts {
		opt(&cfg)
	}
	u := endpoint
	if q != nil {
		sep := "?"
		if strings.Contains(u, "?") {
			sep = "&"
		}
		u += sep + q.Encode()
	}

	ropts := []sse.HttpReceiverOption{
		sse.WithHttpReceiverClient(cfg.httpClient),
		sse.WithHttpReceiverRetry(cfg.retries, cfg.retryDelay),
		sse.WithHttpReceiverContext(ctx),
	}
	if cfg.token != nil {
		ropts = append(ropts, sse.WithHttpReceiverRequest(func(req *http.Request) {
			if t := cfg.token(); t != "" {
				req.Header.Set("Authorization", "Bearer "+t)
			}
		}))
	}
	if cfg.lastID != "" {
		ropts = append(ropts, sse.WithHttpReceiverLastEventID(cfg.lastID))
	}

	recv, err := sse.CreateHttpReceiver(u, ropts...)
	if err != nil {
		return nil, err
	}
	s := &Stream{recv: recv}
	if cfg.lastID != "" {
		s.cursor, _ = strconv.ParseInt(cfg.lastID, 10, 64)
	}
	return s, nil
}

// Next blocks for the next event. A reset is reported as a *ResetError,
// after which the stream is closed.
func (s *Stream) Next() (*Event, error) {
	for {
		if err := s.recv.ReceiveInto(&s.msg); err != nil {
			return nil, err
		}
		switch s.msg.Event {
		case "change", "checkpoint", "ready", "snapshot":
		case "reset":
			re := &ResetError{}
			_ = json.Unmarshal([]byte(s.msg.Data), re)
			s.Close()
			return nil, re
		default:
			continue // comments, pings and unknown events
		}
		ev := &Event{Kind: s.msg.Event}
		if s.msg.Data != "" {
			if err := json.Unmarshal([]byte(s.msg.Data), ev); err != nil {
				return nil, fmt.Errorf("client: decode %s event: %w", s.msg.Event, err)
			}
		}
		if s.msg.Id != "" {
			id, err := strconv.ParseInt(s.msg.Id, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("client: bad event id %q", s.msg.Id)
			}
			ev.EventID = id
			s.cursor = id
		}
		return ev, nil
	}
}

// NextChange skips checkpoints and ready events.
func (s *Stream) NextChange() (*Event, error) {
	for {
		ev, err := s.Next()
		if err != nil || ev.Kind == "change" {
			return ev, err
		}
	}
}

// Cursor returns the last SSE id received: the end of the last complete
// transaction or checkpoint. Persist it and pass it to WithLastEventID to
// resume after a restart.
func (s *Stream) Cursor() int64 { return s.cursor }

// Close ends the stream.
func (s *Stream) Close() error {
	err := s.recv.Close()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

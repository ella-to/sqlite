package client

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
)

// Cache is a local replica of the rows a subscription can see, kept up to
// date in the background, in the spirit of SpacetimeDB's client cache:
//
//   - it starts from a snapshot of every visible row,
//   - applies each transaction atomically (readers never observe half of
//     one) and then runs the callbacks,
//   - resumes after network failures without reloading, and reloads
//     transparently when the server has pruned the history it needs.
type Cache struct {
	cfg    config
	stream *Stream // dedicated stream, nil for a subscription of a Conn

	// conn and view are set for a subscription of a multiplexed Conn
	conn   *Conn
	view   string
	spec   subscriptionSpec
	resync bool // a reset was received: resubscribe without a cursor

	// mu guards the cache; the caches of one Conn share their Conn's, so a
	// transaction spanning several subscriptions is applied atomically
	mu      *sync.RWMutex
	tables  map[string]*tableCache
	cursor  int64         // what the tables reflect
	settled int64         // cursor whose callbacks have all run: what WaitFor waits on
	changed chan struct{} // closed and replaced whenever settled moves

	ready     chan struct{}
	readyOnce sync.Once
	done      chan struct{}
	err       error
}

type tableCache struct {
	key  []string
	rows map[string]json.RawMessage
}

// OnInsert registers a callback for rows entering the cache (including the
// rows of the initial snapshot). Callbacks run on the cache goroutine after
// the transaction has been applied; keep them short.
func OnInsert(fn func(table string, row json.RawMessage)) Option {
	return func(c *config) { c.onInsert = fn }
}

// OnUpdate registers a callback for rows that changed.
func OnUpdate(fn func(table string, old, new json.RawMessage)) Option {
	return func(c *config) { c.onUpdate = fn }
}

// OnDelete registers a callback for rows leaving the cache.
func OnDelete(fn func(table string, row json.RawMessage)) Option {
	return func(c *config) { c.onDelete = fn }
}

// OnTx registers a callback that runs after each applied transaction (and
// snapshot) with the new cursor. It receives the cache because it first
// runs while Open is still applying the initial snapshot, before Open has
// returned the cache to the caller.
func OnTx(fn func(c *Cache, cursor int64)) Option {
	return func(c *config) { c.onTx = fn }
}

// WithCallURL sets the reducer endpoint used by Cache.Call, e.g.
// "http://localhost:8080/call" (the reducer name is appended).
func WithCallURL(url string) Option {
	return func(c *config) { c.callURL = strings.TrimRight(url, "/") }
}

// Open subscribes in cache mode and returns once the initial snapshot has
// been applied. ctx bounds the lifetime of the cache.
func Open(ctx context.Context, endpoint string, q *Query, opts ...Option) (*Cache, error) {
	if q == nil {
		q = NewQuery()
	}
	q.Snapshot()
	stream, err := Subscribe(ctx, endpoint, q, opts...)
	if err != nil {
		return nil, err
	}
	c := &Cache{
		stream:  stream,
		mu:      &sync.RWMutex{},
		tables:  map[string]*tableCache{},
		changed: make(chan struct{}),
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
	}
	c.cfg = config{retries: 10, httpClient: http.DefaultClient}
	for _, opt := range opts {
		opt(&c.cfg)
	}
	go c.run()

	select {
	case <-c.ready:
		return c, nil
	case <-c.done:
		return nil, c.err
	case <-ctx.Done():
		c.Close()
		return nil, ctx.Err()
	}
}

func (c *Cache) run() {
	var (
		pending []*Event               // changes of the transaction in flight
		snap    map[string]*tableCache // snapshot being received
	)
	for {
		ev, err := c.stream.Next()
		if err != nil {
			c.finish(err)
			return
		}
		switch ev.Kind {
		case "snapshot":
			if ev.Seq == 0 || snap == nil {
				snap = map[string]*tableCache{}
			}
			tc := snap[ev.Table]
			if tc == nil {
				tc = &tableCache{key: ev.Key, rows: map[string]json.RawMessage{}}
				snap[ev.Table] = tc
			}
			for _, row := range ev.Rows {
				tc.rows[rowKey(row, tc.key)] = row
			}
		case "ready":
			// after a reconnect the server restarts from the last complete
			// transaction: drop whatever part of one was received
			pending = nil
			if ev.Snapshot {
				c.replace(snap, ev.EventID)
				snap = nil
			}
			c.readyOnce.Do(func() { close(c.ready) })
		case "change":
			pending = append(pending, ev)
			if ev.EventID != 0 {
				c.apply(pending, ev.EventID)
				pending = nil
			}
		case "checkpoint":
			c.apply(nil, ev.EventID)
		}
	}
}

type callback func()

// apply applies one transaction atomically, then runs the callbacks.
func (c *Cache) apply(events []*Event, cursor int64) {
	c.mu.Lock()
	cbs, cursor := c.applyLocked(events, cursor)
	c.mu.Unlock()
	c.runCallbacks(cbs, cursor)
}

// applyLocked applies a transaction and returns its callbacks and the new
// cursor.
func (c *Cache) applyLocked(events []*Event, cursor int64) ([]callback, int64) {
	var cbs []callback
	for _, ev := range events {
		tc := c.tables[ev.Table]
		if tc == nil {
			continue // not part of the snapshot: cannot key it
		}
		switch ev.Type {
		case "INSERT":
			k := rowKey(ev.Record, tc.key)
			old, existed := tc.rows[k]
			tc.rows[k] = ev.Record
			cbs = c.changeCallback(cbs, ev.Table, old, existed, ev.Record)
		case "UPDATE":
			k := rowKey(ev.Record, tc.key)
			old, existed := tc.rows[k]
			if ev.OldRecord != nil {
				if ok := rowKey(ev.OldRecord, tc.key); ok != k {
					// the primary key itself changed
					old, existed = tc.rows[ok]
					delete(tc.rows, ok)
				}
			}
			tc.rows[k] = ev.Record
			cbs = c.changeCallback(cbs, ev.Table, old, existed, ev.Record)
		case "DELETE":
			k := rowKey(ev.OldRecord, tc.key)
			if old, ok := tc.rows[k]; ok {
				delete(tc.rows, k)
				if fn := c.cfg.onDelete; fn != nil {
					table := ev.Table
					cbs = append(cbs, func() { fn(table, old) })
				}
			}
		}
	}
	cursor = max(c.cursor, cursor)
	c.setCursorLocked(cursor)
	return cbs, cursor
}

func (c *Cache) changeCallback(cbs []callback, table string, old json.RawMessage, existed bool, row json.RawMessage) []callback {
	if existed {
		if fn := c.cfg.onUpdate; fn != nil && !bytes.Equal(old, row) {
			cbs = append(cbs, func() { fn(table, old, row) })
		}
		return cbs
	}
	if fn := c.cfg.onInsert; fn != nil {
		cbs = append(cbs, func() { fn(table, row) })
	}
	return cbs
}

// replace swaps in a snapshot, reporting the difference with the previous
// content as inserts, updates and deletes.
func (c *Cache) replace(snap map[string]*tableCache, cursor int64) {
	c.mu.Lock()
	cbs := c.replaceLocked(snap, cursor)
	c.mu.Unlock()
	c.runCallbacks(cbs, cursor)
}

func (c *Cache) replaceLocked(snap map[string]*tableCache, cursor int64) []callback {
	if snap == nil {
		snap = map[string]*tableCache{}
	}
	var cbs []callback
	for name, tc := range snap {
		var oldRows map[string]json.RawMessage
		if prev := c.tables[name]; prev != nil {
			oldRows = prev.rows
		}
		for _, k := range sortedKeys(tc.rows) {
			old, existed := oldRows[k]
			cbs = c.changeCallback(cbs, name, old, existed, tc.rows[k])
		}
		for k, old := range oldRows {
			if _, still := tc.rows[k]; !still && c.cfg.onDelete != nil {
				fn, table := c.cfg.onDelete, name
				cbs = append(cbs, func() { fn(table, old) })
			}
		}
	}
	for name, prev := range c.tables {
		if _, kept := snap[name]; !kept && c.cfg.onDelete != nil {
			for _, old := range prev.rows {
				fn, table := c.cfg.onDelete, name
				cbs = append(cbs, func() { fn(table, old) })
			}
		}
	}
	c.tables = snap
	c.setCursorLocked(cursor) // a snapshot defines the position exactly
	return cbs
}

// setCursorLocked moves the cursor the tables reflect.
func (c *Cache) setCursorLocked(cursor int64) { c.cursor = cursor }

// runCallbacks runs the callbacks of an applied transaction, then wakes
// WaitFor: when Call returns, the callbacks of its transaction have run.
func (c *Cache) runCallbacks(cbs []callback, cursor int64) {
	for _, cb := range cbs {
		cb()
	}
	if fn := c.cfg.onTx; fn != nil {
		fn(c, cursor)
	}
	c.mu.Lock()
	c.settled = cursor
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
}

func (c *Cache) finish(err error) {
	c.mu.Lock()
	if c.err != nil || isClosed(c.done) {
		c.mu.Unlock()
		return
	}
	c.err = err
	c.mu.Unlock()
	close(c.done)
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Rows returns the cached rows of table, ordered by primary key.
func (c *Cache) Rows(table string) []json.RawMessage {
	c.mu.RLock()
	defer c.mu.RUnlock()
	tc := c.tables[table]
	if tc == nil {
		return nil
	}
	out := make([]json.RawMessage, 0, len(tc.rows))
	for _, k := range sortedKeys(tc.rows) {
		out = append(out, tc.rows[k])
	}
	return out
}

// Rows decodes the cached rows of table into T.
func Rows[T any](c *Cache, table string) ([]T, error) {
	raw := c.Rows(table)
	out := make([]T, len(raw))
	for i, r := range raw {
		if err := json.Unmarshal(r, &out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Get returns the cached row of table with the given primary key values.
func (c *Cache) Get(table string, key ...any) (json.RawMessage, bool) {
	parts := make([]json.RawMessage, len(key))
	for i, k := range key {
		b, err := json.Marshal(k)
		if err != nil {
			return nil, false
		}
		parts[i] = b
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	tc := c.tables[table]
	if tc == nil {
		return nil, false
	}
	row, ok := tc.rows[joinKey(parts)]
	return row, ok
}

// Len returns the number of cached rows of table.
func (c *Cache) Len(table string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if tc := c.tables[table]; tc != nil {
		return len(tc.rows)
	}
	return 0
}

// Cursor returns the change id the cache reflects.
func (c *Cache) Cursor() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cursor
}

// WaitFor blocks until the cache reflects change id (a TxResult.ID) and
// the callbacks of the transactions up to it have run.
func (c *Cache) WaitFor(ctx context.Context, id int64) error {
	for {
		c.mu.RLock()
		cursor, changed := c.settled, c.changed
		c.mu.RUnlock()
		if cursor >= id {
			return nil
		}
		select {
		case <-changed:
		case <-c.done:
			return c.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Done is closed when the cache stops receiving updates; Err tells why.
func (c *Cache) Done() <-chan struct{} { return c.done }

// Err returns why the cache stopped, or nil while it is live.
func (c *Cache) Err() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.err
}

// Close stops the cache. A subscription of a Conn is unsubscribed; the
// connection stays open.
func (c *Cache) Close() error {
	if c.conn != nil {
		return c.conn.Unsubscribe(context.Background(), c.view)
	}
	return c.stream.Close()
}

// TxResult is the response of a reducer call.
type TxResult struct {
	Tx int64 `json:"tx"`
	ID int64 `json:"id"`
}

// CallError is a reducer call the server refused.
type CallError struct {
	Status  int
	Message string
}

func (e *CallError) Error() string {
	return fmt.Sprintf("client: call failed (%d): %s", e.Status, e.Message)
}

// Call runs a reducer and waits until the cache reflects its transaction,
// so the caller reads its own write right after Call returns.
func (c *Cache) Call(ctx context.Context, reducer string, args any) (TxResult, error) {
	if c.cfg.callURL == "" {
		return TxResult{}, errors.New("client: no call URL configured (WithCallURL)")
	}
	res, err := call(ctx, c.cfg, c.cfg.callURL+"/"+reducer, args)
	if err != nil {
		return res, err
	}
	return res, c.WaitFor(ctx, res.ID)
}

// Call runs a reducer without a cache: POST callURL/reducer.
func Call(ctx context.Context, callURL, reducer string, args any, opts ...Option) (TxResult, error) {
	cfg := config{httpClient: http.DefaultClient}
	for _, opt := range opts {
		opt(&cfg)
	}
	return call(ctx, cfg, strings.TrimRight(callURL, "/")+"/"+reducer, args)
}

func call(ctx context.Context, cfg config, url string, args any) (TxResult, error) {
	var res TxResult
	body, err := json.Marshal(args)
	if err != nil {
		return res, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return res, err
	}
	req.Header.Set("Content-Type", "application/json")
	if cfg.token != nil {
		if t := cfg.token(); t != "" {
			req.Header.Set("Authorization", "Bearer "+t)
		}
	}
	resp, err := cfg.httpClient.Do(req)
	if err != nil {
		return res, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return res, err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(data, &e) != nil || e.Error == "" {
			e.Error = strings.TrimSpace(string(data))
		}
		return res, &CallError{Status: resp.StatusCode, Message: e.Error}
	}
	err = json.Unmarshal(data, &res)
	return res, err
}

// rowKey identifies a row by its primary key values.
func rowKey(row json.RawMessage, key []string) string {
	var fields map[string]json.RawMessage
	if json.Unmarshal(row, &fields) != nil {
		return string(row)
	}
	parts := make([]json.RawMessage, len(key))
	for i, k := range key {
		parts[i] = fields[k]
	}
	return joinKey(parts)
}

func joinKey(parts []json.RawMessage) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, p := range parts {
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(p)
	}
	b.WriteByte(']')
	return b.String()
}

// sortedKeys orders keys like their values: numbers numerically, then text.
func sortedKeys(rows map[string]json.RawMessage) []string {
	type parsed struct {
		raw  string
		vals []any
	}
	keys := make([]parsed, 0, len(rows))
	for k := range rows {
		var vals []any
		_ = json.Unmarshal([]byte(k), &vals)
		keys = append(keys, parsed{k, vals})
	}
	slices.SortFunc(keys, func(a, b parsed) int {
		for i := range min(len(a.vals), len(b.vals)) {
			if c := compareJSON(a.vals[i], b.vals[i]); c != 0 {
				return c
			}
		}
		return cmp.Or(cmp.Compare(len(a.vals), len(b.vals)), strings.Compare(a.raw, b.raw))
	})
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k.raw
	}
	return out
}

func compareJSON(a, b any) int {
	fa, aNum := a.(float64)
	fb, bNum := b.(float64)
	switch {
	case aNum && bNum:
		return cmp.Compare(fa, fb)
	case aNum:
		return -1
	case bNum:
		return 1
	}
	return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
}

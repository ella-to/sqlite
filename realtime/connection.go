package realtime

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"ella.to/sse"
)

// A connection is one SSE stream that carries any number of named
// subscriptions, so a client needs a single stream (one HTTP connection)
// however many tables and filters it watches. Subscriptions are added,
// replaced and removed while the stream stays open.
//
// Every frame is typed "<subscription>:<kind>" (cards:snapshot,
// cards:change, ...). Each subscription keeps its own cursor: the changes
// of a transaction are written back to back, across every subscription
// they touch, and only the last frame of the transaction carries an SSE id.
// A client applies everything it buffered when it sees that id, and moves
// the cursor of each subscription that appeared in the unit to it.
//
// A connection does not survive a reconnect. The client opens a new one and
// declares its subscriptions with their cursors in the same request
// (subs=...), so resuming costs one round trip.

// ErrUnknownConnection is returned for a connection id that does not exist
// or belongs to another principal.
var ErrUnknownConnection = errors.New("realtime: unknown connection")

var viewIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// WithMaxSubscriptionsPerConnection caps the subscriptions one multiplexed
// connection may hold. Default 64.
func WithMaxSubscriptionsPerConnection(n int) Option {
	return func(o *options) error {
		if n <= 0 {
			return fmt.Errorf("%w: subscriptions per connection must be positive", ErrInvalid)
		}
		o.maxViews = n
		return nil
	}
}

// SubscriptionSpec is the JSON form of one subscription of a multiplexed
// connection:
//
//	{"id": "cards",
//	 "tables": [{"table": "cards", "ops": ["insert", "update"], "where": {"board": "eq.7"}}],
//	 "snapshot": true,
//	 "since": 1234}
//
// where values use the filter syntax of ParseFilter; a list applies several
// filters to one column. snapshot and since mean what they mean on a
// dedicated stream: a snapshot first (cache mode), resuming after since.
type SubscriptionSpec struct {
	ID       string      `json:"id"`
	Tables   []TableSpec `json:"tables"`
	Snapshot bool        `json:"snapshot,omitempty"`
	Since    *int64      `json:"since,omitempty"`
}

// TableSpec is one table of a SubscriptionSpec.
type TableSpec struct {
	Table string         `json:"table"`
	Ops   []string       `json:"ops,omitempty"`
	Where map[string]any `json:"where,omitempty"`
}

// Request converts the spec into a subscription request.
func (s SubscriptionSpec) Request() (Request, error) {
	if !viewIDRe.MatchString(s.ID) {
		return Request{}, fmt.Errorf("%w: subscription id %q must match %s", ErrInvalid, s.ID, viewIDRe)
	}
	req := Request{Since: -1, Snapshot: s.Snapshot}
	if s.Since != nil {
		if *s.Since < 0 {
			return req, fmt.Errorf("%w: since must not be negative", ErrInvalid)
		}
		req.Since = *s.Since
	}
	if len(s.Tables) == 0 {
		return req, fmt.Errorf("%w: subscription %q has no table", ErrInvalid, s.ID)
	}
	for _, t := range s.Tables {
		if err := validTableName(t.Table); err != nil {
			return req, err
		}
		ops, err := ParseOps(strings.Join(t.Ops, ","))
		if err != nil {
			return req, err
		}
		tr := TableRequest{Table: t.Table, Ops: ops}
		for col, v := range t.Where {
			var exprs []string
			switch v := v.(type) {
			case string:
				exprs = []string{v}
			case []any:
				for _, e := range v {
					s, ok := e.(string)
					if !ok {
						return req, fmt.Errorf("%w: filters on %q must be strings", ErrInvalid, col)
					}
					exprs = append(exprs, s)
				}
			default:
				return req, fmt.Errorf("%w: filter on %q must be a string or a list of strings", ErrInvalid, col)
			}
			for _, e := range exprs {
				c, err := ParseFilter(col, e)
				if err != nil {
					return req, err
				}
				tr.Where = append(tr.Where, c)
			}
		}
		req.Tables = append(req.Tables, tr)
	}
	return req, nil
}

type connection struct {
	e         *Engine
	id        string
	principal *Principal
	wake      chan struct{}

	mu      sync.Mutex
	views   map[string]*connView // current subscriptions
	pending []*connView          // added, not caught up by the writer yet
	removed []string             // unsubscribed, to announce
	closed  bool
}

type connView struct {
	id   string
	sub  *Subscriber
	gone *HistoryGoneError // the cursor is gone: announce a reset, drop

	// owned by the writer
	snap *Snapshot // not written yet: the first item of the sequence
	head *TxUpdate
}

func (e *Engine) openConnection(p *Principal) *connection {
	c := &connection{
		e:         e,
		id:        rand.Text(), // 128 bits: the id is a capability
		principal: p,
		wake:      make(chan struct{}, 1),
		views:     map[string]*connView{},
	}
	e.connsMu.Lock()
	e.conns[c.id] = c
	e.connsMu.Unlock()
	return c
}

// lookupConnection returns the connection id if it belongs to p.
func (e *Engine) lookupConnection(id string, p *Principal) (*connection, error) {
	e.connsMu.Lock()
	c := e.conns[id]
	e.connsMu.Unlock()
	if c == nil || c.principal.ID != p.ID {
		// another principal's connection looks like a missing one: ids
		// cannot be probed
		return nil, fmt.Errorf("%w: %q", ErrUnknownConnection, id)
	}
	return c, nil
}

// Connections returns the number of open multiplexed connections.
func (e *Engine) Connections() int {
	e.connsMu.Lock()
	defer e.connsMu.Unlock()
	return len(e.conns)
}

func (c *connection) notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// newView creates (and registers with the hub) the subscriber of one
// subscription. In cache mode a cursor that has been pruned is answered
// with a fresh snapshot; otherwise the client is told to reset.
func (c *connection) newView(ctx context.Context, id string, req Request) (*connView, error) {
	cacheMode := req.Snapshot
	if req.Since >= 0 {
		req.Snapshot = false
	}
	sub, err := c.e.subscribe(ctx, c.principal, req, c, id)
	var gone *HistoryGoneError
	if errors.As(err, &gone) {
		if !cacheMode {
			return &connView{id: id, gone: gone}, nil
		}
		req.Since, req.Snapshot = -1, true
		sub, err = c.e.subscribe(ctx, c.principal, req, c, id)
	}
	if err != nil {
		return nil, fmt.Errorf("subscription %q: %w", id, err)
	}
	return &connView{id: id, sub: sub}, nil
}

// add installs views, replacing subscriptions with the same id.
func (c *connection) add(views []*connView) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	count := len(c.views)
	for _, v := range views {
		if _, replaces := c.views[v.id]; !replaces {
			count++
		}
	}
	if max := c.e.opts.maxViews; count > max {
		return fmt.Errorf("%w: at most %d subscriptions per connection", ErrInvalid, max)
	}
	for _, v := range views {
		if old := c.views[v.id]; old != nil && old.sub != nil {
			old.sub.Close()
		}
		c.views[v.id] = v
		c.pending = append(c.pending, v)
	}
	c.notify()
	return nil
}

func (c *connection) remove(ids []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		v := c.views[id]
		if v == nil {
			continue
		}
		delete(c.views, id)
		if v.sub != nil {
			v.sub.Close()
		}
		c.removed = append(c.removed, id)
	}
	c.notify()
}

// drop forgets v without announcing it (it already said why it ended).
func (c *connection) drop(v *connView) {
	c.mu.Lock()
	if c.views[v.id] == v {
		delete(c.views, v.id)
	}
	c.mu.Unlock()
}

func (c *connection) close() {
	c.mu.Lock()
	c.closed = true
	for _, v := range c.views {
		if v.sub != nil {
			v.sub.Close()
		}
	}
	clear(c.views)
	c.mu.Unlock()
	c.e.connsMu.Lock()
	delete(c.e.conns, c.id)
	c.e.connsMu.Unlock()
}

// testFlushHook, when set by tests, runs after each burst is written.
var testFlushHook func()

// connWriter accumulates frames and writes them in bursts.
type connWriter struct {
	pusher *sse.HttpPusher
	buf    []byte
}

func (w *connWriter) frame(id []byte, event string, data []byte) {
	w.buf = appendFrame(w.buf, id, event, data)
}

func (w *connWriter) flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	if err := w.pusher.WriteEncoded(w.buf); err != nil {
		return err
	}
	if testFlushHook != nil {
		testFlushHook() // a slow network
	}
	if cap(w.buf) > 1<<20 {
		w.buf = nil // do not pin a burst's buffer forever
	} else {
		w.buf = w.buf[:0]
	}
	return w.pusher.Flush()
}

// serve writes the connection's stream until ctx ends, the engine closes or
// a subscription falls behind (the client then reconnects and resumes).
func (c *connection) serve(ctx context.Context, pusher *sse.HttpPusher, maxBatch int) error {
	w := &connWriter{pusher: pusher}
	var live []*connView
	for {
		// apply subscription changes made by control requests
		c.mu.Lock()
		pending, removed := c.pending, c.removed
		c.pending, c.removed = nil, nil
		current := make(map[*connView]bool, len(c.views))
		for _, v := range c.views {
			current[v] = true
		}
		c.mu.Unlock()

		live = deleteViews(live, current)
		for _, id := range removed {
			w.frame(nil, id+":unsubscribed", []byte("{}"))
		}
		for _, v := range pending {
			if !current[v] {
				continue // replaced or removed before it started
			}
			if v.gone != nil {
				w.frame(nil, v.id+":"+EventReset, goneData(v.gone))
				c.drop(v)
				continue
			}
			// a snapshot is written at its cursor's place in the merge;
			// without one the subscription is announced right away
			if v.snap = v.sub.Snapshot(); v.snap == nil {
				w.frame(nil, v.id+":"+EventReady, fmt.Appendf(nil, `{"start":%d,"snapshot":false}`, v.sub.Start()))
			}
			live = append(live, v)
		}

		// merge every subscription's sequence (snapshot, replay, live) in
		// change id order
		units := 0
		limit := c.e.hub.lastID.Load()
		for units < maxBatch {
			unit, err := nextUnit(ctx, live, limit)
			if err != nil {
				return err
			}
			if unit == nil {
				break
			}
			w.buf = appendUnit(w.buf, unit)
			units++
			if len(w.buf) > 64<<10 {
				if err := w.flush(); err != nil {
					return err
				}
			}
		}
		if err := w.flush(); err != nil {
			return err
		}
		for _, v := range live {
			if err := v.sub.Err(); err != nil && !errors.Is(err, ErrClosed) {
				return err // fell behind: the client reconnects and resumes
			}
			// ErrClosed: a control request removed or replaced v since
			// current was read, and its wake is pending: the next round
			// drops v. (When the engine closes, the select below returns.)
		}
		if units == maxBatch {
			continue
		}

		select {
		case <-c.wake:
		case <-ctx.Done():
			return ctx.Err()
		case <-c.e.closed:
			return ErrClosed
		}
	}
}

type unitItem struct {
	view string
	u    *TxUpdate
	snap *Snapshot // a snapshot instead of an update
	v    *connView
}

func (it unitItem) id() int64 {
	if it.snap != nil {
		return it.snap.Cursor
	}
	return it.u.ID
}

// peek returns the next item of v's sequence: its snapshot, then replayed
// history (read from the log here, on the writer), then live updates.
func (v *connView) peek(ctx context.Context) (unitItem, bool, error) {
	if v.snap != nil {
		return unitItem{view: v.id, snap: v.snap, v: v}, true, nil
	}
	if v.head == nil {
		s := v.sub
		for s.replaying && v.head == nil {
			u, err := s.nextReplay(ctx)
			if errors.Is(err, ErrClosed) {
				return unitItem{}, false, nil // v is being dropped, see serve
			}
			if err != nil {
				return unitItem{}, false, err
			}
			if u != nil && u.ID > s.cursor {
				v.head = u
			}
		}
		if v.head == nil {
			v.head = s.tryNextTx()
		}
	}
	if v.head == nil {
		return unitItem{}, false, nil
	}
	return unitItem{view: v.id, u: v.head, v: v}, true, nil
}

// pop consumes the item peek returned.
func (v *connView) pop(it unitItem) {
	if it.snap != nil {
		v.snap = nil
		return
	}
	v.head = nil
	if it.u.ID > v.sub.cursor {
		v.sub.cursor = it.u.ID
	}
}

// nextUnit pops, across subscriptions, every item of the lowest pending
// change id that the hub has completely dispatched (id <= limit): the parts
// of one transaction in different subscriptions are always written as one
// unit, during catch up as much as live.
func nextUnit(ctx context.Context, live []*connView, limit int64) ([]unitItem, error) {
	min := int64(math.MaxInt64)
	heads := make([]unitItem, 0, len(live))
	for _, v := range live {
		it, ok, err := v.peek(ctx)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		heads = append(heads, it)
		if it.id() < min {
			min = it.id()
		}
	}
	if min > limit {
		return nil, nil
	}
	var unit []unitItem
	for _, it := range heads {
		if it.id() == min {
			it.v.pop(it)
			unit = append(unit, it)
		}
	}
	return unit, nil
}

// appendUnit writes the frames of one unit; only the last carries the id.
func appendUnit(buf []byte, unit []unitItem) []byte {
	total := 0
	for _, it := range unit {
		if it.snap != nil {
			total++ // the ready frame closing the snapshot
		} else {
			total += max(len(it.u.Events), 1)
		}
	}
	var idBuf [20]byte
	id := strconv.AppendInt(idBuf[:0], unit[0].id(), 10)
	n := 0
	frameID := func() []byte {
		n++
		if n == total {
			return id
		}
		return nil
	}
	for _, it := range unit {
		if it.snap != nil {
			buf = appendSnapshotFrames(buf, it.view+":"+EventSnapshot, it.snap)
			ready := fmt.Appendf(nil, `{"start":%d,"snapshot":true}`, it.v.sub.Start())
			buf = appendFrame(buf, frameID(), it.view+":"+EventReady, ready)
			continue
		}
		if len(it.u.Events) == 0 {
			buf = appendFrame(buf, frameID(), it.view+":"+EventCheckpoint, checkpointData(it.u.ID))
			continue
		}
		for _, ev := range it.u.Events {
			buf = appendFrame(buf, frameID(), it.view+":"+EventChange, ev.Data)
		}
	}
	return buf
}

func appendFrame(buf, id []byte, event string, data []byte) []byte {
	out, err := sse.AppendMessage(buf, id, event, data)
	if err != nil {
		panic(err) // ids are digits and event names validated: cannot happen
	}
	return out
}

func appendSnapshotFrames(buf []byte, event string, snap *Snapshot) []byte {
	seq := 0
	for _, t := range snap.Tables {
		key, _ := json.Marshal(t.Key)
		for start := 0; start == 0 || start < len(t.Rows); start += snapshotChunk {
			rows := t.Rows[start:min(start+snapshotChunk, len(t.Rows))]
			buf = appendFrame(buf, nil, event, snapshotData(seq, t.Table, key, rows))
			seq++
		}
	}
	return buf
}

func snapshotData(seq int, table string, key []byte, rows []json.RawMessage) []byte {
	d := fmt.Appendf(nil, `{"seq":%d,"table":`, seq)
	d = appendJSONString(d, table)
	d = append(d, `,"key":`...)
	d = append(d, key...)
	d = append(d, `,"rows":[`...)
	for i, r := range rows {
		if i > 0 {
			d = append(d, ',')
		}
		d = append(d, r...)
	}
	return append(d, "]}"...)
}

func goneData(g *HistoryGoneError) []byte {
	return fmt.Appendf(nil, `{"since":%d,"pruned_upto":%d,"head":%d}`, g.Since, g.PrunedUpTo, g.Head)
}

func deleteViews(live []*connView, current map[*connView]bool) []*connView {
	out := live[:0]
	for _, v := range live {
		if current[v] {
			out = append(out, v)
		}
	}
	clear(live[len(out):])
	return out
}

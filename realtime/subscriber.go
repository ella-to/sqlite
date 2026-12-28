package realtime

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync"

	"ella.to/sqlite"
)

// Request describes what a subscriber wants to receive.
type Request struct {
	Tables []TableRequest
	// Since is the resume cursor: the id of the last change the client has
	// seen (its SSE Last-Event-ID, or a cursor returned by Snapshot).
	// Changes after it are replayed from the log before live delivery
	// starts. A negative value means "live changes only".
	Since int64
	// Snapshot loads every currently visible row of the requested tables
	// (Subscriber.Snapshot) from one consistent read, then streams changes
	// from that point: the basis of a client side cache. Since is ignored.
	Snapshot bool
}

// TableRequest subscribes to one table.
type TableRequest struct {
	Table string
	// Ops limits the delivered operations (after visibility transitions are
	// applied). Zero means all.
	Ops Op
	// Where narrows the rows, all conditions must match. Conditions may only
	// reference columns the principal is allowed to see, otherwise a filter
	// could be used to probe hidden values.
	Where []Cond
}

// tableSub is a TableRequest compiled against the principal's policies.
type tableSub struct {
	info     *tableInfo
	ops      Op
	where    []Cond
	policies []*Policy
	full     bool // some policy allows every row and column
	fast     bool // full and no filter: no row needs decoding

	pos int // index in hub.byTable[info.name], guarded by hub.mu
}

// Subscriber receives the events of one subscription. Read them with Next
// or Events; always Close it.
type Subscriber struct {
	e         *Engine
	principal *Principal
	roles     map[string]struct{}
	tables    map[string]*tableSub
	names     []string

	ch        chan *TxUpdate
	done      chan struct{}
	closeOnce sync.Once
	err       error

	// owned by the hub, guarded by hub.mu
	dead       bool
	lastQueued int64
	acc        []*Event // visible events of the transaction being dispatched

	// owned by the consuming goroutine
	start      int64 // last change id not delivered live
	cursor     int64 // last event id handed out
	replaying  bool
	replayNext int64
	page       []*TxUpdate
	flat       []*Event // rest of the update being handed out by Next
	flatEnd    int64    // its id: the cursor once flat is drained
	snapshot   *Snapshot

	// set when the subscriber is one subscription of a multiplexed
	// connection: the hub wakes conn instead of relying on channel reads
	conn *connection
	view string
}

// Subscribe registers a subscription for principal. It fails with
// ErrForbidden when a requested table is not covered by any of the
// principal's policies, ErrUnknownTable for untracked tables and a
// *HistoryGoneError when Since points to pruned history.
func (e *Engine) Subscribe(ctx context.Context, p *Principal, req Request) (*Subscriber, error) {
	return e.subscribe(ctx, p, req, nil, "")
}

func (e *Engine) subscribe(ctx context.Context, p *Principal, req Request, conn *connection, view string) (*Subscriber, error) {
	if p == nil {
		p = &Principal{}
	}
	if len(req.Tables) == 0 {
		return nil, fmt.Errorf("%w: no table requested", ErrInvalid)
	}
	select {
	case <-e.closed:
		return nil, ErrClosed
	default:
	}

	s := &Subscriber{
		e:         e,
		principal: p,
		tables:    make(map[string]*tableSub, len(req.Tables)),
		ch:        make(chan *TxUpdate, e.opts.bufferSize),
		done:      make(chan struct{}),
		conn:      conn,
		view:      view,
	}
	if err := e.compile(s, req); err != nil {
		return nil, err
	}

	if req.Snapshot {
		snap, err := e.loadSnapshot(ctx, s)
		if err != nil {
			return nil, err
		}
		s.snapshot = snap
		req.Since = snap.Cursor
	} else if req.Since >= 0 {
		var head, pruned int64
		err := e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) (err error) {
			if head, err = readHead(ctx, conn); err != nil {
				return err
			}
			pruned, err = readPrunedUpTo(ctx, conn)
			return err
		})
		if err != nil {
			return nil, err
		}
		if req.Since < pruned || req.Since > head {
			return nil, &HistoryGoneError{Since: req.Since, PrunedUpTo: pruned, Head: head}
		}
	}

	start, err := e.hub.register(s)
	if err != nil {
		return nil, err
	}
	s.start = start
	s.cursor = start
	if req.Since >= 0 {
		// the hub may lag behind the head we validated against: events up
		// to Since can still arrive live, cursor filters them out
		s.cursor = req.Since
		if req.Since < start {
			s.replaying = true
			s.replayNext = req.Since
		}
	}
	return s, nil
}

func (e *Engine) compile(s *Subscriber, req Request) error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	s.roles = e.expandRoles(s.principal.Roles)

	for _, tr := range req.Tables {
		if _, dup := s.tables[tr.Table]; dup {
			return fmt.Errorf("%w: table %q requested twice", ErrInvalid, tr.Table)
		}
		info, ok := e.tables[tr.Table]
		if !ok {
			return fmt.Errorf("%w: %q", ErrUnknownTable, tr.Table)
		}
		ts := &tableSub{info: info, ops: tr.Ops, where: slices.Clone(tr.Where)}
		if ts.ops == 0 {
			ts.ops = OpAll
		}
		for _, p := range e.policies[tr.Table] {
			if !p.appliesTo(s.roles) {
				continue
			}
			ts.policies = append(ts.policies, p)
			if p.Rule == nil && p.colset == nil {
				ts.full = true
			}
		}
		if len(ts.policies) == 0 {
			return fmt.Errorf("%w: no policy grants access to %q", ErrForbidden, tr.Table)
		}
		// unconditional policies first: they end the evaluation early
		slices.SortStableFunc(ts.policies, func(a, b *Policy) int {
			return boolInt(a.Rule != nil) - boolInt(b.Rule != nil)
		})
		for _, w := range ts.where {
			i, ok := info.colIndex[w.Column]
			if !ok {
				return fmt.Errorf("%w: filter on unknown column %q of %q", ErrInvalid, w.Column, tr.Table)
			}
			for _, p := range ts.policies {
				if p.colset != nil && !p.colset.has(i) {
					return fmt.Errorf("%w: filter on column %q of %q which is hidden by policy %q", ErrForbidden, w.Column, tr.Table, p.Name)
				}
			}
		}
		ts.fast = ts.full && len(ts.where) == 0
		s.tables[tr.Table] = ts
		s.names = append(s.names, tr.Table)
	}
	return nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// match decides what, if anything, the subscriber sees of change c.
func (ts *tableSub) match(ec *evalCtx, p *Principal, c *Change, sendOld bool) (*Event, error) {
	var (
		op               Op
		newCols, oldCols colset
	)
	switch c.Op {
	case OpInsert:
		ok, cols, err := ts.visible(ec, p, c, false)
		if !ok {
			return nil, err
		}
		op, newCols = OpInsert, cols
	case OpDelete:
		ok, cols, err := ts.visible(ec, p, c, true)
		if !ok {
			return nil, err
		}
		op, oldCols = OpDelete, cols
	case OpUpdate:
		nOK, nCols, nErr := ts.visible(ec, p, c, false)
		oOK, oCols, oErr := ts.visible(ec, p, c, true)
		switch {
		case nOK && oOK:
			op, newCols, oldCols = OpUpdate, nCols, oCols
		case nOK:
			if oErr != nil {
				// unknown whether the client saw the row before: do not
				// guess, withhold the event
				return nil, oErr
			}
			op, newCols = OpInsert, nCols // the row entered the view
		case oOK:
			if nErr != nil {
				return nil, nErr
			}
			op, oldCols = OpDelete, oCols // the row left the view
		default:
			return nil, errors.Join(nErr, oErr)
		}
	default:
		return nil, fmt.Errorf("realtime: unknown op %d in change %d", c.Op, c.ID)
	}
	if ts.ops&op == 0 {
		return nil, nil
	}
	return c.event(ts.info, op, newCols, oldCols, sendOld)
}

// visible evaluates the filter and the policies against one row image. It
// returns the visible columns (nil for all).
func (ts *tableSub) visible(ec *evalCtx, p *Principal, c *Change, old bool) (bool, colset, error) {
	if ts.fast {
		return true, nil, nil
	}
	row, err := c.row(old)
	if err != nil {
		return false, nil, err
	}
	for _, w := range ts.where {
		if !w.match(p, row) {
			return false, nil, nil
		}
	}
	if ts.full {
		return true, nil, nil
	}

	var (
		cols     colset // aliases a policy's colset until a union needs a copy
		owned    bool
		allowed  bool
		firstErr error
	)
	for _, pol := range ts.policies {
		if pol.Rule != nil {
			ok, err := pol.Rule.eval(ec, p, row)
			if err != nil {
				firstErr = cmpOr(firstErr, err)
				continue
			}
			if !ok {
				continue
			}
		}
		if pol.colset == nil {
			return true, nil, nil
		}
		switch {
		case cols == nil:
			cols = pol.colset // read only: no copy in the common one-policy case
		case !owned:
			cols = cols.clone()
			owned = true
			cols.union(pol.colset)
		default:
			cols.union(pol.colset)
		}
		allowed = true
	}
	if allowed {
		return true, cols, nil
	}
	return false, nil, firstErr
}

func cmpOr(a, b error) error {
	if a != nil {
		return a
	}
	return b
}

// Principal returns the principal of the subscription.
func (s *Subscriber) Principal() *Principal { return s.principal }

// Start returns the change id the subscription went live at.
func (s *Subscriber) Start() int64 { return s.start }

// Cursor returns the id of the last event handed out by Next: the position
// to resume from.
func (s *Subscriber) Cursor() int64 { return s.cursor }

// Done is closed when the subscription ends (Close, Engine.Close or
// ErrSlowConsumer); Err then reports why.
func (s *Subscriber) Done() <-chan struct{} { return s.done }

// Err returns why the subscription ended, or nil while it is live.
func (s *Subscriber) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}

// Close ends the subscription.
func (s *Subscriber) Close() error {
	s.e.hub.remove(s)
	s.fail(ErrClosed)
	return nil
}

func (s *Subscriber) fail(err error) {
	s.closeOnce.Do(func() {
		s.err = err
		close(s.done)
	})
}

// Snapshot returns the rows loaded for a Request with Snapshot set, or nil.
func (s *Subscriber) Snapshot() *Snapshot { return s.snapshot }

// NextTx blocks until the next transaction update, replaying missed
// changes first when the subscription was created with a Since cursor.
// Updates without events are checkpoints. Use either NextTx or Next on a
// subscriber, not both; neither is safe for concurrent use.
func (s *Subscriber) NextTx(ctx context.Context) (*TxUpdate, error) {
	for {
		if s.replaying {
			u, err := s.nextReplay(ctx)
			if err != nil {
				return nil, err
			}
			if u != nil {
				s.cursor = u.ID
				return u, nil
			}
			continue
		}
		select {
		case u := <-s.ch:
			if u.ID <= s.cursor {
				continue
			}
			s.cursor = u.ID
			return u, nil
		case <-s.done:
			return nil, s.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// tryNextTx returns an already available update without blocking, or nil.
func (s *Subscriber) tryNextTx() *TxUpdate {
	for {
		if s.replaying {
			if len(s.page) == 0 {
				return nil
			}
			u := s.page[0]
			s.page = s.page[1:]
			s.cursor = u.ID
			return u
		}
		select {
		case u := <-s.ch:
			if u.ID <= s.cursor {
				continue
			}
			s.cursor = u.ID
			return u
		default:
			return nil
		}
	}
}

// Next returns the next event, one change at a time: the events of a
// transaction update are handed out in order, a checkpoint is returned as
// an event for which IsCheckpoint is true. Cursor only advances once every
// event of a transaction has been returned.
func (s *Subscriber) Next(ctx context.Context) (*Event, error) {
	if len(s.flat) == 0 {
		cursor := s.cursor
		u, err := s.NextTx(ctx)
		if err != nil {
			return nil, err
		}
		if u.IsCheckpoint() {
			return &Event{ID: u.ID}, nil
		}
		s.flat, s.flatEnd = u.Events, u.ID
		s.cursor = cursor // restored below once the whole update is out
	}
	ev := s.flat[0]
	s.flat = s.flat[1:]
	if len(s.flat) == 0 {
		s.flat = nil
		s.cursor = s.flatEnd
	}
	return ev, nil
}

// NextBatch blocks for one update, then appends every update that is
// already available, up to max. Use it to write a burst with one flush.
func (s *Subscriber) NextBatch(ctx context.Context, buf []*TxUpdate, max int) ([]*TxUpdate, error) {
	u, err := s.NextTx(ctx)
	if err != nil {
		return buf, err
	}
	buf = append(buf, u)
	for len(buf) < max {
		u := s.tryNextTx()
		if u == nil {
			break
		}
		buf = append(buf, u)
	}
	return buf, nil
}

// Events iterates over events until ctx is done or the subscription ends.
// The final error, if any, is yielded with a nil event.
func (s *Subscriber) Events(ctx context.Context) iter.Seq2[*Event, error] {
	return func(yield func(*Event, error) bool) {
		for {
			ev, err := s.Next(ctx)
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(ev, nil) {
				return
			}
		}
	}
}

// Updates iterates over transaction updates, like Events does for events.
func (s *Subscriber) Updates(ctx context.Context) iter.Seq2[*TxUpdate, error] {
	return func(yield func(*TxUpdate, error) bool) {
		for {
			u, err := s.NextTx(ctx)
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(u, nil) {
				return
			}
		}
	}
}

const replayPageSize = 256

// nextReplay returns the next replayed update. It returns (nil, nil) when a
// page held nothing visible; replaying turns false once the log has been
// read up to start.
func (s *Subscriber) nextReplay(ctx context.Context) (*TxUpdate, error) {
	if len(s.page) > 0 {
		u := s.page[0]
		s.page = s.page[1:]
		return u, nil
	}
	select {
	case <-s.done:
		return nil, s.err
	default:
	}
	if s.replayNext >= s.start {
		s.replaying = false
		s.page = nil
		if s.cursor < s.start {
			// tell the client it has seen everything up to start
			return newCheckpoint(s.start), nil
		}
		return nil, nil
	}

	// read a page and check it against the policies on one connection, in
	// one read transaction, so a replay never holds a pooled connection
	// while waiting for another
	var page []*TxUpdate
	var last int64
	err := s.e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) (err error) {
		changes, err := readWholeTx(ctx, conn, s.replayNext, s.start, s.names, replayPageSize)
		if err != nil || len(changes) == 0 {
			return err
		}
		last = changes[len(changes)-1].ID
		ec := newEvalCtx(ctx, conn)
		ec.roles = s.roles
		page, err = s.matchPage(ec, changes)
		return err
	})
	if err != nil {
		return nil, err
	}
	if last == 0 {
		s.replayNext = s.start
		return nil, nil
	}
	s.replayNext = last
	s.page = append(s.page, page...)
	return nil, nil
}

// matchPage turns replayed changes into the updates this subscriber may
// see, one per transaction with visible events.
func (s *Subscriber) matchPage(ec *evalCtx, changes []*Change) ([]*TxUpdate, error) {
	var page []*TxUpdate
	sendOld := s.e.opts.sendOldRecord
	for start := 0; start < len(changes); {
		end := start + 1
		if tx := changes[start].Tx; tx != 0 {
			for end < len(changes) && changes[end].Tx == tx {
				end++
			}
		}
		group := changes[start:end]
		start = end
		var events []*Event
		for _, c := range group {
			ev, err := s.tables[c.Table].match(ec, s.principal, c, sendOld)
			if err != nil {
				s.e.log.Warn("realtime: access check failed, event withheld",
					"table", c.Table, "change", c.ID, "principal", s.principal.ID, "error", err)
				continue
			}
			if ev != nil {
				events = append(events, ev)
			}
		}
		if len(events) > 0 {
			last := group[len(group)-1]
			end, err := txEnd(ec, last)
			if err != nil {
				return nil, err
			}
			page = append(page, &TxUpdate{Tx: last.Tx, ID: end, Events: events})
		}
	}
	return page, nil
}

// txEnd returns the id of the last change of c's transaction. A replay
// reads only the subscribed tables, so the last change it saw may not be
// the transaction's last one; live updates carry the true end, and every
// subscription must agree on it (a multiplexed connection merges the parts
// of one transaction by it). Changes of a transaction are consecutive, so
// the end is just before the first later change of another transaction.
func txEnd(ec *evalCtx, c *Change) (int64, error) {
	if c.Tx == 0 {
		return c.ID, nil
	}
	conn, err := ec.conn()
	if err != nil {
		return 0, err
	}
	next, err := readInt(ec.ctx, conn, `SELECT id FROM _realtime_changes WHERE id > ? AND tx != ? ORDER BY id LIMIT 1`, c.ID, c.Tx)
	if err != nil {
		return 0, err
	}
	if next == 0 { // the transaction is the newest in the log
		return readHead(ec.ctx, conn)
	}
	return next - 1, nil
}

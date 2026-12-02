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
}

// Subscriber receives the events of one subscription. Read them with Next
// or Events; always Close it.
type Subscriber struct {
	e         *Engine
	principal *Principal
	roles     map[string]struct{}
	tables    map[string]*tableSub
	names     []string

	ch        chan *Event
	done      chan struct{}
	closeOnce sync.Once
	err       error

	// owned by the hub, guarded by hub.mu
	dead       bool
	lastQueued int64

	// owned by the consuming goroutine
	start      int64 // last change id not delivered live
	cursor     int64 // last event id handed out
	replaying  bool
	replayNext int64
	page       []*Event
}

// Subscribe registers a subscription for principal. It fails with
// ErrForbidden when a requested table is not covered by any of the
// principal's policies, ErrUnknownTable for untracked tables and a
// *HistoryGoneError when Since points to pruned history.
func (e *Engine) Subscribe(ctx context.Context, p *Principal, req Request) (*Subscriber, error) {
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
		ch:        make(chan *Event, e.opts.bufferSize),
		done:      make(chan struct{}),
	}
	if err := e.compile(s, req); err != nil {
		return nil, err
	}

	if req.Since >= 0 {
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

// Next blocks until the next event, replaying missed changes first when the
// subscription was created with a Since cursor. Next is not safe for
// concurrent use.
func (s *Subscriber) Next(ctx context.Context) (*Event, error) {
	for {
		if s.replaying {
			ev, err := s.nextReplay(ctx)
			if err != nil {
				return nil, err
			}
			if ev != nil {
				s.cursor = ev.ID
				return ev, nil
			}
			continue
		}
		select {
		case ev := <-s.ch:
			if ev.ID <= s.cursor {
				continue
			}
			s.cursor = ev.ID
			return ev, nil
		case <-s.done:
			return nil, s.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// tryNext returns an already available event without blocking, or nil.
func (s *Subscriber) tryNext() *Event {
	for {
		if s.replaying {
			if len(s.page) == 0 {
				return nil
			}
			ev := s.page[0]
			s.page = s.page[1:]
			s.cursor = ev.ID
			return ev
		}
		select {
		case ev := <-s.ch:
			if ev.ID <= s.cursor {
				continue
			}
			s.cursor = ev.ID
			return ev
		default:
			return nil
		}
	}
}

// NextBatch blocks for one event, then appends every event that is already
// available, up to max. Use it to write a burst with a single flush.
func (s *Subscriber) NextBatch(ctx context.Context, buf []*Event, max int) ([]*Event, error) {
	ev, err := s.Next(ctx)
	if err != nil {
		return buf, err
	}
	buf = append(buf, ev)
	for len(buf) < max {
		ev := s.tryNext()
		if ev == nil {
			break
		}
		buf = append(buf, ev)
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

const replayPageSize = 256

// nextReplay returns the next replayed event. It returns (nil, nil) when a
// page held nothing visible; replaying turns false once the log has been
// read up to start.
func (s *Subscriber) nextReplay(ctx context.Context) (*Event, error) {
	if len(s.page) > 0 {
		ev := s.page[0]
		s.page = s.page[1:]
		return ev, nil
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

	var changes []*Change
	err := s.e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) (err error) {
		changes, err = readChanges(ctx, conn, s.replayNext, s.start, s.names, replayPageSize)
		return err
	})
	if err != nil {
		return nil, err
	}
	if len(changes) == 0 {
		s.replayNext = s.start
		return nil, nil
	}
	s.replayNext = changes[len(changes)-1].ID

	ec := newEvalCtx(ctx, s.e.db)
	ec.roles = s.roles
	defer ec.release()
	sendOld := s.e.opts.sendOldRecord
	for _, c := range changes {
		ts := s.tables[c.Table]
		ev, err := ts.match(ec, s.principal, c, sendOld)
		if err != nil {
			s.e.log.Warn("realtime: access check failed, event withheld",
				"table", c.Table, "change", c.ID, "principal", s.principal.ID, "error", err)
			continue
		}
		if ev != nil {
			s.page = append(s.page, ev)
		}
	}
	return nil, nil
}

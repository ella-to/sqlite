package realtime

import (
	"sync"
	"sync/atomic"
	"time"

	"ella.to/sqlite"
)

// hub tails the change log and fans changes out to subscribers. All
// dispatching happens on one goroutine; network writes happen on each
// subscriber's own goroutine, so a slow client never stalls the others.
type hub struct {
	e    *Engine
	wake chan struct{}

	// conn is the dispatcher's own connection, owned by run: changes are
	// read and SQL policy rules evaluated on it, never on a pooled one
	conn *sqlite.Conn

	// lastID is the newest change dispatched. It is only advanced while mu
	// is held, so a subscriber registering under mu knows exactly which
	// changes it will receive live and which it must replay.
	lastID atomic.Int64

	mu        sync.Mutex
	byTable   map[string][]entry
	subs      map[*Subscriber]struct{}
	ec        *evalCtx
	lastSweep time.Time
	touched   []*Subscriber // scratch: subscribers with events in the current transaction

	// wantCP maps a principal id to a change id that principal's
	// subscribers must be told about promptly: the caller of a reducer
	// waits for its cursor to pass the transaction it made, even when the
	// transaction changed nothing it can see.
	wantCP map[string]int64

	// woken collects the multiplexed connections that received updates in
	// the current step: each is woken once, after the whole batch has been
	// queued, so its writer never sees part of a transaction
	woken map[*connection]struct{}
}

type entry struct {
	sub *Subscriber
	ts  *tableSub
}

func newHub(e *Engine, head int64, conn *sqlite.Conn) *hub {
	h := &hub{
		e:       e,
		wake:    make(chan struct{}, 1),
		conn:    conn,
		byTable: map[string][]entry{},
		subs:    map[*Subscriber]struct{}{},
		ec:      newEvalCtx(e.ctx, conn),
		wantCP:  map[string]int64{},
		woken:   map[*connection]struct{}{},
	}
	h.lastID.Store(head)
	return h
}

func (h *hub) notify() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

func (h *hub) run() {
	defer h.conn.Close()
	var tick <-chan time.Time
	if d := h.e.opts.pollInterval; d > 0 {
		t := time.NewTicker(d)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-h.e.ctx.Done():
			return
		case <-h.wake:
		case <-tick:
		}
		for {
			more, err := h.step()
			if err != nil {
				if h.e.ctx.Err() == nil {
					h.e.log.Error("realtime: dispatch failed", "error", err)
				}
				break
			}
			if !more {
				break
			}
		}
	}
}

// step reads and dispatches one batch. It reports whether a full batch was
// read, i.e. more changes are probably waiting.
func (h *hub) step() (more bool, err error) {
	ctx := h.e.ctx
	h.mu.Lock()
	defer h.mu.Unlock()
	defer h.wakeConnsLocked() // runs before the unlock

	after := h.lastID.Load()
	if len(h.subs) == 0 {
		// nobody listens: skip reading and decoding the changes entirely
		var head int64
		err := h.read(func(conn *sqlite.Conn) (err error) {
			head, err = readHead(ctx, conn)
			return err
		})
		if err != nil {
			return false, err
		}
		if head > after {
			h.lastID.Store(head)
		}
		clear(h.wantCP)
		return false, nil
	}

	// changes are read and checked against the policies in one read
	// transaction on the dispatcher's own connection
	var n int
	err = h.read(func(conn *sqlite.Conn) error {
		changes, err := readWholeTx(ctx, conn, after, 0, nil, h.e.opts.batchSize)
		if err != nil {
			return err
		}
		n = len(changes)
		if n > 0 {
			h.dispatchLocked(changes)
			h.lastID.Store(changes[n-1].ID)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	h.checkpointWaitersLocked()
	h.sweepLocked()
	return n >= h.e.opts.batchSize, nil
}

// read runs fn in a read transaction on the dispatcher's connection.
func (h *hub) read(fn func(conn *sqlite.Conn) error) (err error) {
	defer h.conn.Save()(&err)
	return fn(h.conn)
}

// dispatchLocked delivers changes transaction by transaction: each
// subscriber receives one TxUpdate per transaction it can see something
// of, so it never observes half of a transaction.
func (h *hub) dispatchLocked(changes []*Change) {
	var dead []*Subscriber
	defer h.ec.reset()

	for start := 0; start < len(changes); {
		end := start + 1
		if tx := changes[start].Tx; tx != 0 {
			for end < len(changes) && changes[end].Tx == tx {
				end++
			}
		}
		dead = h.dispatchTxLocked(changes[start:end], dead)
		start = end
	}

	for _, s := range dead {
		h.removeLocked(s)
		s.fail(ErrSlowConsumer)
		h.touchLocked(s) // its connection must notice and end the stream
	}
}

// testDispatchHook, when set by tests, runs before each update is queued,
// widening the window in which a reader could observe a half queued
// transaction.
var testDispatchHook func()

func (h *hub) touchLocked(s *Subscriber) {
	if s.conn != nil {
		h.woken[s.conn] = struct{}{}
	}
}

func (h *hub) wakeConnsLocked() {
	for c := range h.woken {
		c.notify()
	}
	clear(h.woken)
}

func (h *hub) dispatchTxLocked(group []*Change, dead []*Subscriber) []*Subscriber {
	sendOld := h.e.opts.sendOldRecord
	touched := h.touched[:0]
	for _, c := range group {
		for _, en := range h.byTable[c.Table] {
			s := en.sub
			if s.dead {
				continue
			}
			h.ec.roles = s.roles
			ev, err := en.ts.match(h.ec, s.principal, c, sendOld)
			if err != nil {
				h.e.log.Warn("realtime: access check failed, event withheld",
					"table", c.Table, "change", c.ID, "principal", s.principal.ID, "error", err)
				continue
			}
			if ev == nil {
				continue
			}
			if len(s.acc) == 0 {
				touched = append(touched, s)
			}
			s.acc = append(s.acc, ev)
		}
	}

	last := group[len(group)-1]
	for _, s := range touched {
		if s.dead {
			s.acc = s.acc[:0]
			continue
		}
		var u *TxUpdate
		if len(s.acc) == 1 && s.acc[0].ID == last.ID {
			// the common one-change transaction: identical views share the
			// update and its encoded frame
			ev := s.acc[0]
			if ev.single == nil {
				ev.single = &TxUpdate{Tx: last.Tx, ID: last.ID, Events: []*Event{ev}}
			}
			u = ev.single
			s.acc = s.acc[:0]
		} else {
			u = &TxUpdate{Tx: last.Tx, ID: last.ID, Events: s.acc}
			s.acc = nil // the update owns the slice now
		}
		if testDispatchHook != nil {
			testDispatchHook()
		}
		select {
		case s.ch <- u:
			s.lastQueued = last.ID
			h.touchLocked(s)
		default:
			s.dead = true
			dead = append(dead, s)
		}
	}
	clear(touched)
	h.touched = touched[:0]
	return dead
}

// requestCheckpoint asks for a prompt checkpoint to principal's
// subscribers once the dispatcher has passed change id.
func (h *hub) requestCheckpoint(principal string, id int64) {
	if principal == "" || id <= 0 {
		return
	}
	h.mu.Lock()
	if id > h.wantCP[principal] {
		h.wantCP[principal] = id
	}
	h.mu.Unlock()
}

func (h *hub) checkpointWaitersLocked() {
	if len(h.wantCP) == 0 {
		return
	}
	head := h.lastID.Load()
	var cp *TxUpdate
	for s := range h.subs {
		want, ok := h.wantCP[s.principal.ID]
		if !ok || head < want || s.lastQueued >= head {
			continue
		}
		if cp == nil {
			cp = newCheckpoint(head)
		}
		select {
		case s.ch <- cp:
			s.lastQueued = head
			h.touchLocked(s)
		default:
		}
	}
	for p, want := range h.wantCP {
		if head >= want {
			delete(h.wantCP, p)
		}
	}
}

// sweepLocked sends checkpoints to subscribers that have not been told about
// the newest change id for a while.
func (h *hub) sweepLocked() {
	every := h.e.opts.checkpointInterval
	if every <= 0 || time.Since(h.lastSweep) < every {
		return
	}
	h.lastSweep = time.Now()
	head := h.lastID.Load()
	var cp *TxUpdate
	for s := range h.subs {
		if s.lastQueued >= head {
			continue
		}
		if cp == nil {
			cp = newCheckpoint(head)
		}
		select {
		case s.ch <- cp:
			s.lastQueued = head
			h.touchLocked(s)
		default:
			// full queue: the subscriber is busy anyway, skip
		}
	}
}

// register adds s and returns the id of the last change it will not
// receive live.
func (h *hub) register(s *Subscriber) (int64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.e.closed:
		return 0, ErrClosed
	default:
	}
	if max := h.e.opts.maxSubscribers; max > 0 && len(h.subs) >= max {
		return 0, ErrTooManySubscribers
	}
	start := h.lastID.Load()
	s.lastQueued = start
	h.subs[s] = struct{}{}
	for _, ts := range s.tables {
		list := h.byTable[ts.info.name]
		ts.pos = len(list)
		h.byTable[ts.info.name] = append(list, entry{sub: s, ts: ts})
	}
	return start, nil
}

func (h *hub) remove(s *Subscriber) {
	h.mu.Lock()
	h.removeLocked(s)
	h.mu.Unlock()
}

func (h *hub) removeLocked(s *Subscriber) {
	if _, ok := h.subs[s]; !ok {
		return
	}
	delete(h.subs, s)
	s.dead = true
	for _, ts := range s.tables {
		// the last entry takes the place of the removed one, so leaving
		// costs the same however many others stay
		name := ts.info.name
		list := h.byTable[name]
		last := len(list) - 1
		list[ts.pos] = list[last]
		list[ts.pos].ts.pos = ts.pos
		list[last] = entry{}
		if last == 0 {
			delete(h.byTable, name)
		} else {
			h.byTable[name] = list[:last]
		}
	}
}

func (h *hub) closeAll(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		h.removeLocked(s)
		s.fail(err)
	}
}

// count returns the number of live subscribers.
func (h *hub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// Subscribers returns the number of live subscribers.
func (e *Engine) Subscribers() int { return e.hub.count() }

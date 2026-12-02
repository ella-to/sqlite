package realtime

import (
	"context"
	"slices"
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

	// lastID is the newest change dispatched. It is only advanced while mu
	// is held, so a subscriber registering under mu knows exactly which
	// changes it will receive live and which it must replay.
	lastID atomic.Int64

	mu        sync.Mutex
	byTable   map[string][]entry
	subs      map[*Subscriber]struct{}
	ec        *evalCtx
	lastSweep time.Time
}

type entry struct {
	sub *Subscriber
	ts  *tableSub
}

func newHub(e *Engine, head int64) *hub {
	h := &hub{
		e:       e,
		wake:    make(chan struct{}, 1),
		byTable: map[string][]entry{},
		subs:    map[*Subscriber]struct{}{},
		ec:      newEvalCtx(e.ctx, e.db),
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

	after := h.lastID.Load()
	if len(h.subs) == 0 {
		// nobody listens: skip reading and decoding the changes entirely
		head, err := h.e.head(ctx)
		if err != nil {
			return false, err
		}
		if head > after {
			h.lastID.Store(head)
		}
		return false, nil
	}

	var changes []*Change
	err = h.e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		changes, err = readChanges(ctx, conn, after, 0, nil, h.e.opts.batchSize)
		return err
	})
	if err != nil || len(changes) == 0 {
		return false, err
	}

	h.dispatchLocked(changes)
	h.lastID.Store(changes[len(changes)-1].ID)
	h.sweepLocked()
	return len(changes) == h.e.opts.batchSize, nil
}

func (h *hub) dispatchLocked(changes []*Change) {
	var dead []*Subscriber
	defer h.ec.release()
	sendOld := h.e.opts.sendOldRecord

	for _, c := range changes {
		entries := h.byTable[c.Table]
		for _, en := range entries {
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
			select {
			case s.ch <- ev:
				s.lastQueued = c.ID
			default:
				s.dead = true
				dead = append(dead, s)
			}
		}
	}

	for _, s := range dead {
		h.removeLocked(s)
		s.fail(ErrSlowConsumer)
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
	var cp *Event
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
		h.byTable[ts.info.name] = append(h.byTable[ts.info.name], entry{sub: s, ts: ts})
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
		name := ts.info.name
		h.byTable[name] = slices.DeleteFunc(h.byTable[name], func(en entry) bool { return en.sub == s })
		if len(h.byTable[name]) == 0 {
			delete(h.byTable, name)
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

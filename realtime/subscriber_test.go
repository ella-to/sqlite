package realtime

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"ella.to/sqlite"
)

func counterEngine(t *testing.T, opts ...Option) *Engine {
	t.Helper()
	e := newEngine(t, nil, opts...)
	mustScript(t, e.DB(), `CREATE TABLE t (id INTEGER PRIMARY KEY, owner TEXT, v INTEGER)`)
	mustTrack(t, e, "t")
	mustPolicy(t, e, "t", Policy{Name: "admin", Roles: []string{"admin"}})
	mustPolicy(t, e, "t", Policy{Name: "own", Roles: []string{"user"}, Rule: Owner("owner")})
	return e
}

func since(id int64, tables ...string) Request {
	r := live(tables...)
	r.Since = id
	return r
}

func TestSubscribeValidation(t *testing.T) {
	e := counterEngine(t)
	cases := []struct {
		name string
		req  Request
		want error
	}{
		{"no tables", Request{Since: -1}, ErrInvalid},
		{"unknown table", live("nope"), ErrUnknownTable},
		{"duplicate table", live("t", "t"), ErrInvalid},
	}
	for _, c := range cases {
		if _, err := e.Subscribe(t.Context(), admin, c.req); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
	}
	// a nil principal is anonymous, with no roles: denied
	if _, err := e.Subscribe(t.Context(), nil, live("t")); !errors.Is(err, ErrForbidden) {
		t.Errorf("nil principal: err = %v", err)
	}
}

func TestReplayFromCursor(t *testing.T) {
	e := counterEngine(t)
	for i := range 10 {
		mustExec(t, e, `INSERT INTO t (owner, v) VALUES (?, ?)`, []string{"alice", "bob"}[i%2], i)
	}
	waitHead(t, e, 10)

	// alice saw change 4 and reconnects: she gets her rows after 4 only
	s := mustSubscribe(t, e, &Principal{ID: "alice", Roles: []string{"user"}}, since(4, "t"))
	for _, want := range []int64{5, 7, 9} {
		if ev := nextEvent(t, s); ev.ID != want {
			t.Fatalf("replayed id = %d, want %d", ev.ID, want)
		}
	}
	// the end of the replay is marked with a checkpoint at the live start
	ev, err := s.Next(t.Context())
	if err != nil || !ev.IsCheckpoint() || ev.ID != 10 {
		t.Fatalf("expected checkpoint 10, got %+v %v", ev, err)
	}
	// then live events follow seamlessly
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('alice')`)
	if ev := nextEvent(t, s); ev.ID != 11 {
		t.Fatalf("live id = %d", ev.ID)
	}
	if s.Cursor() != 11 {
		t.Fatalf("cursor = %d", s.Cursor())
	}
}

func TestReplayAcrossManyPages(t *testing.T) {
	e := counterEngine(t)
	const n = replayPageSize*3 + 17
	err := e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		for range n {
			stmt, err := conn.Prepare(ctx, `INSERT INTO t (owner) VALUES ('x')`)
			if err != nil {
				return err
			}
			if _, err := stmt.Step(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	waitHead(t, e, n)
	s := mustSubscribe(t, e, admin, since(0, "t"))
	for i := int64(1); i <= n; i++ {
		if ev := nextEvent(t, s); ev.ID != i {
			t.Fatalf("got %d want %d", ev.ID, i)
		}
	}
}

func TestReplayRacingWithLiveWrites(t *testing.T) {
	// writes keep flowing while subscribers replay and switch to live: every
	// subscriber must see every id exactly once and in order
	e := counterEngine(t)
	const total = 400
	ctx := t.Context()
	var wg sync.WaitGroup
	wg.Go(func() {
		for range total {
			if err := execSQL(ctx, e, `INSERT INTO t (owner) VALUES ('x')`); err != nil {
				t.Error(err)
				return
			}
		}
	})

	for i := range 8 {
		wg.Go(func() {
			time.Sleep(time.Duration(i) * 5 * time.Millisecond)
			s, err := e.Subscribe(ctx, admin, since(0, "t"))
			if err != nil {
				t.Error(err)
				return
			}
			defer s.Close()
			c, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			var last int64
			for last < total {
				ev, err := s.Next(c)
				if err != nil {
					t.Errorf("subscriber %d at %d: %v", i, last, err)
					return
				}
				if ev.IsCheckpoint() {
					continue
				}
				if ev.ID != last+1 {
					t.Errorf("subscriber %d: got %d after %d", i, ev.ID, last)
					return
				}
				last = ev.ID
			}
		})
	}
	wg.Wait()
}

func TestSinceAtHeadReplaysNothing(t *testing.T) {
	e := counterEngine(t)
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
	waitHead(t, e, 1)
	s := mustSubscribe(t, e, admin, since(1, "t"))
	expectNoEvent(t, s, 50*time.Millisecond)
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
	if ev := nextEvent(t, s); ev.ID != 2 {
		t.Fatalf("id = %d", ev.ID)
	}
}

func TestSinceInTheFutureIsGone(t *testing.T) {
	e := counterEngine(t)
	_, err := e.Subscribe(t.Context(), admin, since(99, "t"))
	var gone *HistoryGoneError
	if !errors.As(err, &gone) || !errors.Is(err, ErrHistoryGone) || gone.Head != 0 {
		t.Fatalf("err = %v", err)
	}
}

func TestSincePrunedIsGone(t *testing.T) {
	e := counterEngine(t)
	for range 5 {
		mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
	}
	waitHead(t, e, 5)
	if n, err := e.PruneUpTo(t.Context(), 3); err != nil || n != 3 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	_, err := e.Subscribe(t.Context(), admin, since(2, "t"))
	var gone *HistoryGoneError
	if !errors.As(err, &gone) || gone.PrunedUpTo != 3 || gone.Head != 5 {
		t.Fatalf("err = %v", err)
	}
	// exactly at the pruning boundary is still fine
	s := mustSubscribe(t, e, admin, since(3, "t"))
	if ev := nextEvent(t, s); ev.ID != 4 {
		t.Fatalf("id = %d", ev.ID)
	}
}

func TestCheckpointsForIdleSubscribers(t *testing.T) {
	e := counterEngine(t, WithCheckpointInterval(time.Millisecond))
	// alice sees none of bob's rows, but her cursor must still advance so a
	// reconnect does not replay them all
	s := mustSubscribe(t, e, &Principal{ID: "alice", Roles: []string{"user"}}, live("t"))
	for range 3 {
		mustExec(t, e, `INSERT INTO t (owner) VALUES ('bob')`)
		time.Sleep(5 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for s.Cursor() < 3 {
		ev, err := s.Next(ctx)
		if err != nil {
			t.Fatalf("cursor stuck at %d: %v", s.Cursor(), err)
		}
		if !ev.IsCheckpoint() {
			t.Fatalf("unexpected event %s", ev.Data)
		}
	}
}

func TestSlowConsumerIsDisconnected(t *testing.T) {
	e := counterEngine(t, WithSubscriberBuffer(4))
	slow := mustSubscribe(t, e, admin, live("t"))
	fast := mustSubscribe(t, e, admin, live("t"))

	// the fast subscriber keeps up with every write and is unaffected by
	// the slow one, which never reads
	for range 20 {
		mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
		nextEvent(t, fast)
	}

	select {
	case <-slow.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("slow subscriber was not disconnected")
	}
	if !errors.Is(slow.Err(), ErrSlowConsumer) {
		t.Fatalf("err = %v", slow.Err())
	}
	// it resumes from its cursor without losing anything
	cursor := slow.Cursor()
	again := mustSubscribe(t, e, admin, since(cursor, "t"))
	for id := cursor + 1; id <= 20; id++ {
		if ev := nextEvent(t, again); ev.ID != id {
			t.Fatalf("got %d want %d", ev.ID, id)
		}
	}
}

func TestCloseSubscriber(t *testing.T) {
	e := counterEngine(t)
	s := mustSubscribe(t, e, admin, live("t"))
	if e.Subscribers() != 1 {
		t.Fatalf("subscribers = %d", e.Subscribers())
	}
	if s.Err() != nil {
		t.Fatal("live subscriber reports an error")
	}
	s.Close()
	s.Close() // idempotent
	if e.Subscribers() != 0 {
		t.Fatalf("subscribers = %d", e.Subscribers())
	}
	if _, err := s.Next(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v", err)
	}
}

func TestEngineCloseEndsSubscribers(t *testing.T) {
	e := counterEngine(t)
	s := mustSubscribe(t, e, admin, live("t"))
	e.Close()
	e.Close()
	if _, err := s.Next(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v", err)
	}
	if _, err := e.Subscribe(t.Context(), admin, live("t")); !errors.Is(err, ErrClosed) {
		t.Fatalf("subscribe after close: %v", err)
	}
}

func TestNextHonoursContext(t *testing.T) {
	e := counterEngine(t)
	s := mustSubscribe(t, e, admin, live("t"))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := s.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

func TestNextBatchAndEvents(t *testing.T) {
	e := counterEngine(t, WithPollInterval(0))
	s := mustSubscribe(t, e, admin, live("t"))
	err := e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(`INSERT INTO t (owner) VALUES ('a'), ('b'), ('c'), ('d'), ('e');`)
	})
	if err != nil {
		t.Fatal(err)
	}
	err = e.Write(t.Context(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(`INSERT INTO t (owner) VALUES ('f');`)
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // let the dispatcher queue both
	// one update per transaction: five inserts, then one
	batch, err := s.NextBatch(t.Context(), nil, 3)
	if err != nil || len(batch) != 2 || len(batch[0].Events) != 5 || len(batch[1].Events) != 1 {
		t.Fatalf("batch = %d, %v", len(batch), err)
	}
	if batch[0].ID != 5 || batch[0].Tx == 0 || batch[0].Tx == batch[1].Tx {
		t.Fatalf("update ids: %+v %+v", batch[0], batch[1])
	}
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('g')`)
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('h')`)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var ids []int64
	for ev, err := range s.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, ev.ID)
		if len(ids) == 2 {
			cancel()
			break
		}
	}
	if fmt.Sprint(ids) != "[7 8]" {
		t.Fatalf("ids = %v", ids)
	}
}

func TestSnapshotCursorIsConsistent(t *testing.T) {
	e := counterEngine(t)
	for range 3 {
		mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
	}
	var rows int64
	cursor, err := e.Snapshot(t.Context(), func(ctx context.Context, conn *sqlite.Conn) (err error) {
		rows, err = readInt(ctx, conn, `SELECT count(*) FROM t`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows != 3 || cursor != 3 {
		t.Fatalf("rows=%d cursor=%d", rows, cursor)
	}
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
	waitHead(t, e, 4)
	// subscribing from the snapshot cursor yields exactly the later change
	s := mustSubscribe(t, e, admin, since(cursor, "t"))
	if ev := nextEvent(t, s); ev.ID != 4 {
		t.Fatalf("id = %d", ev.ID)
	}
	expectNoEvent(t, s, 50*time.Millisecond)

	if c, err := e.Snapshot(t.Context(), nil); err != nil || c != 4 {
		t.Fatalf("nil fn snapshot: %d %v", c, err)
	}
}

func TestMultipleTablesInOneSubscription(t *testing.T) {
	e := counterEngine(t)
	mustScript(t, e.DB(), `CREATE TABLE other (id INTEGER PRIMARY KEY)`)
	mustTrack(t, e, "other")
	mustPolicy(t, e, "other", Policy{Roles: []string{"admin"}})
	s := mustSubscribe(t, e, admin, live("t", "other"))
	mustExec(t, e, `INSERT INTO other DEFAULT VALUES`)
	mustExec(t, e, `INSERT INTO t (owner) VALUES ('x')`)
	if ev := nextEvent(t, s); ev.Table != "other" {
		t.Fatalf("table = %s", ev.Table)
	}
	if ev := nextEvent(t, s); ev.Table != "t" {
		t.Fatalf("table = %s", ev.Table)
	}
	// replay filters by the subscribed tables only
	s2 := mustSubscribe(t, e, admin, since(0, "other"))
	if ev := nextEvent(t, s2); ev.Table != "other" || ev.ID != 1 {
		t.Fatalf("got %s %d", ev.Table, ev.ID)
	}
}

func TestConcurrentWritersAndSubscribers(t *testing.T) {
	e := counterEngine(t)
	const (
		writers   = 4
		perWriter = 100
		subs      = 20
	)
	users := []string{"u0", "u1", "u2", "u3"}
	type result struct {
		user string
		n    int
	}
	results := make(chan result, subs)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	var ready sync.WaitGroup
	var wg sync.WaitGroup
	for i := range subs {
		user := users[i%len(users)]
		s := mustSubscribe(t, e, &Principal{ID: user, Roles: []string{"user"}}, live("t"))
		ready.Add(1)
		wg.Go(func() {
			ready.Done()
			n := 0
			for n < perWriter { // each writer writes perWriter/len(users) rows per user
				ev, err := s.Next(ctx)
				if err != nil {
					t.Errorf("%s: %v", user, err)
					return
				}
				if ev.IsCheckpoint() {
					continue
				}
				if got := decode(t, ev.Record)["owner"]; got != user {
					t.Errorf("%s received a row of %v", user, got)
				}
				n++
			}
			results <- result{user, n}
		})
	}
	ready.Wait()

	var wwg sync.WaitGroup
	for w := range writers {
		wwg.Go(func() {
			for i := range perWriter {
				if err := execSQL(ctx, e, `INSERT INTO t (owner, v) VALUES (?, ?)`, users[i%len(users)], w); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wwg.Wait()
	wg.Wait()
	close(results)
	for r := range results {
		if r.n != perWriter {
			t.Errorf("%s got %d events", r.user, r.n)
		}
	}
}

// waitHead waits until the dispatcher has caught up with change id.
func waitHead(t *testing.T, e *Engine, id int64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for e.Head() < id {
		if time.Now().After(deadline) {
			t.Fatalf("head stuck at %d, want %d", e.Head(), id)
		}
		e.Notify()
		time.Sleep(2 * time.Millisecond)
	}
}

// Subscribers leave in any order; the hub's lists must keep exactly the
// others.
func TestHubListsAfterRandomRemoval(t *testing.T) {
	e := newEngine(t, nil, WithPollInterval(0))
	mustScript(t, e.DB(), `CREATE TABLE a (id INTEGER PRIMARY KEY); CREATE TABLE b (id INTEGER PRIMARY KEY)`)
	for _, table := range []string{"a", "b"} {
		mustTrack(t, e, table)
		mustPolicy(t, e, table, Policy{Roles: []string{"user"}})
	}
	p := &Principal{ID: "u", Roles: []string{"user"}}
	h := e.hub
	check := func(alive map[*Subscriber]bool) {
		t.Helper()
		h.mu.Lock()
		defer h.mu.Unlock()
		want := map[string]int{}
		for s := range alive {
			for name := range s.tables {
				want[name]++
			}
		}
		if len(h.subs) != len(alive) || len(h.byTable) != len(want) {
			t.Fatalf("%d subscribers on %d tables, want %d on %d", len(h.subs), len(h.byTable), len(alive), len(want))
		}
		for name, list := range h.byTable {
			if len(list) != want[name] {
				t.Fatalf("%s has %d entries, want %d", name, len(list), want[name])
			}
			for i, en := range list {
				if !alive[en.sub] || en.sub.tables[name] != en.ts || en.ts.pos != i {
					t.Fatalf("%s[%d] is wrong", name, i)
				}
			}
		}
	}

	rng := rand.New(rand.NewPCG(1, 2))
	alive := map[*Subscriber]bool{}
	reqs := []Request{live("a"), live("b"), live("a", "b")}
	for range 500 {
		if len(alive) == 0 || rng.IntN(5) < 3 {
			alive[mustSubscribe(t, e, p, reqs[rng.IntN(len(reqs))])] = true
		} else {
			for s := range alive { // map order: any of them
				s.Close()
				s.Close() // again: a no-op
				delete(alive, s)
				break
			}
		}
		check(alive)
	}
	for s := range alive {
		s.Close()
		delete(alive, s)
		check(alive)
	}
}

package realtime

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"ella.to/sqlite"
)

const benchDDL = `CREATE TABLE msgs (id INTEGER PRIMARY KEY, room_id INTEGER, user_id TEXT, body TEXT, created_at INTEGER)`

// BenchmarkWrite measures the cost of change capture on the write path.
func BenchmarkWrite(b *testing.B) {
	for _, tracked := range []bool{false, true} {
		for _, rows := range []int{1, 100} {
			b.Run(fmt.Sprintf("tracked=%v/rows_per_tx=%d", tracked, rows), func(b *testing.B) {
				e := newEngine(b, nil)
				mustScript(b, e.DB(), benchDDL)
				if tracked {
					mustTrack(b, e, "msgs")
				}
				ctx := b.Context()
				b.ReportAllocs()
				for b.Loop() {
					err := e.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
						for i := range rows {
							stmt, err := conn.Prepare(ctx, `INSERT INTO msgs (room_id, user_id, body, created_at) VALUES (?, ?, ?, ?)`,
								i%10, "user-"+strconv.Itoa(i%100), "hello world, this is a chat message", 1700000000)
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
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			})
		}
	}
}

// BenchmarkDispatch measures the hub fan-out alone (no SQLite I/O): one
// change evaluated and queued for every subscriber.
func BenchmarkDispatch(b *testing.B) {
	modes := map[string]Policy{
		"full":   {Roles: []string{"user"}},
		"rls":    {Roles: []string{"user"}, Rule: Eq("room_id", Claim("room"))},
		"masked": {Roles: []string{"user"}, Columns: []string{"room_id", "body"}},
		"func":   {Roles: []string{"user"}, Rule: Func(func(p *Principal, r Row) bool { return r.String("user_id") != p.ID })},
	}
	for _, mode := range []string{"full", "rls", "masked", "func"} {
		for _, n := range []int{1, 100, 1000, 10000} {
			b.Run(fmt.Sprintf("%s/subs=%d", mode, n), func(b *testing.B) {
				e := newEngine(b, nil, WithPollInterval(0), WithSubscriberBuffer(1<<16))
				mustScript(b, e.DB(), benchDDL)
				mustTrack(b, e, "msgs")
				mustPolicy(b, e, "msgs", modes[mode])

				var wg sync.WaitGroup
				ctx, cancel := context.WithCancel(b.Context())
				defer func() { cancel(); wg.Wait() }()
				for i := range n {
					// one in ten subscribers is in room 1
					p := &Principal{ID: "u" + strconv.Itoa(i), Roles: []string{"user"}, Claims: map[string]any{"room": float64(i % 10)}}
					s := mustSubscribe(b, e, p, live("msgs"))
					wg.Go(func() {
						for {
							if _, err := s.Next(ctx); err != nil {
								return
							}
						}
					})
				}

				payload := json.RawMessage(`{"id":1,"room_id":1,"user_id":"u1","body":"hello world, this is a chat message","created_at":1700000000}`)
				h := e.hub
				b.ReportAllocs()
				var id int64
				for b.Loop() {
					id++
					c := &Change{ID: id, Table: "msgs", Op: OpInsert, New: payload, TS: 1}
					h.mu.Lock()
					h.dispatchLocked([]*Change{c})
					h.mu.Unlock()
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/sub")
			})
		}
	}
}

// BenchmarkEndToEnd measures commit-to-delivery latency of one change to
// one subscriber, including the SQLite write and the log read.
func BenchmarkEndToEnd(b *testing.B) {
	e := newEngine(b, nil, WithPollInterval(0))
	mustScript(b, e.DB(), benchDDL)
	mustTrack(b, e, "msgs")
	mustPolicy(b, e, "msgs", Policy{Roles: []string{"user"}, Rule: Eq("room_id", 1)})
	s := mustSubscribe(b, e, &Principal{ID: "u", Roles: []string{"user"}}, live("msgs"))
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := execSQL(ctx, e, `INSERT INTO msgs (room_id, user_id, body) VALUES (1, 'u', 'hi')`); err != nil {
			b.Fatal(err)
		}
		for {
			ev, err := s.Next(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if !ev.IsCheckpoint() {
				break
			}
		}
	}
}

// BenchmarkDispatchExists measures the memoised SQL rule: every subscriber
// asks the same membership question about the same row with its own id.
func BenchmarkDispatchExists(b *testing.B) {
	for _, n := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("subs=%d", n), func(b *testing.B) {
			e := newEngine(b, nil, WithPollInterval(0), WithSubscriberBuffer(1<<16))
			mustScript(b, e.DB(), benchDDL+`; CREATE TABLE members (room_id INTEGER, user_id TEXT, PRIMARY KEY (room_id, user_id)) WITHOUT ROWID`)
			mustTrack(b, e, "msgs")
			mustPolicy(b, e, "msgs", Policy{Roles: []string{"user"}, Rule: Exists(
				`SELECT 1 FROM members WHERE room_id = ? AND user_id = ?`, Col("room_id"), UserID())})
			for i := range n {
				// nobody is a member: only the rule is measured
				mustSubscribe(b, e, &Principal{ID: "u" + strconv.Itoa(i), Roles: []string{"user"}}, live("msgs"))
			}
			payload := json.RawMessage(`{"id":1,"room_id":1,"user_id":"u1","body":"hello world, this is a chat message","created_at":1700000000}`)
			h := e.hub
			b.ReportAllocs()
			var id int64
			for b.Loop() {
				// a burst of changes in one room, as one batch
				batch := make([]*Change, 16)
				for i := range batch {
					id++
					batch[i] = &Change{ID: id, Table: "msgs", Op: OpInsert, New: payload, TS: 1}
				}
				h.mu.Lock()
				h.dispatchLocked(batch)
				h.mu.Unlock()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n*16), "ns/check")
		})
	}
}

// BenchmarkDecodeRow measures decoding one row image for the policy rules.
func BenchmarkDecodeRow(b *testing.B) {
	for _, bc := range []struct{ name, raw string }{
		{"plain", `{"id":1,"room_id":1,"user_id":"u1","body":"hello world, this is a chat message","created_at":1700000000}`},
		{"utf8", `{"id":1,"room_id":1,"user_id":"u1","body":"héllo wörld, thís is a chat message ☕","score":1.5,"gone":null}`},
		{"escaped", `{"id":1,"room_id":1,"user_id":"u1","body":"hello \"world\"\nthis is a chat message","created_at":1700000000}`},
	} {
		b.Run(bc.name, func(b *testing.B) {
			raw := []byte(bc.raw)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := decodeRow(raw); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkReadChanges reads one dispatcher batch from the change log.
func BenchmarkReadChanges(b *testing.B) {
	e := newEngine(b, nil)
	mustScript(b, e.DB(), benchDDL)
	mustTrack(b, e, "msgs")
	ctx := b.Context()
	mustExec(b, e, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 512)
		INSERT INTO msgs (room_id, user_id, body, created_at) SELECT i%10, 'user', 'hello world, this is a chat message', 1700000000 FROM n`)
	conn, err := e.DB().Conn(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Done()
	b.ReportAllocs()
	for b.Loop() {
		changes, err := readChanges(ctx, conn, 0, 0, nil, 512)
		if err != nil || len(changes) != 512 {
			b.Fatal(len(changes), err)
		}
	}
}

// BenchmarkUnsubscribe measures one client leaving (and joining) while n
// others stay: the hub is locked, so nothing is dispatched meanwhile.
func BenchmarkUnsubscribe(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("subs=%d", n), func(b *testing.B) {
			e := newEngine(b, nil, WithPollInterval(0), WithSubscriberBuffer(1))
			mustScript(b, e.DB(), benchDDL)
			mustTrack(b, e, "msgs")
			mustPolicy(b, e, "msgs", Policy{Roles: []string{"user"}})
			p := &Principal{ID: "u", Roles: []string{"user"}}
			subs := make([]*Subscriber, n)
			for i := range subs {
				subs[i] = mustSubscribe(b, e, p, live("msgs"))
			}
			h := e.hub
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				s := subs[i%n]
				h.remove(s)
				if _, err := h.register(s); err != nil {
					b.Fatal(err)
				}
				i += 7919 // leave from all over the list
			}
		})
	}
}

func BenchmarkCompare(b *testing.B) {
	a, c := json.Number("12345"), "12345"
	for b.Loop() {
		compare(a, c)
	}
}

func BenchmarkEncodeEvent(b *testing.B) {
	rec := json.RawMessage(`{"id":1,"room_id":1,"user_id":"u1","body":"hello world, this is a chat message","created_at":1700000000}`)
	b.ReportAllocs()
	for b.Loop() {
		ev := &Event{ID: 123456, Table: "msgs", Op: OpUpdate, Record: rec, OldRecord: rec, TS: 1700000000000}
		ev.encode()
	}
}

// BenchmarkCompareMixed covers the comparisons that cannot be decided on
// the first parse: a REAL column, and a number against non-numeric text.
func BenchmarkCompareMixed(b *testing.B) {
	for _, bc := range []struct {
		name string
		a, b any
	}{
		{"real", json.Number("1.5"), 1.5},
		{"int_text", json.Number("42"), "user-42"},
		{"text_text", "user-41", "user-42"},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				compare(bc.a, bc.b)
			}
		})
	}
}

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

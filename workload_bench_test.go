package sqlite_test

import (
	"context"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ella.to/sqlite"
)

// The workload benchmarks run on a file database with a pool of one reader
// per CPU, seeded with workloadRows rows, so they measure what an
// application sees: transactions, fsync, the WAL and contention between
// readers and the writer.

const workloadRows = 10_000

var workloadPayload = make([]byte, 200)

func newWorkloadDB(b *testing.B) *sqlite.Database {
	b.Helper()
	ctx := context.Background()
	db, err := sqlite.New(ctx,
		sqlite.WithFile(filepath.Join(b.TempDir(), "workload.db")),
		sqlite.WithPoolSize(runtime.GOMAXPROCS(0)),
	)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	err = sqlite.RunScript(ctx, db, `CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, n INTEGER NOT NULL, payload BLOB NOT NULL);`)
	if err != nil {
		b.Fatal(err)
	}
	err = db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		for i := range workloadRows {
			if err := insertItem(ctx, conn, i); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	return db
}

func insertItem(ctx context.Context, conn *sqlite.Conn, i int) error {
	stmt, err := conn.Prepare(ctx, "INSERT INTO items (name, n, payload) VALUES (?, ?, ?);", "item", i, workloadPayload)
	if err != nil {
		return err
	}
	_, err = stmt.Step()
	return err
}

func readItem(ctx context.Context, conn *sqlite.Conn, id int64) error {
	stmt, err := conn.Prepare(ctx, "SELECT name, n, payload FROM items WHERE id = ?;", id)
	if err != nil {
		return err
	}
	if _, err := stmt.Step(); err != nil {
		return err
	}
	return stmt.Reset()
}

// BenchmarkWorkloadInsert commits one row per write transaction.
func BenchmarkWorkloadInsert(b *testing.B) {
	db := newWorkloadDB(b)
	ctx := context.Background()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		err := db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			return insertItem(ctx, conn, i)
		})
		if err != nil {
			b.Fatal(err)
		}
		i++
	}
}

// BenchmarkWorkloadInsertBatch commits 100 rows per write transaction.
func BenchmarkWorkloadInsertBatch(b *testing.B) {
	db := newWorkloadDB(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		err := db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			for i := range 100 {
				if err := insertItem(ctx, conn, i); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkWorkloadPointRead reads one row by primary key per read
// transaction, from every CPU at once.
func BenchmarkWorkloadPointRead(b *testing.B) {
	db := newWorkloadDB(b)
	ctx := context.Background()
	var next atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := next.Add(1)%workloadRows + 1
			err := db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
				return readItem(ctx, conn, id)
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkWorkloadScan reads 1000 rows per read transaction.
func BenchmarkWorkloadScan(b *testing.B) {
	db := newWorkloadDB(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		err := db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			stmt, err := conn.Prepare(ctx, "SELECT id, name, n FROM items WHERE id > ? ORDER BY id LIMIT 1000;", 4000)
			if err != nil {
				return err
			}
			for {
				hasRow, err := stmt.Step()
				if err != nil {
					return err
				}
				if !hasRow {
					return nil
				}
			}
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkWorkloadReadUnderWrite is BenchmarkWorkloadPointRead while a
// writer commits 50 rows per transaction back to back. It reports the
// writer's commits per second next to the reads.
func BenchmarkWorkloadReadUnderWrite(b *testing.B) {
	db := newWorkloadDB(b)
	ctx := context.Background()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var commits atomic.Int64
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			err := db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
				for i := range 50 {
					if err := insertItem(ctx, conn, i); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				b.Error(err)
				return
			}
			commits.Add(1)
		}
	})

	var next atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := next.Add(1)%workloadRows + 1
			err := db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
				return readItem(ctx, conn, id)
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
	elapsed := time.Since(start)
	b.StopTimer()
	close(stop)
	wg.Wait()
	b.ReportMetric(float64(commits.Load())/elapsed.Seconds(), "commits/s")
}

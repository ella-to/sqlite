// Jobqueue uses the engine in process, without HTTP: a durable job queue on
// a plain SQLite table where workers are woken by changes instead of
// polling.
//
//	go run ./examples/jobqueue
//
// It shows:
//   - in-process subscriptions (Engine.Subscribe + the Events iterator)
//   - filters + visibility transitions as a queue: workers subscribe to
//     "jobs WHERE status = 'pending'", so a job that is retried (failed ->
//     pending) re-enters their view and arrives again as an INSERT
//   - atomic claiming with UPDATE ... RETURNING, so two workers never run
//     the same job
//   - a persisted cursor: a worker started later resumes from where the
//     previous ones stopped (Request.Since) and picks up jobs enqueued while
//     no worker was running
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"ella.to/sqlite"

	realtime "ella.to/sqlite/realtime"
)

const schema = `
CREATE TABLE jobs (
	id       INTEGER PRIMARY KEY,
	kind     TEXT    NOT NULL,
	payload  TEXT    NOT NULL,
	status   TEXT    NOT NULL DEFAULT 'pending', -- pending | running | done
	attempts INTEGER NOT NULL DEFAULT 0,
	worker   TEXT,
	result   TEXT
);
-- where the queue consumers got to in the change log
CREATE TABLE queue_cursor (
	name   TEXT PRIMARY KEY,
	cursor INTEGER NOT NULL
) WITHOUT ROWID;
`

type Job struct {
	ID       int64  `json:"id"`
	Kind     string `json:"kind"`
	Payload  string `json:"payload"`
	Attempts int    `json:"attempts"`
	Worker   string `json:"worker"`
	Result   string `json:"result"`
}

// the workers act as a trusted internal principal
var system = &realtime.Principal{ID: "system", Roles: []string{"system"}}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "jobqueue-demo")
	check(err)
	defer os.RemoveAll(dir)

	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(dir, "queue.db")))
	check(err)
	defer db.Close()
	check(sqlite.RunScript(ctx, db, schema))

	engine, err := realtime.New(ctx, db, realtime.WithLogger(slog.New(slog.DiscardHandler)))
	check(err)
	defer engine.Close()
	check(engine.Track(ctx, "jobs"))
	check(engine.AddPolicy("jobs", realtime.Policy{Name: "internal", Roles: []string{"system"}}))

	q := &queue{engine: engine}

	// a watcher prints every completed job: "status = done" entering its view
	watchCtx, stopWatch := context.WithCancel(ctx)
	completed := make(chan Job, 16)
	go q.watch(watchCtx, completed)

	fmt.Println("phase 1: two workers, five jobs (one fails once)")
	workersCtx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, name := range []string{"w1", "w2"} {
		wg.Go(func() { q.work(workersCtx, name) })
	}
	for _, p := range []string{"cat.jpg", "dog.jpg", "flaky.jpg", "owl.jpg", "fox.jpg"} {
		q.enqueue(ctx, "thumbnail", p)
	}
	waitFor(completed, 5)

	fmt.Println("\nphase 2: workers stopped, two jobs enqueued while offline")
	stopWorkers()
	wg.Wait()
	q.enqueue(ctx, "thumbnail", "late-1.jpg")
	q.enqueue(ctx, "thumbnail", "late-2.jpg")
	fmt.Printf("   persisted cursor = %d, head = %d\n", q.cursor(ctx), engine.Head())

	fmt.Println("\nphase 3: a fresh worker resumes from the persisted cursor")
	workersCtx, stopWorkers = context.WithCancel(ctx)
	wg.Go(func() { q.work(workersCtx, "w3") })
	waitFor(completed, 2)

	stopWorkers()
	wg.Wait()
	stopWatch()
}

type queue struct {
	engine *realtime.Engine
}

func (q *queue) enqueue(ctx context.Context, kind, payload string) {
	check(q.exec(ctx, `INSERT INTO jobs (kind, payload) VALUES (?, ?)`, kind, payload))
}

// work consumes pending jobs until ctx is cancelled.
func (q *queue) work(ctx context.Context, name string) {
	sub, err := q.engine.Subscribe(ctx, system, realtime.Request{
		Since: q.cursor(ctx), // replay anything missed while no worker ran
		Tables: []realtime.TableRequest{{
			Table: "jobs",
			Ops:   realtime.OpInsert, // new jobs, and jobs re-entering "pending"
			Where: []realtime.Cond{{Column: "status", Op: realtime.CmpEq, Value: "pending"}},
		}},
	})
	check(err)
	defer sub.Close()

	// cancelling ctx stops taking new jobs, but a job already started is
	// finished and recorded: its writes must not be interrupted halfway
	finish := context.WithoutCancel(ctx)
	for ev, err := range sub.Events(ctx) {
		if err != nil {
			return // ctx cancelled or engine closed
		}
		if !ev.IsCheckpoint() {
			var job Job
			check(json.Unmarshal(ev.Record, &job))
			q.run(finish, name, job)
		}
		q.saveCursor(finish, ev.ID)
	}
}

func (q *queue) run(ctx context.Context, worker string, job Job) {
	// claim: only one worker's UPDATE matches status = 'pending'
	claimed := false
	err := q.engine.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `UPDATE jobs SET status = 'running', worker = ?, attempts = attempts + 1
			WHERE id = ? AND status = 'pending' RETURNING id`, worker, job.ID)
		if err != nil {
			return err
		}
		claimed, err = stmt.Step()
		if err != nil {
			return err
		}
		return stmt.Reset()
	})
	if err != nil || !claimed {
		return // another worker was faster, or this is a stale replay
	}

	time.Sleep(20 * time.Millisecond) // the actual work
	if strings.HasPrefix(job.Payload, "flaky") && job.Attempts == 0 {
		fmt.Printf("   %s: job %d %s failed, back to pending\n", worker, job.ID, job.Payload)
		// pending again: re-enters every worker's view and arrives as INSERT
		check(q.exec(ctx, `UPDATE jobs SET status = 'pending' WHERE id = ?`, job.ID))
		return
	}
	check(q.exec(ctx, `UPDATE jobs SET status = 'done', result = ? WHERE id = ?`,
		"thumb_"+job.Payload, job.ID))
}

// watch reports jobs as they complete.
func (q *queue) watch(ctx context.Context, completed chan<- Job) {
	sub, err := q.engine.Subscribe(ctx, system, realtime.Request{
		Since: -1,
		Tables: []realtime.TableRequest{{
			Table: "jobs",
			Ops:   realtime.OpInsert, // running -> done enters the view as INSERT
			Where: []realtime.Cond{{Column: "status", Op: realtime.CmpEq, Value: "done"}},
		}},
	})
	check(err)
	defer sub.Close()
	for ev, err := range sub.Events(ctx) {
		if err != nil {
			return
		}
		if ev.IsCheckpoint() {
			continue
		}
		var job Job
		check(json.Unmarshal(ev.Record, &job))
		fmt.Printf("   done: job %d %-10s by %s after %d attempt(s) -> %s\n", job.ID, job.Payload, job.Worker, job.Attempts, job.Result)
		completed <- job
	}
}

func (q *queue) cursor(ctx context.Context) int64 {
	var cursor int64
	check(q.engine.DB().Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `SELECT cursor FROM queue_cursor WHERE name = 'jobs'`)
		if err != nil {
			return err
		}
		ok, err := stmt.Step()
		if ok {
			cursor = stmt.ColumnInt64(0)
			return stmt.Reset()
		}
		return err
	}))
	return cursor
}

func (q *queue) saveCursor(ctx context.Context, id int64) {
	// a plain DB write (not Engine.Write): queue_cursor is not tracked
	err := q.engine.DB().Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, `INSERT INTO queue_cursor (name, cursor) VALUES ('jobs', ?)
			ON CONFLICT (name) DO UPDATE SET cursor = max(cursor, excluded.cursor)`, id)
		if err != nil {
			return err
		}
		_, err = stmt.Step()
		return err
	})
	check(err)
}

func (q *queue) exec(ctx context.Context, sql string, args ...any) error {
	return q.engine.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		stmt, err := conn.Prepare(ctx, sql, args...)
		if err != nil {
			return err
		}
		_, err = stmt.Step()
		return err
	})
}

func waitFor(completed <-chan Job, n int) {
	timeout := time.After(10 * time.Second)
	for range n {
		select {
		case <-completed:
		case <-timeout:
			log.Fatal("timed out waiting for jobs")
		}
	}
}

func check(err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

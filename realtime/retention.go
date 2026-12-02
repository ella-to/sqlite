package realtime

import (
	"context"
	"time"

	"ella.to/sqlite"
)

// Retention bounds the size of the change log. Clients can only resume from
// cursors that are still retained; older cursors get a reset.
type Retention struct {
	// MaxAge prunes changes older than this. Zero disables the age limit.
	MaxAge time.Duration
	// MaxRows keeps at most this many changes. Zero disables the row limit.
	MaxRows int64
	// Interval between prune runs. Default 1 minute.
	Interval time.Duration
}

func (r Retention) enabled() bool { return r.MaxAge > 0 || r.MaxRows > 0 }

// pruneChunk bounds the rows deleted per write transaction so pruning a
// large backlog never holds the write lock for long.
const pruneChunk = 5000

func (e *Engine) pruneLoop() {
	every := e.opts.retention.Interval
	if every <= 0 {
		every = time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-t.C:
			if _, err := e.Prune(e.ctx); err != nil && e.ctx.Err() == nil {
				e.log.Error("realtime: prune failed", "error", err)
			}
		}
	}
}

// Prune deletes changes outside the configured retention and returns how
// many were removed. It runs automatically when WithRetention is set.
func (e *Engine) Prune(ctx context.Context) (int64, error) {
	var upTo int64
	err := e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) (err error) {
		upTo, err = e.pruneTarget(ctx, conn)
		return err
	})
	if err != nil {
		return 0, err
	}
	return e.PruneUpTo(ctx, upTo)
}

// PruneUpTo deletes every change with id <= upTo and returns how many were
// removed. Changes the dispatcher has not delivered yet are never pruned,
// and neither is the newest change (it anchors the id sequence). Clients
// resuming from a cursor below the pruned range receive a reset.
func (e *Engine) PruneUpTo(ctx context.Context, upTo int64) (int64, error) {
	var head int64
	err := e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) (err error) {
		head, err = readHead(ctx, conn)
		return err
	})
	if err != nil {
		return 0, err
	}
	// head only grows, so the cap stays valid while we delete
	upTo = min(upTo, e.hub.lastID.Load(), head-1)
	if upTo <= 0 {
		return 0, nil
	}

	var total int64
	for {
		var n int64
		err := e.db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			// ids are dense from the oldest retained row, so a chunk is a
			// range scan on the primary key
			stmt, err := conn.Prepare(ctx, `DELETE FROM _realtime_changes WHERE id IN (SELECT id FROM _realtime_changes WHERE id <= ? ORDER BY id LIMIT ?)`, upTo, pruneChunk)
			if err != nil {
				return err
			}
			if _, err := stmt.Step(); err != nil {
				return err
			}
			if n, err = readInt(ctx, conn, `SELECT changes()`); err != nil {
				return err
			}
			stmt, err = conn.Prepare(ctx, `INSERT INTO _realtime_state (key, value) VALUES ('pruned_upto', ?)
				ON CONFLICT (key) DO UPDATE SET value = max(value, excluded.value)`, upTo)
			if err != nil {
				return err
			}
			_, err = stmt.Step()
			return err
		})
		if err != nil {
			return total, err
		}
		total += n
		if n < pruneChunk {
			return total, nil
		}
	}
}

// pruneTarget computes the newest id outside the retention window.
func (e *Engine) pruneTarget(ctx context.Context, conn *sqlite.Conn) (int64, error) {
	r := e.opts.retention
	var upTo int64
	if r.MaxRows > 0 {
		head, err := readHead(ctx, conn)
		if err != nil {
			return 0, err
		}
		upTo = head - r.MaxRows
	}
	if r.MaxAge > 0 {
		cutoff := time.Now().Add(-r.MaxAge).UnixMilli()
		// timestamps grow with ids: walk from the oldest row and stop at the
		// first one inside the window, touching only the rows to delete
		first, err := readInt(ctx, conn, `SELECT id FROM _realtime_changes WHERE ts >= ? ORDER BY id LIMIT 1`, cutoff)
		if err != nil {
			return 0, err
		}
		byAge := first - 1
		if first == 0 { // every retained change is too old
			if byAge, err = readHead(ctx, conn); err != nil {
				return 0, err
			}
		}
		upTo = max(upTo, byAge)
	}
	return upTo, nil
}

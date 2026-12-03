package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"ella.to/sqlite"
)

// ErrSnapshotTooLarge is returned when a snapshot would hold more rows than
// WithSnapshotLimit allows. Narrow the subscription with filters.
var ErrSnapshotTooLarge = errors.New("realtime: snapshot too large")

// Snapshot is the initial state of a subscription created with
// Request.Snapshot: every row visible to the principal, masked like events
// are, read in one transaction at Cursor.
type Snapshot struct {
	Cursor int64
	Tables []TableSnapshot
}

// TableSnapshot holds the visible rows of one table.
type TableSnapshot struct {
	Table string
	// Key lists the primary key columns: they identify rows across
	// snapshots and change events.
	Key  []string
	Rows []json.RawMessage
}

// WithSnapshotLimit caps the rows of one snapshot (across its tables).
// Default 100,000; larger subscriptions fail with ErrSnapshotTooLarge.
func WithSnapshotLimit(n int) Option {
	return func(o *options) error {
		if n <= 0 {
			return fmt.Errorf("%w: snapshot limit must be positive", ErrInvalid)
		}
		o.snapshotLimit = n
		return nil
	}
}

func (e *Engine) loadSnapshot(ctx context.Context, s *Subscriber) (*Snapshot, error) {
	snap := &Snapshot{}
	limit := e.opts.snapshotLimit
	total := 0

	err := e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) (err error) {
		// SQL rules run on this connection, in this read transaction: a
		// second pooled connection would deadlock once the pool is full of
		// snapshots waiting for one, and would see a different snapshot
		ec := newEvalCtx(ctx, conn)
		ec.roles = s.roles
		for _, name := range s.names {
			ts := s.tables[name]
			query, args := ts.snapshotSQL(s.principal, s.roles)
			stmt, err := conn.PrepareTransient(ctx, query, args...)
			if err != nil {
				return err
			}
			tsnap := TableSnapshot{Table: name, Key: ts.info.pk, Rows: []json.RawMessage{}}
			for {
				ok, err := stmt.Step()
				if err != nil {
					stmt.Finalize()
					return err
				}
				if !ok {
					break
				}
				raw := make([]byte, stmt.ColumnLen(0))
				stmt.ColumnBytes(0, raw)
				// filters pushed into SQL only pre-select rows: the real
				// access decision is always the Go policy evaluation
				c := &Change{Table: name, Op: OpInsert, New: raw}
				visible, cols, err := ts.visible(ec, s.principal, c, false)
				if err != nil {
					e.log.Warn("realtime: access check failed, row withheld from snapshot",
						"table", name, "principal", s.principal.ID, "error", err)
					continue
				}
				if !visible {
					continue
				}
				if total++; total > limit {
					stmt.Finalize()
					return fmt.Errorf("%w: more than %d rows", ErrSnapshotTooLarge, limit)
				}
				rec, err := c.project(ts.info, false, cols)
				if err != nil {
					stmt.Finalize()
					return err
				}
				tsnap.Rows = append(tsnap.Rows, rec)
			}
			stmt.Finalize()
			snap.Tables = append(snap.Tables, tsnap)
		}
		// read last, see Engine.Snapshot
		snap.Cursor, err = readHead(ctx, conn)
		return err
	})
	if err != nil {
		return nil, err
	}
	return snap, nil
}

// snapshotSQL builds the snapshot query of a table. Client filters and
// policy rules that SQLite evaluates exactly like the Go code are pushed
// into the WHERE clause so indexes narrow the scan; anything else is left
// to the Go evaluation, which every row goes through anyway. A pushed
// condition may therefore only ever let more rows through, never fewer.
func (ts *tableSub) snapshotSQL(p *Principal, roles map[string]struct{}) (string, []any) {
	var (
		conds []string
		args  []any
	)
	for _, w := range ts.where {
		if sql, a, ok := ts.condSQL(w, p); ok {
			conds = append(conds, sql)
			args = append(args, a...)
		}
	}
	if !ts.full {
		// policies are OR'ed: push them only if every one translates
		var (
			alts    []string
			altArgs []any
			all     = true
		)
		for _, pol := range ts.policies {
			if pol.Rule == nil {
				all = false // an unconditional policy: no row restriction
				break
			}
			sql, a, ok := ts.ruleSQL(pol.Rule, p, roles)
			if !ok {
				all = false
				break
			}
			alts = append(alts, sql)
			altArgs = append(altArgs, a...)
		}
		if all && len(alts) > 0 {
			conds = append(conds, "("+strings.Join(alts, " OR ")+")")
			args = append(args, altArgs...)
		}
	}

	query := "SELECT " + ts.info.imageSQL + " FROM " + quoteIdent(ts.info.name) + " AS t"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	return query, args
}

// ruleSQL translates a rule into a SQL condition that holds for at least
// every row the rule allows. ok is false when no useful condition exists.
func (ts *tableSub) ruleSQL(r Rule, p *Principal, roles map[string]struct{}) (string, []any, bool) {
	switch r := r.(type) {
	case Cond:
		return ts.condSQL(r, p)
	case constRule:
		if r {
			return "1", nil, true
		}
		return "0", nil, true
	case roleRule:
		if _, ok := roles[string(r)]; ok {
			return "1", nil, true
		}
		return "0", nil, true
	case andRule:
		// dropping untranslatable terms only widens an AND
		var (
			parts []string
			args  []any
		)
		for _, sub := range r {
			if sql, a, ok := ts.ruleSQL(sub, p, roles); ok {
				parts = append(parts, sql)
				args = append(args, a...)
			}
		}
		if len(parts) == 0 {
			return "", nil, false
		}
		return "(" + strings.Join(parts, " AND ") + ")", args, true
	case orRule:
		if len(r) == 0 {
			return "0", nil, true
		}
		var (
			parts []string
			args  []any
		)
		for _, sub := range r {
			sql, a, ok := ts.ruleSQL(sub, p, roles)
			if !ok {
				return "", nil, false
			}
			parts = append(parts, sql)
			args = append(args, a...)
		}
		return "(" + strings.Join(parts, " OR ") + ")", args, true
	}
	// Not, Exists, Func: evaluated in Go only
	return "", nil, false
}

// condSQL translates one comparison. It only does so where SQLite's type
// affinity makes the comparison agree with the Go one: numeric columns
// convert numeric text the way compare does, TEXT columns are only compared
// with text.
func (ts *tableSub) condSQL(c Cond, p *Principal) (string, []any, bool) {
	aff, ok := ts.info.affinity[c.Column]
	if !ok || aff == "BLOB" || c.Column == "rowid" {
		return "", nil, false
	}
	col := "t." + quoteIdent(c.Column)

	bindable := func(v any) (any, bool) {
		v = resolve(v, p)
		switch v := v.(type) {
		case nil:
			return nil, true
		case string:
			return v, true
		case json.Number:
			if aff == "TEXT" {
				return nil, false
			}
			return v.String(), true
		case int, int8, int16, int32, int64, uint8, uint16, uint32, float32, float64, bool:
			if aff == "TEXT" {
				return nil, false
			}
			return v, true
		}
		return nil, false
	}

	switch c.Op {
	case CmpIs:
		if c.Value != nil {
			return "", nil, false // IS TRUE/FALSE: Go only
		}
		if c.Negate {
			return col + " IS NOT NULL", nil, true
		}
		return col + " IS NULL", nil, true
	case CmpIn:
		args := make([]any, 0, len(c.Values))
		for _, v := range c.Values {
			b, ok := bindable(v)
			if !ok {
				return "", nil, false
			}
			args = append(args, b)
		}
		return col + " IN (" + sqlite.Placeholders(len(args)) + ")", args, true
	}

	v, ok := bindable(c.Value)
	if !ok {
		return "", nil, false
	}
	op := map[CmpOp]string{CmpEq: "=", CmpNeq: "<>", CmpLt: "<", CmpLte: "<=", CmpGt: ">", CmpGte: ">="}[c.Op]
	if op == "" {
		return "", nil, false
	}
	return col + " " + op + " ?", []any{v}, true
}

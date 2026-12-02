package realtime

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ella.to/sqlite"
)

// schemaSQL creates the change log. Ids double as SSE resume cursors, so
// they must never be reused. Instead of AUTOINCREMENT, which costs a
// sqlite_sequence update per captured row (~27% of the write overhead),
// pruning always keeps the newest change: max(id)+1 then never goes back.
const schemaSQL = `
CREATE TABLE IF NOT EXISTS _realtime_changes (
	id  INTEGER PRIMARY KEY,
	tbl TEXT    NOT NULL,
	op  INTEGER NOT NULL,
	old TEXT,
	new TEXT,
	ts  INTEGER NOT NULL,
	tx  INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS _realtime_state (
	key   TEXT PRIMARY KEY,
	value INTEGER NOT NULL
) WITHOUT ROWID;
`

// migrateSQL upgrades change logs created before transaction ids existed.
const migrateSQL = `ALTER TABLE _realtime_changes ADD COLUMN tx INTEGER NOT NULL DEFAULT 0`

const (
	sqlHead       = `SELECT coalesce(max(id), 0) FROM _realtime_changes`
	sqlPrunedUpTo = `SELECT value FROM _realtime_state WHERE key = 'pruned_upto'`
	sqlReadBatch  = `SELECT id, tbl, op, old, new, ts, tx FROM _realtime_changes WHERE id > ? ORDER BY id LIMIT ?`
	// sqlReadTxRest completes a transaction cut by a batch limit. Changes of
	// one transaction have consecutive ids (SQLite has a single writer).
	sqlReadTxRest = `SELECT id, tbl, op, old, new, ts, tx FROM _realtime_changes WHERE id > ? AND tx = ? ORDER BY id`
)

// maxJSONPairs bounds the key/value pairs per json_object/json_insert call,
// keeping wide tables under SQLITE_MAX_FUNCTION_ARG.
const maxJSONPairs = 60

// tableInfo describes a tracked table.
type tableInfo struct {
	name     string
	columns  []string // tracked columns in table order
	colIndex map[string]int
	pk       []string
	pkSet    colset
	ops      Op

	// imageSQL builds the JSON image of a row of the table aliased "t",
	// exactly like the capture triggers do (used by snapshots).
	imageSQL string
	// affinity maps each tracked column to its SQLite type affinity, which
	// decides whether a filter can be pushed down into SQL.
	affinity map[string]string
}

func (t *tableInfo) hasColumn(c string) bool {
	_, ok := t.colIndex[c]
	return ok
}

// colsetOf builds the column set for names, which must all be tracked.
func (t *tableInfo) colsetOf(names []string) (colset, error) {
	s := newColset(len(t.columns))
	for _, n := range names {
		i, ok := t.colIndex[n]
		if !ok {
			return nil, fmt.Errorf("%w: table %q has no tracked column %q", ErrInvalid, t.name, n)
		}
		s.set(i)
	}
	return s, nil
}

// colset is a bit set over a table's tracked columns. A nil colset means
// "every column".
type colset []uint64

func newColset(n int) colset { return make(colset, (n+63)/64) }

func (s colset) set(i int)      { s[i/64] |= 1 << (i % 64) }
func (s colset) has(i int) bool { return s[i/64]&(1<<(i%64)) != 0 }
func (s colset) union(o colset) {
	for i := range s {
		s[i] |= o[i]
	}
}
func (s colset) equal(o colset) bool { return slices.Equal(s, o) }
func (s colset) clone() colset       { return slices.Clone(s) }

// TrackOption configures Track.
type TrackOption func(*trackConfig)

type trackConfig struct {
	include     []string
	exclude     []string
	ops         Op
	noopUpdates bool
}

// Columns limits the captured columns. Primary key columns are always
// captured.
func Columns(cols ...string) TrackOption {
	return func(c *trackConfig) { c.include = append(c.include, cols...) }
}

// ExcludeColumns keeps columns (password hashes, secrets, large blobs) out of
// the change log entirely. Updates that only touch excluded columns do not
// produce events.
func ExcludeColumns(cols ...string) TrackOption {
	return func(c *trackConfig) { c.exclude = append(c.exclude, cols...) }
}

// TrackOps limits which operations are captured. Default OpAll.
func TrackOps(ops Op) TrackOption {
	return func(c *trackConfig) { c.ops = ops }
}

// EmitNoopUpdates captures UPDATE statements that leave every tracked column
// unchanged. By default they are skipped.
func EmitNoopUpdates() TrackOption {
	return func(c *trackConfig) { c.noopUpdates = true }
}

// Track starts capturing changes of table. It installs (or replaces) the
// capture triggers, so it is idempotent and must be called again after the
// table's columns change. Triggers live in the database: call Track for each
// table on every start, before adding policies.
func (e *Engine) Track(ctx context.Context, table string, opts ...TrackOption) error {
	if err := validTableName(table); err != nil {
		return err
	}
	cfg := trackConfig{ops: OpAll}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.ops&OpAll == 0 {
		return fmt.Errorf("%w: no operation to track", ErrInvalid)
	}

	var info *tableInfo
	err := e.db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		meta, err := introspect(ctx, conn, table)
		if err != nil {
			return err
		}
		info, err = meta.tracked(cfg)
		if err != nil {
			return err
		}
		info.imageSQL = rowImageSQL(meta, info, "t")
		info.affinity = make(map[string]string, len(info.columns))
		for _, c := range info.columns {
			if cm, ok := meta.column(c); ok {
				info.affinity[c] = affinityOf(cm.declType)
			} else {
				info.affinity[c] = "INTEGER" // the rowid pseudo column
			}
		}
		return conn.ExecScript(dropTriggersSQL(table) + createTriggersSQL(meta, info, cfg))
	})
	if err != nil {
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	// Recompile the policies against the new column layout. Live
	// subscriptions keep using the old policy values (and the old layout
	// their column sets index into), so compile copies, never in place.
	old := e.policies[table]
	recompiled := make([]*Policy, len(old))
	for i, p := range old {
		cp := *p
		if err := cp.compile(info); err != nil {
			// re-tracking dropped a column a policy relies on
			return err
		}
		recompiled[i] = &cp
	}
	e.policies[table] = recompiled
	e.tables[table] = info
	return nil
}

// Untrack removes the capture triggers of table and its policies. Existing
// subscriptions on the table stop receiving events.
func (e *Engine) Untrack(ctx context.Context, table string) error {
	if err := validTableName(table); err != nil {
		return err
	}
	err := e.db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript(dropTriggersSQL(table))
	})
	if err != nil {
		return err
	}
	e.mu.Lock()
	delete(e.tables, table)
	delete(e.policies, table)
	e.mu.Unlock()
	return nil
}

// Tables returns the names of the tracked tables.
func (e *Engine) Tables() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	names := make([]string, 0, len(e.tables))
	for n := range e.tables {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

type columnMeta struct {
	name     string
	declType string
	pk       int // 1-based position in the primary key, 0 if not part of it
}

type tableMeta struct {
	name         string
	columns      []columnMeta
	strict       bool
	withoutRowid bool
}

func introspect(ctx context.Context, conn *sqlite.Conn, table string) (*tableMeta, error) {
	meta := &tableMeta{name: table}

	stmt, err := conn.Prepare(ctx, `SELECT strict, wr FROM pragma_table_list WHERE schema = 'main' AND name = ? AND type = 'table'`, table)
	if err != nil {
		return nil, err
	}
	found, err := stmt.Step()
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("%w: table %q does not exist", ErrInvalid, table)
	}
	meta.strict = stmt.ColumnInt64(0) != 0
	meta.withoutRowid = stmt.ColumnInt64(1) != 0
	if err := stmt.Reset(); err != nil {
		return nil, err
	}

	stmt, err = conn.Prepare(ctx, `SELECT name, type, pk FROM pragma_table_info(?)`, table)
	if err != nil {
		return nil, err
	}
	for {
		ok, err := stmt.Step()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		meta.columns = append(meta.columns, columnMeta{
			name:     stmt.ColumnText(0),
			declType: stmt.ColumnText(1),
			pk:       int(stmt.ColumnInt64(2)),
		})
	}
	return meta, nil
}

// tracked applies the column selection of cfg.
func (m *tableMeta) tracked(cfg trackConfig) (*tableInfo, error) {
	exists := make(map[string]bool, len(m.columns))
	for _, c := range m.columns {
		exists[c.name] = true
	}
	for _, c := range slices.Concat(cfg.include, cfg.exclude) {
		if !exists[c] {
			return nil, fmt.Errorf("%w: table %q has no column %q", ErrInvalid, m.name, c)
		}
	}

	info := &tableInfo{name: m.name, colIndex: map[string]int{}, ops: cfg.ops}

	var pkCols []columnMeta
	for _, c := range m.columns {
		isPK := c.pk > 0
		if isPK {
			pkCols = append(pkCols, c)
		}
		if !isPK {
			if len(cfg.include) > 0 && !slices.Contains(cfg.include, c.name) {
				continue
			}
			if slices.Contains(cfg.exclude, c.name) {
				continue
			}
		} else if slices.Contains(cfg.exclude, c.name) {
			return nil, fmt.Errorf("%w: primary key column %q of %q cannot be excluded", ErrInvalid, c.name, m.name)
		}
		info.colIndex[c.name] = len(info.columns)
		info.columns = append(info.columns, c.name)
	}

	slices.SortFunc(pkCols, func(a, b columnMeta) int { return a.pk - b.pk })
	for _, c := range pkCols {
		info.pk = append(info.pk, c.name)
	}
	if len(info.pk) == 0 && !m.withoutRowid && !info.hasColumn("rowid") {
		// no declared key: expose the rowid so clients can identify rows
		info.colIndex["rowid"] = len(info.columns)
		info.columns = append(info.columns, "rowid")
		info.pk = []string{"rowid"}
	}

	info.pkSet = newColset(len(info.columns))
	for _, c := range info.pk {
		info.pkSet.set(info.colIndex[c])
	}
	return info, nil
}

func (m *tableMeta) column(name string) (columnMeta, bool) {
	for _, c := range m.columns {
		if c.name == name {
			return c, true
		}
	}
	return columnMeta{}, false
}

func triggerName(table, op string) string {
	return quoteIdent("_realtime_" + table + "_" + op)
}

func dropTriggersSQL(table string) string {
	var sb strings.Builder
	for _, op := range []string{"insert", "update", "delete"} {
		fmt.Fprintf(&sb, "DROP TRIGGER IF EXISTS %s;\n", triggerName(table, op))
	}
	return sb.String()
}

func createTriggersSQL(meta *tableMeta, info *tableInfo, cfg trackConfig) string {
	var sb strings.Builder
	table := quoteIdent(info.name)
	tbl := quoteString(info.name)
	const ts = `CAST(unixepoch('subsec') * 1000 AS INTEGER)`

	if info.ops&OpInsert != 0 {
		fmt.Fprintf(&sb, "CREATE TRIGGER %s AFTER INSERT ON %s BEGIN\n", triggerName(info.name, "insert"), table)
		fmt.Fprintf(&sb, "  INSERT INTO _realtime_changes (tbl, op, old, new, ts) VALUES (%s, %d, NULL, %s, %s);\nEND;\n",
			tbl, OpInsert, rowImageSQL(meta, info, "NEW"), ts)
	}

	if info.ops&OpUpdate != 0 {
		fmt.Fprintf(&sb, "CREATE TRIGGER %s AFTER UPDATE ON %s", triggerName(info.name, "update"), table)
		if !cfg.noopUpdates {
			conds := make([]string, 0, len(info.columns))
			for _, c := range info.columns {
				q := quoteIdent(c)
				conds = append(conds, "OLD."+q+" IS NOT NEW."+q)
			}
			sb.WriteString(" WHEN " + strings.Join(conds, " OR "))
		}
		sb.WriteString(" BEGIN\n")
		fmt.Fprintf(&sb, "  INSERT INTO _realtime_changes (tbl, op, old, new, ts) VALUES (%s, %d, %s, %s, %s);\nEND;\n",
			tbl, OpUpdate, rowImageSQL(meta, info, "OLD"), rowImageSQL(meta, info, "NEW"), ts)
	}

	if info.ops&OpDelete != 0 {
		fmt.Fprintf(&sb, "CREATE TRIGGER %s AFTER DELETE ON %s BEGIN\n", triggerName(info.name, "delete"), table)
		fmt.Fprintf(&sb, "  INSERT INTO _realtime_changes (tbl, op, old, new, ts) VALUES (%s, %d, %s, NULL, %s);\nEND;\n",
			tbl, OpDelete, rowImageSQL(meta, info, "OLD"), ts)
	}
	return sb.String()
}

// rowImageSQL returns a SQL expression building the JSON object of the
// tracked columns of the OLD or NEW row.
func rowImageSQL(meta *tableMeta, info *tableInfo, ref string) string {
	var sb strings.Builder
	for start := 0; start < len(info.columns); start += maxJSONPairs {
		end := min(start+maxJSONPairs, len(info.columns))
		chunk := info.columns[start:end]
		if start == 0 {
			sb.WriteString("json_object(")
			for i, c := range chunk {
				if i > 0 {
					sb.WriteString(", ")
				}
				sb.WriteString(quoteString(c) + ", " + columnValueSQL(meta, ref, c))
			}
			sb.WriteString(")")
			continue
		}
		// wide tables: extend the object chunk by chunk. json_insert keeps
		// NULL values, unlike json_patch.
		prev := sb.String()
		sb.Reset()
		sb.WriteString("json_insert(" + prev)
		for _, c := range chunk {
			sb.WriteString(", " + quoteString(`$."`+strings.ReplaceAll(c, `"`, `\"`)+`"`) + ", " + columnValueSQL(meta, ref, c))
		}
		sb.WriteString(")")
	}
	return sb.String()
}

// columnValueSQL reads one column of the OLD/NEW row. JSON cannot hold BLOB
// values, so blobs are hex encoded; STRICT tables guarantee the type and skip
// the check.
func columnValueSQL(meta *tableMeta, ref, col string) string {
	v := ref + "." + quoteIdent(col)
	if col == "rowid" {
		if _, ok := meta.column("rowid"); !ok {
			return ref + ".rowid"
		}
	}
	if cm, ok := meta.column(col); ok && meta.strict {
		switch strings.ToUpper(cm.declType) {
		case "INT", "INTEGER", "REAL", "TEXT":
			return v
		}
	}
	return "CASE WHEN typeof(" + v + ") = 'blob' THEN hex(" + v + ") ELSE " + v + " END"
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func quoteString(s string) string { return `'` + strings.ReplaceAll(s, `'`, `''`) + `'` }

// head returns the id of the newest change ever written.
func (e *Engine) head(ctx context.Context) (head int64, err error) {
	err = e.db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		head, err = readHead(ctx, conn)
		return err
	})
	return head, err
}

func readHead(ctx context.Context, conn *sqlite.Conn) (int64, error) {
	return readInt(ctx, conn, sqlHead)
}

func readPrunedUpTo(ctx context.Context, conn *sqlite.Conn) (int64, error) {
	return readInt(ctx, conn, sqlPrunedUpTo)
}

// readInt returns the single integer selected by query, or 0 for no row.
func readInt(ctx context.Context, conn *sqlite.Conn, query string, args ...any) (int64, error) {
	stmt, err := conn.Prepare(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	ok, err := stmt.Step()
	if err != nil {
		return 0, err
	}
	var v int64
	if ok {
		v = stmt.ColumnInt64(0)
	}
	return v, stmt.Reset()
}

// readChanges loads up to limit changes with id > after. When tables is not
// empty only changes of those tables (and at most id <= upTo) are returned.
func readChanges(ctx context.Context, conn *sqlite.Conn, after, upTo int64, tables []string, limit int) ([]*Change, error) {
	var (
		stmt *sqlite.Stmt
		err  error
	)
	if len(tables) == 0 {
		stmt, err = conn.Prepare(ctx, sqlReadBatch, after, limit)
	} else {
		args := make([]any, 0, len(tables)+3)
		args = append(args, after, upTo)
		for _, t := range tables {
			args = append(args, t)
		}
		args = append(args, limit)
		// the statement text only depends on len(tables), so the
		// per-connection statement cache stays small
		stmt, err = conn.Prepare(ctx, `SELECT id, tbl, op, old, new, ts, tx FROM _realtime_changes WHERE id > ? AND id <= ? AND tbl IN (`+
			sqlite.Placeholders(len(tables))+`) ORDER BY id LIMIT ?`, args...)
	}
	if err != nil {
		return nil, err
	}

	return scanChanges(stmt, nil)
}

// readWholeTx is readChanges that never cuts a transaction in two: when the
// limit ends inside one, the rest of it is read too. Delivering a
// transaction in one piece is what keeps client caches consistent.
func readWholeTx(ctx context.Context, conn *sqlite.Conn, after, upTo int64, tables []string, limit int) ([]*Change, error) {
	changes, err := readChanges(ctx, conn, after, upTo, tables, limit)
	if err != nil || len(changes) < limit {
		return changes, err
	}
	last := changes[len(changes)-1]
	if last.Tx == 0 {
		return changes, nil
	}
	stmt, err := conn.Prepare(ctx, sqlReadTxRest, last.ID, last.Tx)
	if err != nil {
		return nil, err
	}
	rest, err := scanChanges(stmt, nil)
	if err != nil {
		return nil, err
	}
	for _, c := range rest {
		if upTo > 0 && c.ID > upTo {
			break
		}
		if len(tables) > 0 && !slices.Contains(tables, c.Table) {
			continue
		}
		changes = append(changes, c)
	}
	return changes, nil
}

func scanChanges(stmt *sqlite.Stmt, changes []*Change) ([]*Change, error) {
	for {
		ok, err := stmt.Step()
		if err != nil {
			_ = stmt.Reset()
			return nil, err
		}
		if !ok {
			return changes, nil
		}
		c := &Change{
			ID:    stmt.ColumnInt64(0),
			Table: stmt.ColumnText(1),
			Op:    Op(stmt.ColumnInt64(2)),
			TS:    stmt.ColumnInt64(5),
			Tx:    stmt.ColumnInt64(6),
		}
		if n := stmt.ColumnLen(3); n > 0 {
			c.Old = make([]byte, n)
			stmt.ColumnBytes(3, c.Old)
		}
		if n := stmt.ColumnLen(4); n > 0 {
			c.New = make([]byte, n)
			stmt.ColumnBytes(4, c.New)
		}
		changes = append(changes, c)
	}
}

// affinityOf returns the SQLite type affinity of a declared column type,
// following https://sqlite.org/datatype3.html#determination_of_column_affinity
func affinityOf(declType string) string {
	t := strings.ToUpper(declType)
	switch {
	case strings.Contains(t, "INT"):
		return "INTEGER"
	case strings.Contains(t, "CHAR"), strings.Contains(t, "CLOB"), strings.Contains(t, "TEXT"):
		return "TEXT"
	case t == "", strings.Contains(t, "BLOB"):
		return "BLOB"
	case strings.Contains(t, "REAL"), strings.Contains(t, "FLOA"), strings.Contains(t, "DOUB"):
		return "REAL"
	}
	return "NUMERIC"
}

// migrate upgrades a change log created by an older version.
func migrate(ctx context.Context, db *sqlite.Database) error {
	return db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		n, err := readInt(ctx, conn, `SELECT count(*) FROM pragma_table_info('_realtime_changes') WHERE name = 'tx'`)
		if err != nil || n > 0 {
			return err
		}
		return conn.ExecScript(migrateSQL)
	})
}

package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"ella.to/sqlite"
)

// Principal is the authenticated identity behind a subscription.
type Principal struct {
	// ID identifies the user (the JWT "sub" claim). Empty for anonymous.
	ID string
	// Roles are the roles granted to the principal. Inherited roles (see
	// Engine.DefineRole) are added automatically.
	Roles []string
	// Claims holds any extra attributes (tenant id, org id, ...) that rules
	// can reference with Claim.
	Claims map[string]any
}

// HasRole reports whether role is one of the principal's direct roles.
func (p *Principal) HasRole(role string) bool { return slices.Contains(p.Roles, role) }

// Claim returns a claim value, or nil.
func (p *Principal) Claim(key string) any {
	if p == nil || p.Claims == nil {
		return nil
	}
	return p.Claims[key]
}

// Policy grants roles read access to a table.
type Policy struct {
	// Name is used in error messages.
	Name string
	// Roles the policy applies to. "*" matches every principal, including
	// anonymous ones. Required.
	Roles []string
	// Rule restricts the visible rows (row level security). nil allows
	// every row.
	Rule Rule
	// Columns restricts the visible columns (column level security). nil
	// allows every tracked column. Primary key columns are always visible so
	// clients can identify rows.
	Columns []string

	colset colset // compiled Columns, nil for all
}

func (p *Policy) compile(t *tableInfo) error {
	if p.Rule != nil {
		if err := checkRuleColumns(t, p.Rule); err != nil {
			return fmt.Errorf("policy %q: %w", p.Name, err)
		}
	}
	if p.Columns == nil {
		p.colset = nil
		return nil
	}
	cs, err := t.colsetOf(p.Columns)
	if err != nil {
		return fmt.Errorf("policy %q: %w", p.Name, err)
	}
	cs.union(t.pkSet)
	p.colset = cs
	return nil
}

func (p *Policy) appliesTo(roles map[string]struct{}) bool {
	for _, r := range p.Roles {
		if r == "*" {
			return true
		}
		if _, ok := roles[r]; ok {
			return true
		}
	}
	return false
}

// AddPolicy grants access to table. The table must be tracked. Policies
// apply to subscriptions created afterwards.
func (e *Engine) AddPolicy(table string, p Policy) error {
	if len(p.Roles) == 0 {
		return fmt.Errorf("%w: policy %q has no roles (use \"*\" for everyone)", ErrInvalid, p.Name)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	t, ok := e.tables[table]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownTable, table)
	}
	p.Columns = slices.Clone(p.Columns)
	p.Roles = slices.Clone(p.Roles)
	if err := p.compile(t); err != nil {
		return err
	}
	e.policies[table] = append(e.policies[table], &p)
	return nil
}

// Row is a decoded row image. Integers and reals are json.Number, text is
// string, NULL is nil and BLOBs are hex encoded strings.
type Row map[string]any

// String returns the column as a string ("" for NULL).
func (r Row) String(col string) string {
	switch v := r[col].(type) {
	case nil:
		return ""
	case string:
		return v
	case json.Number:
		return v.String()
	default:
		return fmt.Sprint(v)
	}
}

// Int returns the column as an int64 (0 if it is not a number).
func (r Row) Int(col string) int64 {
	n, _ := toInt(r[col])
	return n
}

// Rule decides whether a row is visible to a principal. Build rules with
// the helpers of this package (Eq, In, And, Exists, ...) or Func.
type Rule interface {
	eval(ec *evalCtx, p *Principal, row Row) (bool, error)
}

// columnsRule is implemented by rules that reference columns, so policies
// can be validated when they are added.
type columnsRule interface {
	columns() []string
}

func checkRuleColumns(t *tableInfo, r Rule) error {
	cr, ok := r.(columnsRule)
	if !ok {
		return nil
	}
	for _, c := range cr.columns() {
		if !t.hasColumn(c) {
			return fmt.Errorf("%w: rule references column %q which is not tracked on %q", ErrInvalid, c, t.name)
		}
	}
	return nil
}

// Value resolves the right hand side of a comparison for a principal.
// Literals (strings, numbers, bools, nil) are used as is; UserID and Claim
// are resolved per principal.
type dynamicValue interface {
	resolve(p *Principal) any
}

type userIDValue struct{}

func (userIDValue) resolve(p *Principal) any { return p.ID }

// UserID is a comparison value resolving to Principal.ID.
func UserID() any { return userIDValue{} }

type claimValue string

func (c claimValue) resolve(p *Principal) any { return p.Claim(string(c)) }

// Claim is a comparison value resolving to the principal's claim key.
func Claim(key string) any { return claimValue(key) }

func resolve(v any, p *Principal) any {
	if d, ok := v.(dynamicValue); ok {
		return d.resolve(p)
	}
	return v
}

// CmpOp is a comparison operator.
type CmpOp uint8

const (
	CmpEq CmpOp = iota + 1
	CmpNeq
	CmpLt
	CmpLte
	CmpGt
	CmpGte
	CmpIn
	CmpIs // IS NULL / IS NOT NULL / IS TRUE / IS FALSE
)

var cmpNames = map[string]CmpOp{
	"eq": CmpEq, "neq": CmpNeq, "lt": CmpLt, "lte": CmpLte,
	"gt": CmpGt, "gte": CmpGte, "in": CmpIn, "is": CmpIs,
}

func (o CmpOp) String() string {
	for k, v := range cmpNames {
		if v == o {
			return k
		}
	}
	return "?" + strconv.Itoa(int(o))
}

// Cond compares a column with a value. It is a Rule, and it is what client
// supplied filters are parsed into.
type Cond struct {
	Column string
	Op     CmpOp
	Value  any   // for every operator but CmpIn; may be UserID() or Claim(...)
	Values []any // for CmpIn
	Negate bool  // only meaningful for CmpIs: IS NOT
}

func (c Cond) columns() []string { return []string{c.Column} }

func (c Cond) eval(_ *evalCtx, p *Principal, row Row) (bool, error) {
	return c.match(p, row), nil
}

func (c Cond) match(p *Principal, row Row) bool {
	v, present := row[c.Column]
	if !present {
		return false
	}
	switch c.Op {
	case CmpIs:
		want := resolve(c.Value, p)
		var ok bool
		switch want {
		case nil:
			ok = v == nil
		case true:
			n, isNum := toInt(v)
			ok = isNum && n != 0
		case false:
			n, isNum := toInt(v)
			ok = isNum && n == 0
		}
		return ok != c.Negate
	case CmpIn:
		for _, want := range c.Values {
			if cmp, ok := compare(v, resolve(want, p)); ok && cmp == 0 {
				return true
			}
		}
		return false
	}
	cmp, ok := compare(v, resolve(c.Value, p))
	if !ok {
		// SQL semantics: comparisons with NULL (or incomparable values) are
		// never true, not even for <>
		return false
	}
	switch c.Op {
	case CmpEq:
		return cmp == 0
	case CmpNeq:
		return cmp != 0
	case CmpLt:
		return cmp < 0
	case CmpLte:
		return cmp <= 0
	case CmpGt:
		return cmp > 0
	case CmpGte:
		return cmp >= 0
	}
	return false
}

// Eq matches rows whose column equals v.
func Eq(col string, v any) Rule { return Cond{Column: col, Op: CmpEq, Value: v} }

// Neq matches rows whose column differs from v (and is not NULL).
func Neq(col string, v any) Rule { return Cond{Column: col, Op: CmpNeq, Value: v} }

// Lt matches rows whose column is less than v.
func Lt(col string, v any) Rule { return Cond{Column: col, Op: CmpLt, Value: v} }

// Lte matches rows whose column is less than or equal to v.
func Lte(col string, v any) Rule { return Cond{Column: col, Op: CmpLte, Value: v} }

// Gt matches rows whose column is greater than v.
func Gt(col string, v any) Rule { return Cond{Column: col, Op: CmpGt, Value: v} }

// Gte matches rows whose column is greater than or equal to v.
func Gte(col string, v any) Rule { return Cond{Column: col, Op: CmpGte, Value: v} }

// In matches rows whose column equals one of vs.
func In(col string, vs ...any) Rule { return Cond{Column: col, Op: CmpIn, Values: vs} }

// IsNull matches rows whose column is NULL.
func IsNull(col string) Rule { return Cond{Column: col, Op: CmpIs} }

// NotNull matches rows whose column is not NULL.
func NotNull(col string) Rule { return Cond{Column: col, Op: CmpIs, Negate: true} }

// Owner matches rows whose column holds the principal's ID. It is the most
// common row level rule ("users see their own rows").
func Owner(col string) Rule { return Eq(col, UserID()) }

type constRule bool

func (r constRule) eval(*evalCtx, *Principal, Row) (bool, error) { return bool(r), nil }

// All allows every row.
func All() Rule { return constRule(true) }

// None allows no row.
func None() Rule { return constRule(false) }

type andRule []Rule

func (r andRule) eval(ec *evalCtx, p *Principal, row Row) (bool, error) {
	for _, sub := range r {
		ok, err := sub.eval(ec, p, row)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

func (r andRule) columns() []string { return ruleColumns(r) }

type orRule []Rule

func (r orRule) eval(ec *evalCtx, p *Principal, row Row) (bool, error) {
	var firstErr error
	for _, sub := range r {
		ok, err := sub.eval(ec, p, row)
		if ok {
			return true, nil
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return false, firstErr
}

func (r orRule) columns() []string { return ruleColumns(r) }

func ruleColumns(rules []Rule) []string {
	var cols []string
	for _, r := range rules {
		if cr, ok := r.(columnsRule); ok {
			cols = append(cols, cr.columns()...)
		}
	}
	return cols
}

// And allows a row when every rule allows it. Rules are evaluated in order
// and stop at the first false, so put cheap rules first.
func And(rules ...Rule) Rule { return andRule(rules) }

// Or allows a row when any rule allows it.
func Or(rules ...Rule) Rule { return orRule(rules) }

type notRule struct{ r Rule }

func (n notRule) eval(ec *evalCtx, p *Principal, row Row) (bool, error) {
	ok, err := n.r.eval(ec, p, row)
	if err != nil {
		return false, err
	}
	return !ok, nil
}

func (n notRule) columns() []string { return ruleColumns([]Rule{n.r}) }

// Not inverts a rule. An erroring rule stays denied.
func Not(r Rule) Rule { return notRule{r} }

type roleRule string

func (r roleRule) eval(ec *evalCtx, p *Principal, _ Row) (bool, error) {
	_, ok := ec.roles[string(r)]
	return ok, nil
}

// HasRole allows rows only when the principal has role (directly or through
// inheritance). Combine it with other rules, e.g.
// Or(Owner("user_id"), HasRole("moderator")).
func HasRole(role string) Rule { return roleRule(role) }

type funcRule func(p *Principal, row Row) bool

func (f funcRule) eval(_ *evalCtx, p *Principal, row Row) (bool, error) { return f(p, row), nil }

// Func wraps arbitrary Go logic as a rule. It runs on the dispatcher
// goroutine for every candidate event, so keep it fast and non-blocking.
func Func(fn func(p *Principal, row Row) bool) Rule { return funcRule(fn) }

// Col is an Exists argument resolving to a column of the row.
type Col string

type existsRule struct {
	query string
	args  []any
}

// Exists allows a row when the SQL query returns at least one row, e.g. a
// membership check:
//
//	realtime.Exists(`SELECT 1 FROM room_members WHERE room_id = ? AND user_id = ?`,
//		realtime.Col("room_id"), realtime.UserID())
//
// Arguments may be Col, UserID, Claim or literal values. Results are
// memoised per dispatch batch, so a burst of events for the same room costs
// one query per distinct argument set, not one per event and subscriber.
//
// The query runs when the event is dispatched (usually within a millisecond
// of the commit), against the current database state, not the state at
// commit time. A message posted just before a user joins a room may thus be
// delivered to them, and one posted just before they leave may be withheld.
// When access must follow the state at write time exactly, denormalise the
// deciding value into the row (e.g. an audience column) and use a column
// rule such as Eq or In instead.
func Exists(query string, args ...any) Rule {
	return &existsRule{query: "SELECT EXISTS (" + query + ")", args: args}
}

func (r *existsRule) columns() []string {
	var cols []string
	for _, a := range r.args {
		if c, ok := a.(Col); ok {
			cols = append(cols, string(c))
		}
	}
	return cols
}

func (r *existsRule) eval(ec *evalCtx, p *Principal, row Row) (bool, error) {
	key := ec.keyBuf[:0]
	for _, a := range r.args {
		if c, ok := a.(Col); ok {
			key = appendMemoKey(key, row[string(c)])
		} else {
			key = appendMemoKey(key, resolve(a, p))
		}
	}
	ec.keyBuf = key
	if v, ok := ec.memo[memoKey{r, string(key)}]; ok { // does not allocate
		return v, nil
	}
	k := memoKey{r, string(key)}

	args := make([]any, len(r.args))
	for i, a := range r.args {
		if c, ok := a.(Col); ok {
			args[i] = sqlArg(row[string(c)])
		} else {
			args[i] = resolve(a, p)
		}
	}
	conn, err := ec.conn()
	if err != nil {
		return false, err
	}
	if testExistsHook != nil {
		testExistsHook()
	}
	n, err := readInt(ec.ctx, conn, r.query, args...)
	if err != nil {
		return false, fmt.Errorf("realtime: exists rule: %w", err)
	}
	ec.memo[k] = n != 0
	return n != 0, nil
}

// memoKey identifies the result of one Exists rule for one argument set.
type memoKey struct {
	rule *existsRule
	args string
}

// appendMemoKey appends an encoding of v that differs for arguments that may
// bind differently. Text is length prefixed: a value can hold any byte, and
// must never make two argument lists look the same.
func appendMemoKey(dst []byte, v any) []byte {
	var tag byte
	var text string
	switch v := v.(type) {
	case nil:
		return append(dst, 'z')
	case int:
		return append(strconv.AppendInt(append(dst, 'i'), int64(v), 10), ';')
	case int64:
		return append(strconv.AppendInt(append(dst, 'i'), v, 10), ';')
	case float64: // numeric JWT claims
		return append(strconv.AppendFloat(append(dst, 'f'), v, 'g', -1, 64), ';')
	case string:
		tag, text = 's', v
	case json.Number:
		tag, text = 'n', string(v)
	default:
		tag, text = 'v', fmt.Sprintf("%T:%v", v, v)
	}
	dst = append(dst, tag)
	dst = strconv.AppendInt(dst, int64(len(text)), 10)
	dst = append(dst, ':')
	return append(dst, text...)
}

// testExistsHook, when set by tests, runs before every Exists query.
var testExistsHook func()

// sqlArg converts a decoded JSON value back into a bindable value.
func sqlArg(v any) any {
	if n, ok := v.(json.Number); ok {
		if i, err := n.Int64(); err == nil {
			return i
		}
		if f, err := n.Float64(); err == nil {
			return f
		}
		return n.String()
	}
	return v
}

// evalCtx carries what rules need while evaluating one batch: the
// subscriber's expanded roles, a memo for SQL rules and the connection SQL
// rules run on.
//
// The connection is always one the caller already holds, inside the read
// transaction the evaluated rows came from. An evalCtx never takes a pooled
// connection: holding one connection while waiting for another deadlocks as
// soon as the pool is exhausted by callers doing the same.
type evalCtx struct {
	ctx   context.Context
	c     *sqlite.Conn
	memo  map[memoKey]bool
	roles map[string]struct{}

	keyBuf []byte // scratch for building memo keys
}

func newEvalCtx(ctx context.Context, conn *sqlite.Conn) *evalCtx {
	return &evalCtx{ctx: ctx, c: conn, memo: map[memoKey]bool{}}
}

func (ec *evalCtx) conn() (*sqlite.Conn, error) {
	if ec.c == nil {
		return nil, errors.New("realtime: SQL rule evaluated without a connection")
	}
	return ec.c, nil
}

// reset forgets memoised results, which are only valid within the read
// transaction they were computed in.
func (ec *evalCtx) reset() { clear(ec.memo) }

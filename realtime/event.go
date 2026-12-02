package realtime

import (
	"bytes"
	"encoding/json"
	"strconv"
	"time"

	"ella.to/sse"
)

// Change is one captured row change, as stored in the change log.
type Change struct {
	ID    int64
	Table string
	Op    Op
	Old   json.RawMessage // row before the change, nil for INSERT
	New   json.RawMessage // row after the change, nil for DELETE
	TS    int64           // commit time, unix milliseconds

	oldRow, newRow Row
	oldErr, newErr error
	decoded        uint8 // bit 0: old decoded, bit 1: new decoded

	// variants caches the events built for this change during one
	// dispatch, so subscribers with the same view share one encoding.
	variants []variant
}

type variant struct {
	op               Op
	newCols, oldCols colset
	ev               *Event // nil: this view sees nothing
}

// row lazily decodes the old or new image. Not safe for concurrent use; a
// change is only ever processed by one goroutine.
func (c *Change) row(old bool) (Row, error) {
	if old {
		if c.decoded&1 == 0 {
			c.oldRow, c.oldErr = decodeRow(c.Old)
			c.decoded |= 1
		}
		return c.oldRow, c.oldErr
	}
	if c.decoded&2 == 0 {
		c.newRow, c.newErr = decodeRow(c.New)
		c.decoded |= 2
	}
	return c.newRow, c.newErr
}

func decodeRow(raw []byte) (Row, error) {
	if len(raw) == 0 {
		return Row{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var r Row
	if err := dec.Decode(&r); err != nil {
		return nil, err
	}
	return r, nil
}

// Event is a change as seen by one subscriber: the operation may differ
// from the stored change (an UPDATE moving a row into view is an INSERT) and
// the records only hold the columns the subscriber may see.
//
// Events are shared between subscribers and must not be modified.
type Event struct {
	ID        int64
	Table     string
	Op        Op // 0 for checkpoints
	Record    json.RawMessage
	OldRecord json.RawMessage
	TS        int64 // unix milliseconds

	// Data is the JSON payload sent to clients.
	Data []byte

	frame []byte
}

// IsCheckpoint reports whether the event only advances the cursor: it
// carries no change, but clients should persist its ID as their resume
// position.
func (ev *Event) IsCheckpoint() bool { return ev.Op == 0 }

// Time returns the commit time of the change.
func (ev *Event) Time() time.Time { return time.UnixMilli(ev.TS) }

// Frame returns the encoded SSE frame of the event.
func (ev *Event) Frame() []byte { return ev.frame }

// SSE event names.
const (
	EventChange     = "change"
	EventCheckpoint = "checkpoint"
	EventReady      = "ready"
	EventReset      = "reset"
)

// event returns the (cached) event for the given view of the change, or nil
// when the view sees nothing worth sending.
func (c *Change) event(t *tableInfo, op Op, newCols, oldCols colset, sendOld bool) (*Event, error) {
	for _, v := range c.variants {
		if v.op == op && v.newCols.equal(newCols) && v.oldCols.equal(oldCols) {
			return v.ev, nil
		}
	}
	ev, err := c.buildEvent(t, op, newCols, oldCols, sendOld)
	if err != nil {
		return nil, err
	}
	c.variants = append(c.variants, variant{op: op, newCols: newCols, oldCols: oldCols, ev: ev})
	return ev, nil
}

func (c *Change) buildEvent(t *tableInfo, op Op, newCols, oldCols colset, sendOld bool) (*Event, error) {
	ev := &Event{ID: c.ID, Table: c.Table, Op: op, TS: c.TS}
	var err error
	if op != OpDelete {
		if ev.Record, err = c.project(t, false, newCols); err != nil {
			return nil, err
		}
	}
	masked := newCols != nil || oldCols != nil
	if op == OpDelete || (op == OpUpdate && (sendOld || masked)) {
		if ev.OldRecord, err = c.project(t, true, oldCols); err != nil {
			return nil, err
		}
	}
	if op == OpUpdate && masked && bytes.Equal(ev.Record, ev.OldRecord) {
		// only columns hidden from this view changed: nothing to tell
		return nil, nil
	}
	if op == OpUpdate && !sendOld {
		ev.OldRecord = nil
	}
	ev.encode()
	return ev, nil
}

// project returns the row image restricted to cols (nil: all columns,
// returned as stored without re-encoding).
func (c *Change) project(t *tableInfo, old bool, cols colset) (json.RawMessage, error) {
	raw := c.New
	if old {
		raw = c.Old
	}
	if cols == nil {
		return raw, nil
	}
	row, err := c.row(old)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 0, len(raw))
	buf = append(buf, '{')
	first := true
	for i, name := range t.columns {
		if !cols.has(i) {
			continue
		}
		v, ok := row[name]
		if !ok {
			continue
		}
		if !first {
			buf = append(buf, ',')
		}
		first = false
		buf = appendJSONString(buf, name)
		buf = append(buf, ':')
		vb, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		buf = append(buf, vb...)
	}
	return append(buf, '}'), nil
}

// encode builds the JSON payload and the SSE frame once; every subscriber
// with the same view writes these exact bytes.
func (ev *Event) encode() {
	d := make([]byte, 0, 96+len(ev.Table)+len(ev.Record)+len(ev.OldRecord))
	d = append(d, `{"id":`...)
	d = strconv.AppendInt(d, ev.ID, 10)
	d = append(d, `,"table":`...)
	d = appendJSONString(d, ev.Table)
	d = append(d, `,"type":"`...)
	d = append(d, ev.Op.String()...)
	d = append(d, '"')
	if ev.Record != nil {
		d = append(d, `,"record":`...)
		d = append(d, ev.Record...)
	}
	if ev.OldRecord != nil {
		d = append(d, `,"old_record":`...)
		d = append(d, ev.OldRecord...)
	}
	d = append(d, `,"ts":`...)
	d = strconv.AppendInt(d, ev.TS, 10)
	d = append(d, '}')
	ev.Data = d
	ev.frame = mustFrame(ev.ID, EventChange, d)
}

func newCheckpoint(id int64) *Event {
	ev := &Event{ID: id}
	ev.Data = strconv.AppendInt([]byte(`{"id":`), id, 10)
	ev.Data = append(ev.Data, '}')
	ev.frame = mustFrame(id, EventCheckpoint, ev.Data)
	return ev
}

func mustFrame(id int64, event string, data []byte) []byte {
	var idBuf [20]byte
	frame, err := sse.AppendMessage(make([]byte, 0, len(data)+48), strconv.AppendInt(idBuf[:0], id, 10), event, data)
	if err != nil {
		// ids are digits and event names are constants: cannot happen
		panic(err)
	}
	return frame
}

// appendJSONString appends s as a JSON string literal.
func appendJSONString(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c == '"' || c == '\\' || c >= 0x80 {
			b, _ := json.Marshal(s)
			return append(dst, b...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, s...)
	return append(dst, '"')
}

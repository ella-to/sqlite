package realtime

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"sync"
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
	// Tx identifies the Engine.Write transaction that made the change (the
	// id of its first change); all its changes share it. 0 for writes made
	// outside Engine.Write, whose boundaries are unknown.
	Tx int64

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
	Tx        int64 // transaction id, see Change.Tx

	// Data is the JSON payload sent to clients.
	Data []byte

	frame []byte // SSE frame carrying id: ID (ends a transaction)

	// single is the shared TxUpdate of a transaction made of this event
	// alone, set by the hub so identical views share one update.
	single *TxUpdate
}

// IsCheckpoint reports whether the event only advances the cursor: it
// carries no change, but clients should persist its ID as their resume
// position.
func (ev *Event) IsCheckpoint() bool { return ev.Op == 0 }

// Time returns the commit time of the change.
func (ev *Event) Time() time.Time { return time.UnixMilli(ev.TS) }

// Frame returns the encoded SSE frame of the event, carrying the event id.
func (ev *Event) Frame() []byte { return ev.frame }

// frameWithoutID returns the frame used for every change of a transaction
// but the last: without an SSE id the client's Last-Event-ID keeps pointing
// at the previous transaction boundary until the whole transaction is in.
func (ev *Event) frameWithoutID() []byte {
	// the id is the first line of the frame
	return ev.frame[bytes.IndexByte(ev.frame, '\n')+1:]
}

// TxUpdate is everything one committed transaction changed that a
// subscriber may see, delivered as a unit. An update without events is a
// checkpoint: it only advances the cursor.
type TxUpdate struct {
	Tx int64
	// ID is the id of the transaction's last change (visible or not): the
	// resume cursor once the update has been applied.
	ID     int64
	Events []*Event

	frame []byte // shared encoding, set for checkpoints
}

// IsCheckpoint reports whether the update carries no change.
func (u *TxUpdate) IsCheckpoint() bool { return len(u.Events) == 0 }

// AppendFrames appends the SSE frames of the update to dst. Only the last
// frame carries an id, so a client knows the transaction is complete (and
// applies it atomically) when it sees one.
func (u *TxUpdate) AppendFrames(dst []byte) []byte {
	if len(u.Events) == 0 {
		if u.frame == nil {
			u.frame = mustFrame(u.ID, EventCheckpoint, checkpointData(u.ID))
		}
		return append(dst, u.frame...)
	}
	last := len(u.Events) - 1
	for _, ev := range u.Events[:last] {
		dst = append(dst, ev.frameWithoutID()...)
	}
	ev := u.Events[last]
	if ev.ID == u.ID {
		return append(dst, ev.frame...)
	}
	// later changes of the transaction are hidden from this subscriber:
	// the closing frame must still point at the end of the transaction
	var idBuf [20]byte
	f, err := sse.AppendMessage(dst, strconv.AppendInt(idBuf[:0], u.ID, 10), EventChange, ev.Data)
	if err != nil {
		panic(err)
	}
	return f
}

func checkpointData(id int64) []byte {
	return append(strconv.AppendInt([]byte(`{"id":`), id, 10), '}')
}

// SSE event names.
const (
	EventChange     = "change"
	EventCheckpoint = "checkpoint"
	EventReady      = "ready"
	EventReset      = "reset"
	EventSnapshot   = "snapshot"
	// EventConnected opens a multiplexed connection: {"conn":"<id>"}.
	EventConnected = "connected"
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
	ev := &Event{ID: c.ID, Table: c.Table, Op: op, TS: c.TS, Tx: c.Tx}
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
		if buf, err = appendJSONValue(buf, v); err != nil {
			return nil, err
		}
	}
	return append(buf, '}'), nil
}

// encode builds the JSON payload and the SSE frame once; every subscriber
// with the same view writes these exact bytes.
func (ev *Event) encode() {
	bp := encodeBufPool.Get().(*[]byte)
	d := slices.Grow((*bp)[:0], 96+len(ev.Table)+len(ev.Record)+len(ev.OldRecord))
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
	d = append(d, `,"tx":`...)
	d = strconv.AppendInt(d, ev.Tx, 10)
	d = append(d, '}')
	ev.frame = mustFrame(ev.ID, EventChange, d)
	ev.Data = frameData(ev.frame, d)
	if cap(d) <= maxEncodeBufRetain {
		*bp = d
		encodeBufPool.Put(bp)
	}
}

// encodeBufPool recycles the buffers payloads are built in before they are
// copied into their frame.
var encodeBufPool = sync.Pool{New: func() any { return new([]byte) }}

const maxEncodeBufRetain = 64 << 10

// frameData returns the payload d as a part of its frame, which ends in
// "data: <d>\n\n", so that an event holds its payload once.
func frameData(frame, d []byte) []byte {
	end := len(frame) - len("\n\n")
	if start := end - len(d); start >= 0 && bytes.Equal(frame[start:end], d) {
		return frame[start:end:end]
	}
	return bytes.Clone(d) // a payload with line breaks is split over lines
}

func newCheckpoint(id int64) *TxUpdate {
	return &TxUpdate{ID: id, frame: mustFrame(id, EventCheckpoint, checkpointData(id))}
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

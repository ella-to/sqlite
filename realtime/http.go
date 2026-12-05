package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"ella.to/sse"
)

// ParseQuery parses the subscription request of an SSE URL. The syntax
// follows PostgREST / Supabase filters:
//
//	table=messages                     subscribe to a table (repeatable)
//	table=messages:insert,delete       ... only to some operations
//	messages.room_id=eq.42             filter: <table>.<column>=<op>.<value>
//	messages.score=gte.10              ops: eq neq lt lte gt gte in is
//	messages.status=in.(open,closed)   in-list
//	messages.deleted_at=is.null        is.null / is.notnull / is.true / is.false
//	since=1234                         resume after change 1234
//	snapshot=1                         cache mode: start with every visible
//	                                   row (snapshot events), see Handler
//
// The Last-Event-ID header, sent by browsers when they reconnect, takes
// precedence over since (see Handler). access_token is ignored here.
func ParseQuery(q url.Values) (Request, error) {
	req := Request{Since: -1}
	index := map[string]int{}

	for _, spec := range q["table"] {
		name, opsText, _ := strings.Cut(spec, ":")
		ops, err := ParseOps(opsText)
		if err != nil {
			return req, err
		}
		if _, dup := index[name]; dup {
			return req, fmt.Errorf("%w: table %q requested twice", ErrInvalid, name)
		}
		if err := validTableName(name); err != nil {
			return req, err
		}
		index[name] = len(req.Tables)
		req.Tables = append(req.Tables, TableRequest{Table: name, Ops: ops})
	}
	if len(req.Tables) == 0 {
		return req, fmt.Errorf("%w: missing table parameter", ErrInvalid)
	}

	switch strings.ToLower(q.Get("snapshot")) {
	case "", "0", "false":
	case "1", "true":
		req.Snapshot = true
	default:
		return req, fmt.Errorf("%w: snapshot must be 1 or 0", ErrInvalid)
	}

	if s := q.Get("since"); s != "" {
		since, err := strconv.ParseInt(s, 10, 64)
		if err != nil || since < 0 {
			return req, fmt.Errorf("%w: since must be a non-negative integer", ErrInvalid)
		}
		req.Since = since
	}

	for key, values := range q {
		table, column, ok := strings.Cut(key, ".")
		if !ok {
			continue
		}
		i, known := index[table]
		if !known {
			return req, fmt.Errorf("%w: filter %q on a table that is not subscribed", ErrInvalid, key)
		}
		for _, v := range values {
			cond, err := ParseFilter(column, v)
			if err != nil {
				return req, err
			}
			req.Tables[i].Where = append(req.Tables[i].Where, cond)
		}
	}
	return req, nil
}

// ParseFilter parses one "<op>.<value>" filter on column.
func ParseFilter(column, expr string) (Cond, error) {
	if column == "" {
		return Cond{}, fmt.Errorf("%w: empty filter column", ErrInvalid)
	}
	opText, value, ok := strings.Cut(expr, ".")
	if !ok {
		return Cond{}, fmt.Errorf("%w: filter %q must look like op.value", ErrInvalid, expr)
	}
	op, ok := cmpNames[strings.ToLower(opText)]
	if !ok {
		return Cond{}, fmt.Errorf("%w: unknown filter operator %q", ErrInvalid, opText)
	}
	c := Cond{Column: column, Op: op}
	switch op {
	case CmpIn:
		if !strings.HasPrefix(value, "(") || !strings.HasSuffix(value, ")") {
			return Cond{}, fmt.Errorf("%w: in filter must look like in.(a,b,c)", ErrInvalid)
		}
		inner := value[1 : len(value)-1]
		if inner == "" {
			return Cond{}, fmt.Errorf("%w: empty in list", ErrInvalid)
		}
		for v := range strings.SplitSeq(inner, ",") {
			c.Values = append(c.Values, strings.TrimSpace(v))
		}
	case CmpIs:
		switch strings.ToLower(value) {
		case "null":
		case "notnull":
			c.Negate = true
		case "true":
			c.Value = true
		case "false":
			c.Value = false
		default:
			return Cond{}, fmt.Errorf("%w: is filter takes null, notnull, true or false", ErrInvalid)
		}
	default:
		c.Value = value
	}
	return c, nil
}

// HandlerOption configures Handler.
type HandlerOption func(*handlerConfig)

type handlerConfig struct {
	ping         time.Duration
	writeTimeout time.Duration
	maxBatch     int
	onConnect    func(r *http.Request, p *Principal, req *Request) error
}

// WithPing sets the keep-alive interval of idle streams. Default 15s.
func WithPing(d time.Duration) HandlerOption {
	return func(c *handlerConfig) { c.ping = d }
}

// WithWriteTimeout bounds every write to a client. A client that does not
// read is disconnected instead of holding resources. Default 10s.
func WithWriteTimeout(d time.Duration) HandlerOption {
	return func(c *handlerConfig) { c.writeTimeout = d }
}

// WithMaxBatch sets how many events are written before each flush.
// Default 128.
func WithMaxBatch(n int) HandlerOption {
	return func(c *handlerConfig) {
		if n > 0 {
			c.maxBatch = n
		}
	}
}

// WithOnConnect runs fn after authentication and request parsing, before the
// subscription is created. It may adjust the request (e.g. force a tenant
// filter) or reject it by returning an error (ErrForbidden maps to 403).
func WithOnConnect(fn func(r *http.Request, p *Principal, req *Request) error) HandlerOption {
	return func(c *handlerConfig) { c.onConnect = fn }
}

// Handler returns the SSE endpoint. Every request is authenticated with
// auth, parsed with ParseQuery and turned into a subscription.
//
// The stream carries these events:
//
//	snapshot    {"seq","table","key","rows"}  cache mode only, before ready:
//	            the visible rows, in chunks; seq 0 starts a new snapshot
//	ready       {"start":N,"snapshot":bool}  subscription is live; in cache
//	            mode it carries id: <snapshot cursor> and completes the
//	            snapshot (replace the cache with it)
//	change      {"id","table","type","record","old_record","ts","tx"}
//	            the changes of one transaction come back to back and only
//	            the last frame carries an SSE id: apply them together when
//	            it arrives
//	checkpoint  {"id":N}               advances Last-Event-ID only
//	reset       {"since","pruned_upto","head"}
//	            the resume cursor is too old: reload state (Snapshot) and
//	            reconnect with the new cursor. The stream ends after it.
//
// In cache mode (snapshot=1) a client without a resume cursor first gets
// the snapshot; one reconnecting with Last-Event-ID resumes instead, and if
// its cursor has been pruned it gets a fresh snapshot rather than a reset.
//
// When the principal has an "exp" claim (JWT), the stream ends when it
// expires; the client must reconnect with a fresh token.
func (e *Engine) Handler(auth Authenticator, opts ...HandlerOption) http.Handler {
	cfg := handlerConfig{ping: 15 * time.Second, writeTimeout: 10 * time.Second, maxBatch: 128}
	for _, opt := range opts {
		opt(&cfg)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.serveSSE(w, r, auth, &cfg)
	})
}

func (e *Engine) serveSSE(w http.ResponseWriter, r *http.Request, auth Authenticator, cfg *handlerConfig) {
	switch {
	case r.Method == http.MethodPost:
		e.serveControl(w, r, auth, cfg)
		return
	case r.Method != http.MethodGet:
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	case isTrue(r.URL.Query().Get("connect")):
		e.serveConnection(w, r, auth, cfg)
		return
	}
	if auth == nil {
		http.Error(w, "no authenticator configured", http.StatusInternalServerError)
		return
	}
	principal, err := auth.Authenticate(r)
	if err != nil {
		writeError(w, err)
		return
	}
	if principal == nil {
		writeError(w, ErrUnauthorized)
		return
	}

	req, err := ParseQuery(r.URL.Query())
	if err != nil {
		writeError(w, err)
		return
	}
	if id := r.Header.Get("Last-Event-ID"); id != "" {
		since, err := strconv.ParseInt(id, 10, 64)
		if err != nil || since < 0 {
			writeError(w, fmt.Errorf("%w: bad Last-Event-ID", ErrInvalid))
			return
		}
		req.Since = since
	}
	cacheMode := req.Snapshot
	if req.Since >= 0 {
		req.Snapshot = false // resuming: the client already has its rows
	}
	if cfg.onConnect != nil {
		if err := cfg.onConnect(r, principal, &req); err != nil {
			writeError(w, err)
			return
		}
	}

	ctx := r.Context()
	// a stream must not outlive the credentials it was opened with: end it
	// when the token expires, the client reconnects with a fresh one
	if exp, ok := numericClaim(principal.Claims, "exp"); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.Unix(exp, 0))
		defer cancel()
	}

	connected, disconnected := e.lifecycle()
	if connected != nil {
		if _, err := e.run(ctx, principal, connected); err != nil {
			writeError(w, lifecycleErr(err))
			return
		}
	}
	if disconnected != nil {
		defer func() {
			// the request context is already cancelled here
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if _, err := e.run(dctx, principal, disconnected); err != nil {
				e.log.Error("realtime: client disconnected hook failed", "principal", principal.ID, "error", err)
			}
		}()
	}

	sub, subErr := e.Subscribe(ctx, principal, req)
	var gone *HistoryGoneError
	if errors.As(subErr, &gone) && cacheMode {
		// the cache is too old to catch up: send a fresh snapshot instead
		req.Since, req.Snapshot = -1, true
		gone = nil
		sub, subErr = e.Subscribe(ctx, principal, req)
	}
	if subErr != nil && !errors.As(subErr, &gone) {
		writeError(w, subErr)
		return
	}

	pusher, err := sse.CreateHttpPusher(w,
		sse.WithHttpPusherPingDuration(cfg.ping),
		sse.WithHttpPusherWriteTimeout(cfg.writeTimeout),
	)
	if err != nil {
		if sub != nil {
			sub.Close()
		}
		if !errors.Is(err, http.ErrNotSupported) {
			return
		}
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}
	defer pusher.Close()

	if gone != nil {
		data := fmt.Appendf(nil, `{"since":%d,"pruned_upto":%d,"head":%d}`, gone.Since, gone.PrunedUpTo, gone.Head)
		_ = pusher.PushBytes(nil, EventReset, data)
		return
	}
	defer sub.Close()

	if snap := sub.Snapshot(); snap != nil {
		if err := writeSnapshot(pusher, snap); err != nil {
			return
		}
		ready := fmt.Appendf(nil, `{"start":%d,"snapshot":true}`, sub.Start())
		if err := pusher.PushBytes(strconv.AppendInt(nil, snap.Cursor, 10), EventReady, ready); err != nil {
			return
		}
	} else if err := pusher.PushBytes(nil, EventReady, fmt.Appendf(nil, `{"start":%d,"snapshot":false}`, sub.Start())); err != nil {
		return
	}

	batch := make([]*TxUpdate, 0, cfg.maxBatch)
	var buf []byte
	for {
		batch, err = sub.NextBatch(ctx, batch[:0], cfg.maxBatch)
		if err != nil {
			// client gone, engine closed or slow consumer: in every case the
			// client reconnects with Last-Event-ID and resumes from the log
			return
		}
		buf = buf[:0]
		for _, u := range batch {
			buf = u.AppendFrames(buf)
		}
		if err := pusher.WriteEncoded(buf); err != nil {
			return
		}
		if err := pusher.Flush(); err != nil {
			return
		}
		if cap(buf) > 1<<20 {
			buf = nil // do not pin a burst's buffer forever
		}
	}
}

// snapshotChunk bounds the rows per snapshot frame, keeping frames well
// below client message size limits.
const snapshotChunk = 500

func writeSnapshot(pusher *sse.HttpPusher, snap *Snapshot) error {
	seq := 0
	for _, t := range snap.Tables {
		key, _ := json.Marshal(t.Key)
		for start := 0; start == 0 || start < len(t.Rows); start += snapshotChunk {
			rows := t.Rows[start:min(start+snapshotChunk, len(t.Rows))]
			if err := pusher.WriteBytes(nil, EventSnapshot, snapshotData(seq, t.Table, key, rows)); err != nil {
				return err
			}
			seq++
		}
	}
	return pusher.Flush()
}

func lifecycleErr(err error) error {
	if errors.Is(err, ErrRejected) {
		return fmt.Errorf("%w: %v", ErrForbidden, err)
	}
	return err
}

func isTrue(s string) bool { return s == "1" || strings.EqualFold(s, "true") }

// authenticate resolves the principal of a request, or writes the error.
func authenticate(w http.ResponseWriter, r *http.Request, auth Authenticator) *Principal {
	if auth == nil {
		http.Error(w, "no authenticator configured", http.StatusInternalServerError)
		return nil
	}
	p, err := auth.Authenticate(r)
	if err == nil && p == nil {
		err = ErrUnauthorized
	}
	if err != nil {
		writeError(w, err)
		return nil
	}
	return p
}

// maxControlBody bounds a subscription control request.
const maxControlBody = 1 << 20

// serveConnection serves a multiplexed stream: GET ...?connect=1, with the
// initial subscriptions, if any, as a JSON list in subs=.
func (e *Engine) serveConnection(w http.ResponseWriter, r *http.Request, auth Authenticator, cfg *handlerConfig) {
	principal := authenticate(w, r, auth)
	if principal == nil {
		return
	}
	var specs []SubscriptionSpec
	if raw := r.URL.Query().Get("subs"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &specs); err != nil {
			writeError(w, fmt.Errorf("%w: subs must be a JSON list of subscriptions: %v", ErrInvalid, err))
			return
		}
	}

	ctx := r.Context()
	if exp, ok := numericClaim(principal.Claims, "exp"); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.Unix(exp, 0))
		defer cancel()
	}

	connected, disconnected := e.lifecycle()
	if connected != nil {
		if _, err := e.run(ctx, principal, connected); err != nil {
			writeError(w, lifecycleErr(err))
			return
		}
	}
	if disconnected != nil {
		defer func() {
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if _, err := e.run(dctx, principal, disconnected); err != nil {
				e.log.Error("realtime: client disconnected hook failed", "principal", principal.ID, "error", err)
			}
		}()
	}

	c := e.openConnection(principal)
	defer c.close()
	views, err := e.buildViews(ctx, r, c, specs, cfg)
	if err != nil {
		writeError(w, err)
		return
	}
	if err := c.add(views); err != nil {
		closeViews(views)
		writeError(w, err)
		return
	}

	pusher, err := sse.CreateHttpPusher(w,
		sse.WithHttpPusherPingDuration(cfg.ping),
		sse.WithHttpPusherWriteTimeout(cfg.writeTimeout),
	)
	if err != nil {
		if errors.Is(err, http.ErrNotSupported) {
			http.Error(w, "streaming not supported", http.StatusInternalServerError)
		}
		return
	}
	defer pusher.Close()

	hello := appendJSONString([]byte(`{"conn":`), c.id)
	hello = append(hello, '}')
	if err := pusher.PushBytes(nil, EventConnected, hello); err != nil {
		return
	}
	_ = c.serve(ctx, pusher, cfg.maxBatch)
}

// buildViews creates the subscribers of specs; on error none is left.
func (e *Engine) buildViews(ctx context.Context, r *http.Request, c *connection, specs []SubscriptionSpec, cfg *handlerConfig) ([]*connView, error) {
	var views []*connView
	seen := map[string]bool{}
	for _, spec := range specs {
		req, err := spec.Request()
		if err == nil && seen[spec.ID] {
			err = fmt.Errorf("%w: subscription %q given twice", ErrInvalid, spec.ID)
		}
		if err == nil && cfg.onConnect != nil {
			err = cfg.onConnect(r, c.principal, &req)
		}
		var v *connView
		if err == nil {
			v, err = c.newView(ctx, spec.ID, req)
		}
		if err != nil {
			closeViews(views)
			return nil, err
		}
		seen[spec.ID] = true
		views = append(views, v)
	}
	return views, nil
}

func closeViews(views []*connView) {
	for _, v := range views {
		if v.sub != nil {
			v.sub.Close()
		}
	}
}

// ControlRequest changes the subscriptions of a multiplexed connection:
// POST it as JSON to the realtime handler, authenticated as the principal
// that opened the connection.
type ControlRequest struct {
	Conn        string             `json:"conn"`
	Subscribe   []SubscriptionSpec `json:"subscribe,omitempty"`
	Unsubscribe []string           `json:"unsubscribe,omitempty"`
}

// ControlResponse lists the subscriptions a ControlRequest created.
type ControlResponse struct {
	Subscribed []SubscribedView `json:"subscribed"`
}

// SubscribedView describes one created subscription.
type SubscribedView struct {
	ID    string `json:"id"`
	Start int64  `json:"start"`
	// Reset is set when the subscription asked to resume from a pruned
	// cursor without cache mode: the stream announces it with a reset.
	Reset bool `json:"reset,omitempty"`
}

func (e *Engine) serveControl(w http.ResponseWriter, r *http.Request, auth Authenticator, cfg *handlerConfig) {
	principal := authenticate(w, r, auth)
	if principal == nil {
		return
	}
	var req ControlRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxControlBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid control request: "+err.Error())
		return
	}
	c, err := e.lookupConnection(req.Conn, principal)
	if err != nil {
		// 410, not 404: clients must tell "this stream is gone, the next
		// one will carry the subscription" apart from "no such table"
		writeJSONError(w, http.StatusGone, err.Error())
		return
	}
	views, err := e.buildViews(r.Context(), r, c, req.Subscribe, cfg)
	if err == nil {
		if err = c.add(views); err != nil {
			closeViews(views)
		}
	}
	if err != nil {
		code := StatusCode(err)
		msg := err.Error()
		if code == http.StatusInternalServerError {
			msg = "internal error"
		}
		writeJSONError(w, code, msg)
		return
	}
	c.remove(req.Unsubscribe)

	resp := ControlResponse{Subscribed: []SubscribedView{}}
	for _, v := range views {
		sv := SubscribedView{ID: v.id, Reset: v.gone != nil}
		if v.sub != nil {
			sv.Start = v.sub.Start()
		}
		resp.Subscribed = append(resp.Subscribed, sv)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// StatusCode maps an error of this package to an HTTP status code.
func StatusCode(err error) int {
	switch {
	case errors.Is(err, ErrUnauthorized):
		return http.StatusUnauthorized
	case errors.Is(err, ErrForbidden):
		return http.StatusForbidden
	case errors.Is(err, ErrUnknownTable):
		return http.StatusNotFound
	case errors.Is(err, ErrUnknownConnection):
		return http.StatusGone
	case errors.Is(err, ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, ErrSnapshotTooLarge):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, ErrHistoryGone):
		return http.StatusGone
	case errors.Is(err, ErrClosed), errors.Is(err, ErrTooManySubscribers):
		return http.StatusServiceUnavailable
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusRequestTimeout
	}
	return http.StatusInternalServerError
}

func writeError(w http.ResponseWriter, err error) {
	code := StatusCode(err)
	msg := err.Error()
	if code == http.StatusInternalServerError {
		msg = "internal error"
	}
	if code == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", `Bearer realm="realtime"`)
	}
	http.Error(w, msg, code)
}

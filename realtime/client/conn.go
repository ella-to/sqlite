package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"ella.to/sse"
)

// ErrUnsubscribed ends a Cache whose subscription was removed.
var ErrUnsubscribed = errors.New("client: unsubscribed")

var subIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Conn is one multiplexed SSE stream carrying any number of
// subscriptions, each kept in its own Cache. A client that watches many
// tables or filters needs a single HTTP connection instead of one per
// subscription, and the server keeps one stream per client.
//
//	conn, _ := client.Connect(ctx, "http://host/realtime", client.WithToken(tok), client.WithCallURL("http://host/call"))
//	cards, _ := conn.Open(ctx, "cards", client.NewQuery().Table("cards"))
//	room, _ := conn.Open(ctx, "room", client.NewQuery().Table("messages").Where("messages", "room_id", "eq", 7))
//	room.Close() // unsubscribes; the stream stays open for cards
//
// A transaction that touches several subscriptions is applied to all their
// caches at once: the caches of a Conn share one lock. After a reconnect
// every subscription resumes from its own cursor.
type Conn struct {
	endpoint string
	cfg      config
	recv     *sse.HttpReceiver
	mu       *sync.RWMutex // shared by the caches

	viewsMu sync.Mutex
	views   map[string]*Cache
	id      string        // current server side connection id
	idCh    chan struct{} // closed and replaced when id changes

	done chan struct{}
	err  error
}

// Connect opens a multiplexed connection and returns once the server has
// accepted it. Add subscriptions with Open. ctx bounds the connection's
// lifetime.
func Connect(ctx context.Context, endpoint string, opts ...Option) (*Conn, error) {
	c := &Conn{
		endpoint: endpoint,
		cfg:      config{retries: 10, retryDelay: 1e9, httpClient: http.DefaultClient},
		mu:       &sync.RWMutex{},
		views:    map[string]*Cache{},
		idCh:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	for _, opt := range opts {
		opt(&c.cfg)
	}
	recv, err := sse.CreateHttpReceiver(endpoint,
		sse.WithHttpReceiverClient(c.cfg.httpClient),
		sse.WithHttpReceiverRetry(c.cfg.retries, c.cfg.retryDelay),
		sse.WithHttpReceiverContext(ctx),
		// every (re)connect declares the current subscriptions with
		// their cursors, so they resume where they were
		sse.WithHttpReceiverRequest(func(req *http.Request) {
			req.URL.RawQuery = c.query()
			if c.cfg.token != nil {
				if t := c.cfg.token(); t != "" {
					req.Header.Set("Authorization", "Bearer "+t)
				}
			}
		}),
	)
	if err != nil {
		return nil, err
	}
	c.recv = recv
	go c.run()

	select {
	case <-c.connected():
		return c, nil
	case <-c.done:
		return nil, c.err
	case <-ctx.Done():
		c.Close()
		return nil, ctx.Err()
	}
}

// connected returns a channel closed once a server connection id is known.
func (c *Conn) connected() <-chan struct{} {
	c.viewsMu.Lock()
	defer c.viewsMu.Unlock()
	if c.id != "" {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return c.idCh
}

// ID returns the server side id of the current connection; it changes
// after a reconnect.
func (c *Conn) ID() string {
	c.viewsMu.Lock()
	defer c.viewsMu.Unlock()
	return c.id
}

// Open subscribes to q under the name id and returns its cache once the
// initial snapshot is in. The name must be unique on the connection
// (letters, digits, "-" and "_"); callbacks given in opts apply to this
// cache only.
func (c *Conn) Open(ctx context.Context, id string, q *Query, opts ...Option) (*Cache, error) {
	if !subIDRe.MatchString(id) {
		return nil, fmt.Errorf("client: subscription id %q must match %s", id, subIDRe)
	}
	if q == nil || len(q.v["table"]) == 0 {
		return nil, errors.New("client: a subscription needs at least one table")
	}
	cache := &Cache{
		conn:    c,
		view:    id,
		spec:    q.spec(id),
		cfg:     c.cfg,
		mu:      c.mu,
		tables:  map[string]*tableCache{},
		changed: make(chan struct{}),
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
	}
	for _, opt := range opts {
		opt(&cache.cfg)
	}

	c.viewsMu.Lock()
	if _, dup := c.views[id]; dup {
		c.viewsMu.Unlock()
		return nil, fmt.Errorf("client: subscription %q already open", id)
	}
	c.views[id] = cache
	c.viewsMu.Unlock()

	if err := c.control(ctx, controlRequest{Subscribe: []subscriptionSpec{cache.subscriptionSpec()}}); err != nil {
		var ce *CallError
		if !errors.As(err, &ce) || ce.Status != http.StatusGone {
			c.forget(cache)
			return nil, err
		}
		// the connection is being replaced: the reconnect declares this
		// subscription itself
	}
	select {
	case <-cache.ready:
		return cache, nil
	case <-cache.done:
		c.forget(cache)
		return nil, cache.Err()
	case <-ctx.Done():
		c.Unsubscribe(context.Background(), id)
		return nil, ctx.Err()
	}
}

// Unsubscribe removes a subscription; its cache ends with ErrUnsubscribed.
func (c *Conn) Unsubscribe(ctx context.Context, id string) error {
	c.viewsMu.Lock()
	cache := c.views[id]
	delete(c.views, id)
	c.viewsMu.Unlock()
	if cache == nil {
		return nil
	}
	cache.finish(ErrUnsubscribed)
	err := c.control(ctx, controlRequest{Unsubscribe: []string{id}})
	var ce *CallError
	if errors.As(err, &ce) && ce.Status == http.StatusGone {
		return nil // the connection is gone, and with it the subscription
	}
	if errors.Is(err, ErrClosed) {
		return nil
	}
	return err
}

func (c *Conn) forget(cache *Cache) {
	c.viewsMu.Lock()
	if c.views[cache.view] == cache {
		delete(c.views, cache.view)
	}
	c.viewsMu.Unlock()
}

// Call runs a reducer and waits until every cache of the connection
// reflects its transaction.
func (c *Conn) Call(ctx context.Context, reducer string, args any) (TxResult, error) {
	if c.cfg.callURL == "" {
		return TxResult{}, errors.New("client: no call URL configured (WithCallURL)")
	}
	res, err := call(ctx, c.cfg, c.cfg.callURL+"/"+reducer, args)
	if err != nil {
		return res, err
	}
	c.viewsMu.Lock()
	caches := make([]*Cache, 0, len(c.views))
	for _, v := range c.views {
		caches = append(caches, v)
	}
	c.viewsMu.Unlock()
	for _, cache := range caches {
		if err := cache.WaitFor(ctx, res.ID); err != nil && !errors.Is(err, ErrUnsubscribed) {
			return res, err
		}
	}
	return res, nil
}

// Done is closed when the connection ends; Err tells why.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err returns why the connection ended, or nil while it is live.
func (c *Conn) Err() error {
	select {
	case <-c.done:
		return c.err
	default:
		return nil
	}
}

// Close ends the connection and every cache on it.
func (c *Conn) Close() error {
	err := c.recv.Close()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// ErrClosed is returned for operations on a closed connection.
var ErrClosed = errors.New("client: connection closed")

// query builds the stream URL query: every subscription, resuming from its
// cursor once it has one.
func (c *Conn) query() string {
	c.viewsMu.Lock()
	specs := make([]subscriptionSpec, 0, len(c.views))
	for _, v := range c.views {
		specs = append(specs, v.subscriptionSpec())
	}
	c.viewsMu.Unlock()
	q := url.Values{"connect": {"1"}}
	if len(specs) > 0 {
		b, _ := json.Marshal(specs)
		q.Set("subs", string(b))
	}
	return q.Encode()
}

type routed struct {
	cache *Cache
	ev    *Event
}

func (c *Conn) run() {
	var (
		msg     sse.Message
		pending []routed                              // frames of the unit in flight
		snaps   = map[*Cache]map[string]*tableCache{} // snapshots being received
	)
	for {
		if err := c.recv.ReceiveInto(&msg); err != nil {
			c.end(err)
			return
		}
		if msg.Event == "connected" {
			var hello struct {
				Conn string `json:"conn"`
			}
			_ = json.Unmarshal([]byte(msg.Data), &hello)
			// a new server side connection: anything partial is resent
			pending, snaps = nil, map[*Cache]map[string]*tableCache{}
			c.setID(hello.Conn)
			continue
		}
		view, kind, ok := strings.Cut(msg.Event, ":")
		if !ok {
			continue
		}
		c.viewsMu.Lock()
		cache := c.views[view]
		c.viewsMu.Unlock()
		if cache == nil {
			continue // removed meanwhile
		}
		ev := &Event{Kind: kind}
		if msg.Data != "" {
			if err := json.Unmarshal([]byte(msg.Data), ev); err != nil {
				continue
			}
		}

		switch kind {
		case "snapshot":
			snap := snaps[cache]
			if ev.Seq == 0 || snap == nil {
				snap = map[string]*tableCache{}
				snaps[cache] = snap
			}
			tc := snap[ev.Table]
			if tc == nil {
				tc = &tableCache{key: ev.Key, rows: map[string]json.RawMessage{}}
				snap[ev.Table] = tc
			}
			for _, row := range ev.Rows {
				tc.rows[rowKey(row, tc.key)] = row
			}
		case "change", "checkpoint":
			// a subscription id can be reused right after unsubscribing:
			// until the new subscription's snapshot is in, frames for the id
			// are leftovers of the old one
			if isClosed(cache.ready) {
				pending = append(pending, routed{cache, ev})
			}
		case "ready":
			pending = append(pending, routed{cache, ev})
		case "unsubscribed":
			// we asked for it and already forgot the subscription; the id may
			// even belong to a new subscription by now
		case "reset":
			// cache subscriptions always ask for a snapshot, so this only
			// happens if the server lost track: start over
			go c.resubscribe(cache)
		}

		if msg.Id == "" {
			continue
		}
		id, err := strconv.ParseInt(msg.Id, 10, 64)
		if err != nil {
			continue
		}
		c.applyUnit(pending, snaps, id)
		pending = pending[:0]
	}
}

// applyUnit applies one unit (everything up to a frame with an id) to all
// the caches it touches under the shared lock, then runs their callbacks.
func (c *Conn) applyUnit(unit []routed, snaps map[*Cache]map[string]*tableCache, cursor int64) {
	type result struct {
		cache  *Cache
		events []*Event
		snap   bool
	}
	var order []*result
	byCache := map[*Cache]*result{}
	for _, r := range unit {
		res := byCache[r.cache]
		if res == nil {
			res = &result{cache: r.cache}
			byCache[r.cache] = res
			order = append(order, res)
		}
		switch {
		case r.ev.Kind == "ready" && r.ev.Snapshot:
			res.snap = true
		case r.ev.Kind == "change":
			res.events = append(res.events, r.ev)
		}
	}

	cbs := make([][]callback, len(order))
	cursors := make([]int64, len(order))
	c.mu.Lock()
	for i, res := range order {
		if res.snap {
			res.cache.resync = false
			cbs[i] = res.cache.replaceLocked(snaps[res.cache], cursor)
			cursors[i] = cursor
			delete(snaps, res.cache)
			continue
		}
		cbs[i], cursors[i] = res.cache.applyLocked(res.events, cursor)
	}
	c.mu.Unlock()

	for i, res := range order {
		res.cache.runCallbacks(cbs[i], cursors[i])
		if res.snap {
			res.cache.readyOnce.Do(func() { close(res.cache.ready) })
		}
	}
}

// resubscribe asks for a fresh snapshot of a subscription.
func (c *Conn) resubscribe(cache *Cache) {
	cache.mu.Lock()
	cache.cursor, cache.tables, cache.resync = 0, map[string]*tableCache{}, true
	cache.mu.Unlock()
	_ = c.control(context.Background(), controlRequest{Subscribe: []subscriptionSpec{cache.subscriptionSpec()}})
}

func (c *Conn) setID(id string) {
	c.viewsMu.Lock()
	c.id = id
	close(c.idCh)
	c.idCh = make(chan struct{})
	c.viewsMu.Unlock()
}

func (c *Conn) end(err error) {
	c.err = err
	c.viewsMu.Lock()
	views := make([]*Cache, 0, len(c.views))
	for _, v := range c.views {
		views = append(views, v)
	}
	c.viewsMu.Unlock()
	for _, v := range views {
		v.finish(err)
	}
	close(c.done)
}

type controlRequest struct {
	Conn        string             `json:"conn"`
	Subscribe   []subscriptionSpec `json:"subscribe,omitempty"`
	Unsubscribe []string           `json:"unsubscribe,omitempty"`
}

// control posts a subscription change for the current connection.
func (c *Conn) control(ctx context.Context, req controlRequest) error {
	select {
	case <-c.done:
		return ErrClosed
	default:
	}
	req.Conn = c.ID()
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	hreq.Header.Set("Content-Type", "application/json")
	if c.cfg.token != nil {
		if t := c.cfg.token(); t != "" {
			hreq.Header.Set("Authorization", "Bearer "+t)
		}
	}
	resp, err := c.cfg.httpClient.Do(hreq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(data, &e) != nil || e.Error == "" {
			e.Error = strings.TrimSpace(string(data))
		}
		return &CallError{Status: resp.StatusCode, Message: e.Error}
	}
	return nil
}

// subscriptionSpec mirrors realtime.SubscriptionSpec.
type subscriptionSpec struct {
	ID       string      `json:"id"`
	Tables   []tableSpec `json:"tables"`
	Snapshot bool        `json:"snapshot,omitempty"`
	Since    *int64      `json:"since,omitempty"`
}

type tableSpec struct {
	Table string              `json:"table"`
	Ops   []string            `json:"ops,omitempty"`
	Where map[string][]string `json:"where,omitempty"`
}

// subscriptionSpec describes the cache's subscription: always a snapshot,
// resuming from the cursor once the first one has been applied.
func (cache *Cache) subscriptionSpec() subscriptionSpec {
	spec := cache.spec
	spec.Snapshot = true
	cache.mu.RLock()
	cursor, resync := cache.cursor, cache.resync
	cache.mu.RUnlock()
	if isClosed(cache.ready) && !resync {
		spec.Since = &cursor
	}
	return spec
}

// spec converts the query into a subscription named id.
func (q *Query) spec(id string) subscriptionSpec {
	spec := subscriptionSpec{ID: id}
	for _, t := range q.v["table"] {
		name, ops, _ := strings.Cut(t, ":")
		ts := tableSpec{Table: name}
		if ops != "" {
			ts.Ops = strings.Split(ops, ",")
		}
		for key, vals := range q.v {
			if col, ok := strings.CutPrefix(key, name+"."); ok {
				if ts.Where == nil {
					ts.Where = map[string][]string{}
				}
				ts.Where[col] = append(ts.Where[col], vals...)
			}
		}
		spec.Tables = append(spec.Tables, ts)
	}
	return spec
}

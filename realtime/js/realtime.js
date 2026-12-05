// realtime.js: browser (and Node 18+) client for ella.to/sqlite/realtime.
//
// It keeps a local cache of the rows a subscription can see, applies each
// transaction atomically, calls reducers, and waits for the caller's own
// writes to arrive ("read your writes"). It streams with fetch instead of
// EventSource, so the token travels in the Authorization header, not in
// the URL.
//
// Two ways to subscribe:
//
// A dedicated stream per subscription, simplest for one cache:
//
//   import { connect } from '/realtime.js'
//
//   const db = await connect({
//     url: '/realtime',
//     callUrl: '/call',
//     token: () => localStorage.getItem('token'),
//     tables: ['cards', { table: 'messages', ops: ['insert'], where: { room_id: 'eq.7' } }],
//     onInsert: (table, row, db) => {},
//     onUpdate: (table, oldRow, newRow, db) => {},
//     onDelete: (table, row, db) => {},
//     onTx: (cursor, db) => render(db),
//   })
//   db.rows('cards')                       // ordered by primary key
//   db.get('cards', 42)                    // by primary key value(s)
//   await db.call('add_card', { title })   // resolves once the cache has it
//   db.close()
//
// One connection carrying many subscriptions, so a page (or every tab of an
// app) holds a single stream however much it watches:
//
//   import { openConnection } from '/realtime.js'
//
//   const conn = await openConnection({ url: '/realtime', callUrl: '/call', token })
//   const cards = await conn.subscribe('cards', { tables: ['cards'], onTx: render })
//   let room = await conn.subscribe('room', { tables: [{ table: 'messages', where: { room_id: 'eq.7' } }] })
//   room = await conn.subscribe('room', { tables: [{ table: 'messages', where: { room_id: 'eq.8' } }] }) // switch rooms
//   room.close()                           // unsubscribes; the stream stays open
//   await conn.call('add_card', { title })  // resolves once every subscription has it
//
// Callbacks receive the cache (Realtime or Subscription) as their last
// argument: they first run while the initial snapshot is applied, before
// connect() / subscribe() return.

export class CallError extends Error {
  constructor(status, message) {
    super(message)
    this.name = 'CallError'
    this.status = status
  }
}

export async function connect(options) {
  const db = new Realtime(options)
  await db.ready
  return db
}

export async function openConnection(options) {
  const conn = new Connection(options)
  await conn.ready
  return conn
}

const FATAL = new Set([400, 401, 403, 404, 405, 413])

// ---- the cache shared by both transports ------------------------------

class Cache {
  constructor(handlers, owner) {
    this.handlers = handlers
    this.owner = owner      // passed to callbacks as their last argument
    this.tables = new Map() // table -> { key: [...], rows: Map(keyString -> row) }
    this.cursor = null      // last complete transaction, null before the snapshot
    this.waiters = []       // { id, resolve, reject }
  }

  rows(table) {
    const t = this.tables.get(table)
    if (!t) return []
    return [...t.rows.entries()].sort((a, b) => compareKeys(a[0], b[0])).map(([, row]) => row)
  }

  get(table, ...key) {
    return this.tables.get(table)?.rows.get(JSON.stringify(key))
  }

  size(table) {
    return this.tables.get(table)?.rows.size ?? 0
  }

  waitFor(id) {
    if (this.cursor !== null && this.cursor >= id) return Promise.resolve()
    if (this.closedErr) return Promise.reject(this.closedErr)
    return new Promise((resolve, reject) => this.waiters.push({ id, resolve, reject }))
  }

  // apply changes the cache and returns the callbacks to run.
  apply(changes, cursor) {
    const cbs = []
    for (const ch of changes) {
      const t = this.tables.get(ch.table)
      if (!t) continue
      if (ch.type === 'DELETE') {
        const k = rowKey(ch.old_record, t.key)
        const old = t.rows.get(k)
        if (old !== undefined) {
          t.rows.delete(k)
          cbs.push(['onDelete', ch.table, old])
        }
        continue
      }
      const k = rowKey(ch.record, t.key)
      let old = t.rows.get(k)
      if (ch.type === 'UPDATE' && ch.old_record) {
        const ok = rowKey(ch.old_record, t.key)
        if (ok !== k) { // the primary key changed
          old = t.rows.get(ok)
          t.rows.delete(ok)
        }
      }
      t.rows.set(k, ch.record)
      if (old === undefined) cbs.push(['onInsert', ch.table, ch.record])
      else if (JSON.stringify(old) !== JSON.stringify(ch.record)) cbs.push(['onUpdate', ch.table, old, ch.record])
    }
    this.cursor = Math.max(this.cursor ?? 0, cursor)
    return cbs
  }

  replace(snap, cursor) {
    const cbs = []
    for (const [table, t] of snap) {
      const prev = this.tables.get(table)?.rows ?? new Map()
      for (const k of [...t.rows.keys()].sort(compareKeys)) {
        const row = t.rows.get(k)
        const old = prev.get(k)
        if (old === undefined) cbs.push(['onInsert', table, row])
        else if (JSON.stringify(old) !== JSON.stringify(row)) cbs.push(['onUpdate', table, old, row])
      }
      for (const [k, old] of prev) if (!t.rows.has(k)) cbs.push(['onDelete', table, old])
    }
    for (const [table, t] of this.tables) {
      if (!snap.has(table)) for (const old of t.rows.values()) cbs.push(['onDelete', table, old])
    }
    this.tables = snap
    this.cursor = cursor
    return cbs
  }

  // settle runs the callbacks of an applied unit, then resolves the waiters:
  // when call() returns, the callbacks of its transaction have run
  settle(cbs) {
    for (const [name, ...args] of cbs) this.emit(name, ...args)
    this.emit('onTx', this.cursor)
    this.waiters = this.waiters.filter((w) => {
      if (this.cursor < w.id) return true
      w.resolve()
      return false
    })
  }

  emit(name, ...args) {
    const fn = this.handlers[name]
    if (!fn) return
    try { fn(...args, this.owner) } catch (err) { console.error(`realtime: ${name} callback failed`, err) }
  }

  fail(err) {
    this.closedErr = err
    for (const w of this.waiters.splice(0)) w.reject(err)
  }
}

// ---- a dedicated stream -----------------------------------------------

export class Realtime {
  constructor({ url, callUrl, token, tables, onInsert, onUpdate, onDelete, onTx, onStatus, fetch: fetchFn } = {}) {
    if (!url) throw new Error('realtime: url is required')
    if (!tables || tables.length === 0) throw new Error('realtime: at least one table is required')
    this.url = url
    this.callUrl = callUrl ? callUrl.replace(/\/+$/, '') : null
    this.token = tokenFn(token)
    this.fetch = fetchFn || globalThis.fetch.bind(globalThis)
    this.query = buildQuery(tables)
    this.cache = new Cache({ onInsert, onUpdate, onDelete, onTx }, this)
    this.onStatus = onStatus
    this.closed = false
    this.abort = new AbortController()
    this.ready = new Promise((resolve, reject) => { this._ready = { resolve, reject } })
    this.ready.catch(() => {}) // surfaced through connect()
    this._run()
  }

  get cursor() { return this.cache.cursor }
  rows(table) { return this.cache.rows(table) }
  get(table, ...key) { return this.cache.get(table, ...key) }
  size(table) { return this.cache.size(table) }
  waitFor(id) { return this.closed ? Promise.reject(new Error('realtime: closed')) : this.cache.waitFor(id) }

  // call runs a reducer and, unless wait is false, resolves once the cache
  // reflects the transaction it made.
  async call(reducer, args = {}, { wait = true } = {}) {
    const res = await callReducer(this.fetch, this.callUrl, this.token, reducer, args)
    if (wait) await this.waitFor(res.id)
    return res
  }

  close() {
    this.closed = true
    this.abort.abort()
    this.cache.fail(new Error('realtime: closed'))
    this._ready.reject(new Error('realtime: closed'))
    this._status('closed')
  }

  async _run() {
    await stream({
      fetch: this.fetch,
      signal: this.abort.signal,
      isClosed: () => this.closed,
      request: () => {
        const headers = { Accept: 'text/event-stream' }
        const token = this.token()
        if (token) headers.Authorization = 'Bearer ' + token
        // resume from the last complete transaction: the server replays
        // what we missed, or sends a fresh snapshot if it cannot
        if (this.cache.cursor !== null) headers['Last-Event-ID'] = String(this.cache.cursor)
        return { url: `${this.url}?${this.query}`, headers }
      },
      onStatus: (s) => this._status(s),
      onFatal: (err) => this._fail(err),
      // per connection: partial transactions and snapshots never survive a
      // reconnect, the server restarts them from the last complete one
      newState: () => ({ pending: [], snap: null }),
      onFrame: (frame, state) => this._frame(frame, state),
    })
  }

  _frame({ id, event, data }, state) {
    const msg = data ? JSON.parse(data) : {}
    const cursor = id === null ? null : Number(id)
    switch (event) {
      case 'snapshot':
        state.snap = addSnapshotChunk(state.snap, msg)
        break
      case 'ready':
        state.pending = []
        if (msg.snapshot) {
          this.cache.settle(this.cache.replace(state.snap || new Map(), cursor))
          state.snap = null
        }
        this._status('live')
        this._ready.resolve(this)
        break
      case 'change':
        state.pending.push(msg)
        if (cursor !== null) {
          this.cache.settle(this.cache.apply(state.pending, cursor))
          state.pending = []
        }
        break
      case 'checkpoint':
        this.cache.settle(this.cache.apply([], cursor))
        break
      case 'reset':
        // only sent outside cache mode; start over with a snapshot
        this.cache.cursor = null
        break
    }
  }

  _status(status) {
    if (this.onStatus) try { this.onStatus(status, this) } catch (err) { console.error(err) }
  }

  _fail(err) {
    this.closed = true
    this.cache.fail(err)
    this._ready.reject(err)
    this._status('failed')
  }
}

// ---- one connection, many subscriptions -------------------------------

export class Subscription {
  constructor(conn, id, { tables, onInsert, onUpdate, onDelete, onTx } = {}) {
    if (!tables || tables.length === 0) throw new Error('realtime: a subscription needs at least one table')
    this.conn = conn
    this.id = id
    this.tables = tables
    this.cache = new Cache({ onInsert, onUpdate, onDelete, onTx }, this)
    this.closed = false
    this.resync = false
    this.ready = new Promise((resolve, reject) => { this._ready = { resolve, reject } })
    this.ready.catch(() => {})
  }

  get cursor() { return this.cache.cursor }
  rows(table) { return this.cache.rows(table) }
  get(table, ...key) { return this.cache.get(table, ...key) }
  size(table) { return this.cache.size(table) }
  waitFor(id) { return this.cache.waitFor(id) }

  // call runs a reducer and resolves once this subscription reflects it.
  async call(reducer, args = {}, { wait = true } = {}) {
    const res = await callReducer(this.conn.fetch, this.conn.callUrl, this.conn.token, reducer, args)
    if (wait) await this.waitFor(res.id)
    return res
  }

  // close unsubscribes; the connection stays open.
  close() { return this.conn.unsubscribe(this.id) }

  spec() {
    const spec = { id: this.id, tables: tableSpecs(this.tables), snapshot: true }
    // resume from the cursor once the first snapshot is in
    if (this.cache.cursor !== null && !this.resync) spec.since = this.cache.cursor
    return spec
  }

  _end(err) {
    this.closed = true
    this.cache.fail(err)
    this._ready.reject(err)
  }
}

const SUB_ID = /^[A-Za-z0-9_-]{1,64}$/

export class Connection {
  constructor({ url, callUrl, token, onStatus, fetch: fetchFn } = {}) {
    if (!url) throw new Error('realtime: url is required')
    this.url = url
    this.callUrl = callUrl ? callUrl.replace(/\/+$/, '') : null
    this.token = tokenFn(token)
    this.fetch = fetchFn || globalThis.fetch.bind(globalThis)
    this.onStatus = onStatus
    this.subs = new Map() // id -> Subscription
    this.id = null         // server side connection id, changes on reconnect
    this.closed = false
    this.abort = new AbortController()
    this.ready = new Promise((resolve, reject) => { this._ready = { resolve, reject } })
    this.ready.catch(() => {})
    this._run()
  }

  get subscriptions() { return [...this.subs.values()] }

  // subscribe adds (or replaces) the subscription id and resolves with it
  // once its snapshot is in the cache.
  async subscribe(id, options) {
    if (!SUB_ID.test(id)) throw new Error(`realtime: subscription id ${JSON.stringify(id)} must match ${SUB_ID}`)
    if (this.closed) throw new Error('realtime: closed')
    const sub = new Subscription(this, id, options)
    const old = this.subs.get(id)
    if (old) old._end(new Error('realtime: replaced'))
    this.subs.set(id, sub)
    try {
      await this._control({ subscribe: [sub.spec()] })
    } catch (err) {
      // 410: the stream is being replaced; the reconnect declares sub
      if (!(err instanceof CallError && err.status === 410)) {
        if (this.subs.get(id) === sub) this.subs.delete(id)
        sub._end(err)
        throw err
      }
    }
    await sub.ready
    return sub
  }

  async unsubscribe(id) {
    const sub = this.subs.get(id)
    if (!sub) return
    this.subs.delete(id)
    sub._end(new Error('realtime: unsubscribed'))
    try {
      await this._control({ unsubscribe: [id] })
    } catch (err) {
      if (!(err instanceof CallError && err.status === 410)) throw err
    }
  }

  // call runs a reducer and, unless wait is false, resolves once every
  // subscription reflects the transaction.
  async call(reducer, args = {}, { wait = true } = {}) {
    const res = await callReducer(this.fetch, this.callUrl, this.token, reducer, args)
    if (wait) await Promise.all(this.subscriptions.map((s) => s.waitFor(res.id)))
    return res
  }

  close() {
    this.closed = true
    this.abort.abort()
    for (const sub of this.subs.values()) sub._end(new Error('realtime: closed'))
    this._ready.reject(new Error('realtime: closed'))
    this._status('closed')
  }

  async _control(body) {
    const headers = { 'Content-Type': 'application/json' }
    const token = this.token()
    if (token) headers.Authorization = 'Bearer ' + token
    const res = await this.fetch(this.url, { method: 'POST', headers, body: JSON.stringify({ conn: this.id, ...body }) })
    const out = await res.json().catch(() => ({}))
    if (!res.ok) throw new CallError(res.status, out.error || res.statusText)
    return out
  }

  async _run() {
    await stream({
      fetch: this.fetch,
      signal: this.abort.signal,
      isClosed: () => this.closed,
      request: () => {
        const headers = { Accept: 'text/event-stream' }
        const token = this.token()
        if (token) headers.Authorization = 'Bearer ' + token
        // every (re)connect declares the subscriptions with their cursors
        const q = new URLSearchParams({ connect: '1' })
        if (this.subs.size) q.set('subs', JSON.stringify(this.subscriptions.map((s) => s.spec())))
        return { url: `${this.url}?${q}`, headers }
      },
      onStatus: (s) => this._status(s),
      onFatal: (err) => {
        this.closed = true
        for (const sub of this.subs.values()) sub._end(err)
        this._ready.reject(err)
        this._status('failed')
      },
      newState: () => ({ pending: [], snaps: new Map() }),
      onFrame: (frame, state) => this._frame(frame, state),
    })
  }

  _frame({ id, event, data }, state) {
    const msg = data ? JSON.parse(data) : {}
    if (event === 'connected') {
      this.id = msg.conn
      this._status('live')
      this._ready.resolve(this)
      return
    }
    const i = event.indexOf(':')
    if (i < 0) return
    const sub = this.subs.get(event.slice(0, i))
    const kind = event.slice(i + 1)
    if (sub) {
      switch (kind) {
        case 'snapshot':
          state.snaps.set(sub, addSnapshotChunk(state.snaps.get(sub), msg))
          break
        case 'change': case 'checkpoint':
          // an id can be reused right after unsubscribing (or replaced):
          // until the new subscription's snapshot is in, frames for the id
          // are leftovers of the old one
          if (sub.cache.cursor !== null) state.pending.push({ sub, kind, msg })
          break
        case 'ready':
          state.pending.push({ sub, kind, msg })
          break
        case 'unsubscribed':
          // we asked for it and already dropped the subscription; the id
          // may even belong to a new subscription by now
          break
        case 'reset':
          // caches always ask for snapshots; if the server lost track,
          // start this subscription over
          sub.resync = true
          sub.cache.cursor = null
          this._control({ subscribe: [sub.spec()] }).catch(() => {})
          break
      }
    }
    if (id === null) return
    // the end of a unit: apply it to every subscription it touches before
    // running any callback, so callbacks see all of them consistent
    const cursor = Number(id)
    const units = new Map()
    for (const { sub, kind, msg } of state.pending) {
      if (!units.has(sub)) units.set(sub, { changes: [], snap: false })
      const u = units.get(sub)
      if (kind === 'change') u.changes.push(msg)
      else if (kind === 'ready' && msg.snapshot) u.snap = true
    }
    state.pending = []
    const settled = []
    for (const [s, u] of units) {
      if (s.closed) continue
      if (u.snap) {
        s.resync = false
        settled.push([s, s.cache.replace(state.snaps.get(s) || new Map(), cursor), true])
        state.snaps.delete(s)
      } else {
        settled.push([s, s.cache.apply(u.changes, cursor), false])
      }
    }
    for (const [s, cbs, snap] of settled) {
      s.cache.settle(cbs)
      if (snap) s._ready.resolve(s)
    }
  }

  _status(status) {
    if (this.onStatus) try { this.onStatus(status, this) } catch (err) { console.error(err) }
  }
}

// ---- transport ----------------------------------------------------------

// stream keeps an SSE stream open, reconnecting with backoff, and hands
// each frame to onFrame with per-connection state.
async function stream({ fetch, signal, isClosed, request, onStatus, onFatal, newState, onFrame }) {
  let attempt = 0
  while (!isClosed()) {
    try {
      onStatus('connecting')
      const { url, headers } = request()
      const res = await fetch(url, { headers, signal })
      if (FATAL.has(res.status)) {
        const text = await res.text().catch(() => '')
        onFatal(new CallError(res.status, text.trim() || res.statusText))
        return
      }
      if (!res.ok || !res.body) throw new Error(`realtime: HTTP ${res.status}`)
      const reader = res.body.pipeThrough(new TextDecoderStream()).getReader()
      const state = newState()
      let buf = ''
      for (;;) {
        const { value, done } = await reader.read()
        if (done) break
        buf += value.replace(/\r\n?/g, '\n')
        let i
        while ((i = buf.indexOf('\n\n')) >= 0) {
          const frame = parseFrame(buf.slice(0, i))
          buf = buf.slice(i + 2)
          if (frame) {
            attempt = 0
            onFrame(frame, state)
          }
        }
      }
    } catch (err) {
      if (isClosed()) return
    }
    onStatus('reconnecting')
    await sleep(Math.min(30000, 200 * 2 ** attempt++) * (0.5 + Math.random() / 2))
  }
}

async function callReducer(fetch, callUrl, token, reducer, args) {
  if (!callUrl) throw new Error('realtime: callUrl is not configured')
  const headers = { 'Content-Type': 'application/json' }
  const t = token()
  if (t) headers.Authorization = 'Bearer ' + t
  const res = await fetch(`${callUrl}/${encodeURIComponent(reducer)}`, {
    method: 'POST',
    headers,
    body: JSON.stringify(args ?? null),
  })
  const body = await res.json().catch(() => ({}))
  if (!res.ok) throw new CallError(res.status, body.error || res.statusText)
  return body
}

function tokenFn(token) {
  return typeof token === 'function' ? token : () => token
}

function addSnapshotChunk(snap, msg) {
  if (msg.seq === 0 || !snap) snap = new Map()
  let t = snap.get(msg.table)
  if (!t) snap.set(msg.table, (t = { key: msg.key, rows: new Map() }))
  for (const row of msg.rows) t.rows.set(rowKey(row, t.key), row)
  return snap
}

function tableSpecs(tables) {
  return tables.map((t) => {
    const spec = typeof t === 'string' ? { table: t } : t
    const out = { table: spec.table }
    if (spec.ops?.length) out.ops = [...spec.ops]
    if (spec.where) {
      out.where = {}
      for (const [column, expr] of Object.entries(spec.where)) out.where[column] = [].concat(expr)
    }
    return out
  })
}

function buildQuery(tables) {
  const q = new URLSearchParams()
  q.set('snapshot', '1')
  for (const t of tables) {
    const spec = typeof t === 'string' ? { table: t } : t
    q.append('table', spec.ops?.length ? `${spec.table}:${spec.ops.join(',')}` : spec.table)
    for (const [column, expr] of Object.entries(spec.where ?? {})) {
      for (const e of [].concat(expr)) q.append(`${spec.table}.${column}`, e)
    }
  }
  return q.toString()
}

function parseFrame(text) {
  let id = null
  let event = 'message'
  const data = []
  for (const line of text.split('\n')) {
    if (line === '' || line.startsWith(':')) continue
    const i = line.indexOf(':')
    const field = i < 0 ? line : line.slice(0, i)
    let value = i < 0 ? '' : line.slice(i + 1)
    if (value.startsWith(' ')) value = value.slice(1)
    if (field === 'id') id = value
    else if (field === 'event') event = value
    else if (field === 'data') data.push(value)
  }
  if (event === 'message' && data.length === 0 && id === null) return null // ping
  return { id, event, data: data.join('\n') }
}

function rowKey(row, key) {
  return JSON.stringify(key.map((k) => row[k]))
}

function compareKeys(a, b) {
  const x = JSON.parse(a)
  const y = JSON.parse(b)
  for (let i = 0; i < Math.min(x.length, y.length); i++) {
    const p = x[i]
    const q = y[i]
    if (p === q) continue
    if (typeof p === 'number' && typeof q === 'number') return p - q
    if (typeof p === 'number') return -1
    if (typeof q === 'number') return 1
    return String(p) < String(q) ? -1 : 1
  }
  return x.length - y.length
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

// realtime.js: browser (and Node 18+) client for ella.to/sqlite/realtime.
//
// It keeps a local cache of the rows a subscription can see, applies each
// transaction atomically, calls reducers, and waits for the caller's own
// writes to arrive ("read your writes"). It streams with fetch instead of
// EventSource, so the token travels in the Authorization header, not in
// the URL.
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
//
// Callbacks receive the instance as their last argument: they first run
// while connect() is applying the initial snapshot, before it returns.
//   db.rows('cards')                       // ordered by primary key
//   db.get('cards', 42)                    // by primary key value(s)
//   await db.call('add_card', { title })   // resolves once the cache has it
//   db.close()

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

const FATAL = new Set([400, 401, 403, 404, 405, 413])

export class Realtime {
  constructor({ url, callUrl, token, tables, onInsert, onUpdate, onDelete, onTx, onStatus, fetch: fetchFn } = {}) {
    if (!url) throw new Error('realtime: url is required')
    if (!tables || tables.length === 0) throw new Error('realtime: at least one table is required')
    this.url = url
    this.callUrl = callUrl ? callUrl.replace(/\/+$/, '') : null
    this.token = typeof token === 'function' ? token : () => token
    this.handlers = { onInsert, onUpdate, onDelete, onTx, onStatus }
    this.fetch = fetchFn || globalThis.fetch.bind(globalThis)
    this.query = buildQuery(tables)

    this.tables = new Map() // table -> { key: [...], rows: Map(keyString -> row) }
    this.cursor = null      // last complete transaction, null before the snapshot
    this.waiters = []       // { id, resolve, reject }
    this.closed = false
    this.abort = new AbortController()
    this.ready = new Promise((resolve, reject) => { this._ready = { resolve, reject } })
    this.ready.catch(() => {}) // surfaced through connect()
    this._run()
  }

  // ---- reading the cache -------------------------------------------------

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

  // ---- reducers -------------------------------------------------------------

  // call runs a reducer and, unless wait is false, resolves once the cache
  // reflects the transaction it made.
  async call(reducer, args = {}, { wait = true } = {}) {
    if (!this.callUrl) throw new Error('realtime: callUrl is not configured')
    const headers = { 'Content-Type': 'application/json' }
    const token = this.token()
    if (token) headers.Authorization = 'Bearer ' + token
    const res = await this.fetch(`${this.callUrl}/${encodeURIComponent(reducer)}`, {
      method: 'POST',
      headers,
      body: JSON.stringify(args ?? null),
    })
    const body = await res.json().catch(() => ({}))
    if (!res.ok) throw new CallError(res.status, body.error || res.statusText)
    if (wait) await this.waitFor(body.id)
    return body
  }

  waitFor(id) {
    if (this.cursor !== null && this.cursor >= id) return Promise.resolve()
    if (this.closed) return Promise.reject(new Error('realtime: closed'))
    return new Promise((resolve, reject) => this.waiters.push({ id, resolve, reject }))
  }

  close() {
    this.closed = true
    this.abort.abort()
    for (const w of this.waiters.splice(0)) w.reject(new Error('realtime: closed'))
    this._ready.reject(new Error('realtime: closed'))
    this._status('closed')
  }

  // ---- streaming --------------------------------------------------------

  async _run() {
    let attempt = 0
    while (!this.closed) {
      try {
        const headers = { Accept: 'text/event-stream' }
        const token = this.token()
        if (token) headers.Authorization = 'Bearer ' + token
        // resume from the last complete transaction: the server replays
        // what we missed, or sends a fresh snapshot if it cannot
        if (this.cursor !== null) headers['Last-Event-ID'] = String(this.cursor)
        this._status('connecting')
        const res = await this.fetch(`${this.url}?${this.query}`, { headers, signal: this.abort.signal })
        if (FATAL.has(res.status)) {
          const text = await res.text().catch(() => '')
          const err = new CallError(res.status, text.trim() || res.statusText)
          this._fail(err)
          return
        }
        if (!res.ok || !res.body) throw new Error(`realtime: HTTP ${res.status}`)
        await this._read(res.body, () => { attempt = 0 })
      } catch (err) {
        if (this.closed) return
      }
      this._status('reconnecting')
      await sleep(Math.min(30000, 200 * 2 ** attempt++) * (0.5 + Math.random() / 2))
    }
  }

  async _read(body, onFrame) {
    const reader = body.pipeThrough(new TextDecoderStream()).getReader()
    let buf = ''
    // per connection: partial transactions and snapshots never survive a
    // reconnect, the server restarts them from the last complete one
    const state = { pending: [], snap: null }
    for (;;) {
      const { value, done } = await reader.read()
      if (done) return
      buf += value.replace(/\r\n?/g, '\n')
      let i
      while ((i = buf.indexOf('\n\n')) >= 0) {
        const frame = parseFrame(buf.slice(0, i))
        buf = buf.slice(i + 2)
        if (frame) {
          onFrame()
          this._frame(frame, state)
        }
      }
    }
  }

  _frame({ id, event, data }, state) {
    const msg = data ? JSON.parse(data) : {}
    const cursor = id === null ? null : Number(id)
    switch (event) {
      case 'snapshot': {
        if (msg.seq === 0 || !state.snap) state.snap = new Map()
        let t = state.snap.get(msg.table)
        if (!t) state.snap.set(msg.table, (t = { key: msg.key, rows: new Map() }))
        for (const row of msg.rows) t.rows.set(rowKey(row, t.key), row)
        break
      }
      case 'ready':
        state.pending = []
        if (msg.snapshot) {
          this._replace(state.snap || new Map(), cursor)
          state.snap = null
        }
        this._status('live')
        this._ready.resolve(this)
        break
      case 'change':
        state.pending.push(msg)
        if (cursor !== null) {
          this._apply(state.pending, cursor)
          state.pending = []
        }
        break
      case 'checkpoint':
        this._apply([], cursor)
        break
      case 'reset':
        // only sent outside cache mode; start over with a snapshot
        this.cursor = null
        break
    }
  }

  _apply(changes, cursor) {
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
    this._advance(Math.max(this.cursor ?? 0, cursor), cbs)
  }

  _replace(snap, cursor) {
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
    this._advance(cursor, cbs)
  }

  // the cache is consistent before any callback runs
  _advance(cursor, cbs) {
    this.cursor = cursor
    for (const [name, ...args] of cbs) this._call(name, ...args)
    this._call('onTx', cursor)
    this.waiters = this.waiters.filter((w) => {
      if (cursor < w.id) return true
      w.resolve()
      return false
    })
  }

  _call(name, ...args) {
    const fn = this.handlers[name]
    if (!fn) return
    try { fn(...args, this) } catch (err) { console.error(`realtime: ${name} callback failed`, err) }
  }

  _status(status) {
    this._call('onStatus', status)
  }

  _fail(err) {
    this.closed = true
    for (const w of this.waiters.splice(0)) w.reject(err)
    this._ready.reject(err)
    this._status('failed')
  }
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

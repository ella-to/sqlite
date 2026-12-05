// Run by TestJSConnection: node connection_test.mjs <module> <base url> <token>
import assert from 'node:assert/strict'

const [, , modulePath, base, token] = process.argv
const { openConnection, CallError } = await import(modulePath)

// count the stream requests a connection makes
const counting = () => {
  const f = async (url, init) => {
    if (!init?.method || init.method === 'GET') f.streams++
    return fetch(url, init)
  }
  f.streams = 0
  return f
}

// 1. one connection, two subscriptions
const f1 = counting()
const conn = await openConnection({ url: base + '/realtime', callUrl: base + '/call', token, fetch: f1 })
let partial = false
const check = () => { if (L && R && L.size('left') !== R.size('right')) partial = true }
let L = null, R = null
L = await conn.subscribe('L', { tables: ['left'], onTx: check })
R = await conn.subscribe('R', { tables: ['right'], onTx: check })
assert.equal(L.size('left'), 1)
assert.equal(R.size('right'), 1)

for (let i = 2; i <= 10; i++) await conn.call('pair', { N: i })
assert.equal(L.size('left'), 10)
assert.equal(R.size('right'), 10)
assert.ok(!partial, 'a callback saw one subscription ahead of the other')
assert.equal(f1.streams, 1, `expected a single stream, got ${f1.streams}`)

// 2. replace a subscription: same stream, new filter, fresh snapshot
L = await conn.subscribe('L', { tables: [{ table: 'left', where: { n: 'gt.7' } }] })
assert.deepEqual(L.rows('left').map((r) => r.n), [8, 9, 10])
await conn.call('pair', { N: 3 })
await conn.call('pair', { N: 11 })
assert.deepEqual(L.rows('left').map((r) => r.n), [8, 9, 10, 11])

// 3. unsubscribe: the other subscription keeps going on the same stream
await R.close()
assert.ok(R.closed)
await conn.call('pair', { N: 12 })
assert.deepEqual(L.rows('left').map((r) => r.n), [8, 9, 10, 11, 12])
assert.equal(conn.subscriptions.length, 1)
assert.equal(f1.streams, 1)

// close and resubscribe the same id: leftovers of the old one are ignored
for (let i = 0; i < 10; i++) {
  await L.close()
  L = await conn.subscribe('L', { tables: ['left'] })
  await conn.call('pair', { N: 200 + i })
  assert.equal(L.size('left'), 14 + i) // 13 rows before the loop, one more per round
}

// 4. refused subscriptions reject with the HTTP status
await assert.rejects(conn.subscribe('x', { tables: ['nope'] }), (err) => err instanceof CallError && err.status === 404)
await assert.rejects(conn.subscribe('bad id', { tables: ['left'] }), /must match/)

// 5. a flaky network: every stream is cut after a random 150-900 bytes
const flaky = async (url, init) => {
  const res = await fetch(url, init)
  if (init?.method === 'POST' || !res.body) return res
  flaky.streams++
  let seen = 0
  const limit = 150 + Math.floor(Math.random() * 750)
  const cut = new TransformStream({
    transform(chunk, ctl) {
      const room = limit - seen
      seen += chunk.length
      if (room >= chunk.length) return ctl.enqueue(chunk)
      if (room > 0) ctl.enqueue(chunk.slice(0, room))
      ctl.terminate()
    },
  })
  return new Response(res.body.pipeThrough(cut), { status: res.status, headers: res.headers })
}
flaky.streams = 0
const fc = await openConnection({ url: base + '/realtime', callUrl: base + '/call', token, fetch: flaky })
let fpartial = false
let FL = null, FR = null
const fcheck = () => { if (FL && FR && FL.size('left') !== FR.size('right')) fpartial = true }
const subscribeRetry = async (id, tables) => {
  for (;;) {
    try { return await fc.subscribe(id, { tables, onTx: fcheck }) } catch (err) {
      if (err instanceof CallError && err.status !== 410) throw err
    }
  }
}
FL = await subscribeRetry('FL', ['left'])
FR = await subscribeRetry('FR', ['right'])
let last
for (let i = 0; i < 25; i++) last = await conn.call('pair', { N: 100 + i }, { wait: false })
await Promise.all([FL.waitFor(last.id), FR.waitFor(last.id)])
assert.ok(flaky.streams > 2, `expected reconnects, got ${flaky.streams}`)
assert.ok(!fpartial, 'flaky: a callback saw one subscription ahead of the other')
assert.equal(FL.size('left'), FR.size('right'))

console.log(JSON.stringify({ left: FL.rows('left').map((r) => r.n), streams: flaky.streams }))
conn.close()
fc.close()

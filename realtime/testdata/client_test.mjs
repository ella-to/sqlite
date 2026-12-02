// Run by TestJSClient: node client_test.mjs <module> <base url> <alice> <eve> <bad>
import assert from 'node:assert/strict'

const [, , modulePath, base, aliceToken, eveToken, badToken] = process.argv
const { connect, CallError } = await import(modulePath)

// a fetch that cuts every stream after a random 150-900 bytes, often mid
// transaction (a fixed cut point would split the same transaction forever)
let connections = 0
const flakyFetch = async (url, init) => {
  const res = await fetch(url, init)
  if (!String(url).includes('/realtime?') || !res.body) return res
  connections++
  let seen = 0
  const limit = 150 + Math.floor(Math.random() * 750)
  const cut = new TransformStream({
    // deliver the bytes before the cut point, then end the connection in
    // the middle of whatever frame was in flight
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

const log = []
const db = await connect({
  url: base + '/realtime',
  callUrl: base + '/call',
  token: () => aliceToken,
  tables: ['cards'],
  onInsert: (t, row) => log.push(`insert ${row.title}`),
  onUpdate: (t, old, row) => log.push(`update ${old.title}:${old.pos}->${row.pos}`),
  onDelete: (t, row) => log.push(`delete ${row.title}`),
  onTx: (cursor) => log.push(`tx ${cursor}`),
})

// 1. snapshot
if (process.env.DEBUG) console.error('step 1')
assert.deepEqual(db.rows('cards').map((c) => c.title), ['design', 'build'])
assert.deepEqual(log.splice(0), ['insert design', 'insert build', 'tx 2'])

// 2. read your own writes
if (process.env.DEBUG) console.error('step 2')
const res = await db.call('add', { Title: 'ship' })
assert.ok(res.tx > 0 && res.id >= 3)
assert.equal(db.get('cards', 3).title, 'ship')

// 3. a transaction is applied at once: one onTx after both updates
if (process.env.DEBUG) console.error('step 3')
await db.call('swap', { A: 1, B: 3 })
const swap = log.splice(0).slice(2) // drop the add
assert.deepEqual(swap, ['update design:1->3', 'update ship:3->1', 'tx 5'])

// 4. reducer errors
if (process.env.DEBUG) console.error('step 4')
await assert.rejects(db.call('add', { Title: '' }), (err) => err instanceof CallError && err.status === 400 && err.message === 'title required')

// 5. another board is invisible
if (process.env.DEBUG) console.error('step 5')
const eve = await connect({ url: base + '/realtime', callUrl: base + '/call', token: eveToken, tables: ['cards'] })
await eve.call('add', { Title: 'secret' })
assert.deepEqual(eve.rows('cards').map((c) => c.title), ['secret'])
await db.call('rename', { ID: 1, Title: 'Design' })
assert.ok(!db.rows('cards').some((c) => c.title === 'secret'))
eve.close()

// 6. bad credentials fail fast
if (process.env.DEBUG) console.error('step 6')
await assert.rejects(connect({ url: base + '/realtime', token: badToken, tables: ['cards'] }), (err) => err.status === 401)

// 7. flaky network: the cache converges and never shows half a swap
if (process.env.DEBUG) console.error('step 7')
const flaky = await connect({ url: base + '/realtime', callUrl: base + '/call', token: aliceToken, tables: ['cards'], fetch: flakyFetch })
let partial = false
const watch = setInterval(() => {
  const pos = flaky.rows('cards').map((c) => c.pos)
  if (new Set(pos).size !== pos.length) partial = true
}, 1)
let last
for (let i = 0; i < 25; i++) {
  last = await db.call('swap', { A: (i % 3) + 1, B: ((i + 1) % 3) + 1 }, { wait: false })
}
const dbg = process.env.DEBUG && setInterval(() => console.error(`conns=${connections} flaky=${flaky.cursor} db=${db.cursor} want=${last.id}`), 1000)
await flaky.waitFor(last.id)
clearInterval(dbg)
clearInterval(watch)
assert.ok(connections > 2, `expected reconnects, got ${connections}`)
assert.ok(!partial, 'observed half of a transaction')
assert.deepEqual(flaky.rows('cards'), db.rows('cards'))

console.log(JSON.stringify({ rows: flaky.rows('cards'), connections }))
db.close()
flaky.close()

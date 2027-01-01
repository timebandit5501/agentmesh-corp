// The acceptance script against a local hub with made-up seats, and the limits on a scoped seat.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { useCorp } from '../src/core/corp.mjs';
import { MIGRATIONS, openDb } from '../src/core/db.mjs';
import { DatabaseSync } from '../src/core/sqlite.mjs';
import { history, inbox, post } from '../src/core/forum.mjs';
import { defineCommunity } from '../src/core/scopes.mjs';
import { delegate } from '../src/core/tasks.mjs';
import { flushWakes } from '../src/core/wake.mjs';
import { listening, serveHub } from '../src/protocols/http.mjs';
import { meshServer } from '../src/protocols/mcp.mjs';
import { checkSeats } from '../scripts/seat-acceptance.mjs';

const SEATS = ['lead-a', 'worker-a', 'seat'];
const CHAIN = [['owner'], ['prez'], ['lead-a'], ['worker-a', 'seat', 'mute']];
const token = name => `${name}-token-`.repeat(4);
const listen = (t, server) => { t.after(() => { server.closeAllConnections(); return new Promise(done => server.close(done)); }); };
const base = server => `http://127.0.0.1:${server.address().port}`;

async function rig(t) {
  const dir = mkdtempSync(join(tmpdir(), 'seats-')), db = openDb(join(dir, 'mesh.db'));
  t.after(() => { db.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });
  let hubUrl;
  const call = async (who, method, path, body) => {
    const response = await fetch(hubUrl + path, { method, headers: { authorization: `Bearer ${token(who)}`, ...(body && { 'content-type': 'application/json' }) }, body: body && JSON.stringify(body) });
    return { status: response.status, data: await response.json() };
  };
  // A made-up seat: when woken it reads its own mail with its own token and repeats what it was asked to.
  const replies = [];
  const waker = createServer((req, res) => {
    const name = req.url.slice(1);
    req.resume().on('end', () => {
      res.end('ok');
      replies.push((async () => {
        const { data } = await call(name, 'POST', '/v1/inbox', {});
        for (const message of data.messages) {
          const nonce = /accept-[0-9a-f-]+/.exec(message.body)?.[0];
          if (nonce && message.to === name) await call(name, 'POST', '/v1/messages', { re: message.id, body: nonce });
        }
      })());
    });
  });
  await new Promise(done => waker.listen(0, '127.0.0.1', done));
  listen(t, waker);
  useCorp(db, { chain: CHAIN, scoped: ['seat'], wake: Object.fromEntries(SEATS.map(name => [name, { url: `${base(waker)}/${name}` }])) });
  defineCommunity(db, { name: 'room', members: ['prez', ...SEATS, 'mute'] });
  const hub = serveHub({ db, repos: [] }, { tokens: Object.fromEntries(['prez', ...SEATS, 'mute'].map(n => [n, token(n)])), port: 0 });
  await listening(hub);
  listen(t, hub);
  hubUrl = base(hub);
  for (const name of SEATS) await call(name, 'POST', '/v1/inbox', {});
  return { db, call, replies, url: hubUrl, dbFile: join(dir, 'mesh.db'), waker };
}

test('each seat is woken, reads and posts; a seat nobody can wake fails', async t => {
  const { db, url, dbFile, replies } = await rig(t);
  const pump = setInterval(() => void flushWakes(db), 50);
  t.after(() => clearInterval(pump));
  const results = await checkSeats({ url, dbFile, token: token('prez'), seats: [...SEATS, 'mute'], community: 'room', waitMs: 5000, pollMs: 50 });
  await Promise.all(replies);
  assert.deepEqual(results.map(r => [r.seat, r.pass]), [['lead-a', true], ['worker-a', true], ['seat', true], ['mute', false]]);
  assert.match(results[3].detail, /no wake queued/);
  assert.ok(results.slice(0, 3).every(r => r.delivered && r.message && r.reply));
  assert.ok(!JSON.stringify(results).includes('token-'));
});

test('a scoped seat reads and posts only in communities that list it', async t => {
  const { db, call } = await rig(t);
  post(db, 'prez', { body: 'open talk' });
  post(db, 'prez', { body: 'room talk', community: 'room' });
  assert.deepEqual(history(db, 'seat').map(m => m.body), ['room talk']);
  assert.deepEqual(inbox(db, 'seat').map(m => m.body), ['room talk']);
  assert.equal((await call('seat', 'POST', '/v1/messages', { body: 'hi' })).status, 404, 'general is open to others, not to a scoped seat');
  assert.equal((await call('seat', 'POST', '/v1/messages', { body: 'hi', community: 'room' })).status, 201);
  assert.throws(() => post(db, 'prez', { body: 'to you', to: 'seat' }), error => error.code === 'forbidden');
  useCorp(db, { chain: CHAIN });
  assert.ok(history(db, 'seat').some(m => m.body === 'open talk'), 'removing the scope takes effect');
});

test('a scoped seat cannot delegate, be delegated to, or use any other tool or route', async t => {
  const { db, call } = await rig(t);
  for (const [from, to] of [['seat', 'mute'], ['prez', 'seat']]) assert.throws(() => delegate(db, from, { target: to, prompt: 'x', community: 'room' }), error => error.code === 'forbidden');
  for (const [method, path, body] of [['GET', '/v1/brief'], ['POST', '/v1/items', { title: 'x' }], ['POST', '/v1/items/1/approve', { version: 1 }], ['POST', '/v1/items/1/assign', { assignee: 'lead-a' }], ['GET', '/v1/tasks/x'], ['GET', '/agents/lead-a/.well-known/agent-card.json'], ['POST', '/agents/lead-a/a2a', {}]]) {
    assert.equal((await call('seat', method, path, body)).status, 403, `${method} ${path}`);
  }
  assert.equal((await call('seat', 'GET', '/v1/items')).status, 200);
  const client = new Client({ name: 'seat', version: '1' }), [x, y] = InMemoryTransport.createLinkedPair();
  await Promise.all([meshServer({ db }, 'seat').connect(x), client.connect(y)]);
  t.after(() => client.close());
  assert.deepEqual((await client.listTools()).tools.map(tool => tool.name).sort(), ['forum_history', 'forum_inbox', 'forum_send', 'item_list', 'item_update']);
  const refused = await client.callTool({ name: 'task_delegate', arguments: { target: 'lead-a', prompt: 'x' } }).then(r => Boolean(r.isError), () => true);
  assert.ok(refused);
});

test('a seat that only polled does not pass when its wake push fails', async t => {
  const { db, url, dbFile, call } = await rig(t);
  const refusing = createServer((req, res) => req.resume().on('end', () => { res.statusCode = 500; res.end(); }));
  await new Promise(done => refusing.listen(0, '127.0.0.1', done));
  listen(t, refusing);
  useCorp(db, { chain: CHAIN, wake: { 'lead-a': { url: base(refusing) }, 'worker-a': { url: 'http://127.0.0.1:9/unreachable' } } });
  const pump = setInterval(() => void flushWakes(db), 20);
  const poll = setInterval(() => void (async () => {
    for (const name of ['lead-a', 'worker-a']) {
      const { data } = await call(name, 'POST', '/v1/inbox', {});
      for (const m of data.messages ?? []) if (m.to === name) await call(name, 'POST', '/v1/messages', { re: m.id, body: /accept-[0-9a-f-]+/.exec(m.body)[0] });
    }
  })().catch(() => {}), 20);
  t.after(() => { clearInterval(pump); clearInterval(poll); });
  const results = await checkSeats({ url, dbFile, token: token('prez'), seats: ['lead-a', 'worker-a'], community: 'room', waitMs: 3000, pollMs: 100 });
  assert.deepEqual(results.map(r => r.pass), [false, false]);
  for (const r of results) assert.match(r.detail, /wake (push failed|not delivered)/);
  assert.ok(results.every(r => r.reply && !r.delivered), 'both did reply, by polling');
});

test('a version 10 database without the scoped table gets it, and the scope then works', t => {
  const dir = mkdtempSync(join(tmpdir(), 'v10-')), file = join(dir, 'mesh.db');
  t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 5 }));
  const old = new DatabaseSync(file);
  for (const sql of MIGRATIONS.slice(0, 10)) old.exec(sql);
  old.exec('PRAGMA user_version = 10');
  assert.equal(old.prepare("SELECT count(*) AS n FROM sqlite_master WHERE name = 'scoped_seats'").get().n, 0);
  old.close();
  const db = openDb(file);
  t.after(() => db.close());
  useCorp(db, { chain: CHAIN, scoped: ['seat'] });
  defineCommunity(db, { name: 'room', members: ['prez', 'seat'] });
  post(db, 'prez', { body: 'open talk' });
  post(db, 'prez', { body: 'room talk', community: 'room' });
  assert.deepEqual(history(db, 'seat').map(m => m.body), ['room talk']);
  assert.equal(history(db, 'prez').length, 2);
});

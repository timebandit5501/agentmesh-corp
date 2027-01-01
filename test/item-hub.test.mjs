// Hub-compatible tasks (items in a community), the verifier's limits, hand-over, and the upgrade backup.
import test from 'node:test';
import assert from 'node:assert/strict';
import { copyFileSync, existsSync, mkdtempSync, readdirSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { useCorp } from '../src/core/corp.mjs';
import { MIGRATIONS, openDb } from '../src/core/db.mjs';
import { approveItem, assignItem, createItem, decideItem, flagConflict, itemHistory, listItems, updateItem } from '../src/core/items.mjs';
import { defineCommunity } from '../src/core/scopes.mjs';
import { DatabaseSync } from '../src/core/sqlite.mjs';
import { listening, serveHub } from '../src/protocols/http.mjs';

const CHAIN = [['owner'], ['prez'], ['lead-a', 'lead-b'], ['worker-a', 'worker-b', 'outsider', 'seat']];
const dirOf = t => { const dir = mkdtempSync(join(tmpdir(), 'hub-')); t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 5 })); return dir; };
const setup = t => {
  const db = openDb(join(dirOf(t), 'mesh.db'));
  t.after(() => db.close());
  useCorp(db, { chain: CHAIN, scoped: ['seat'] });
  defineCommunity(db, { name: 'room', members: ['prez', 'lead-a', 'lead-b', 'worker-b', 'seat'] });
  return db;
};
const code = (fn, want) => assert.throws(fn, error => error.code === want, `should be ${want}`);
const hubTask = (db, extra = {}) => createItem(db, 'prez', { title: 'Build it', assignee: 'lead-a', verifier: 'worker-b', community: 'room', ...extra });

test('the verifier can only send work back, and only the owner says it is done', t => {
  const db = setup(t), item = createItem(db, 'prez', { title: 'x', assignee: 'lead-a', verifier: 'worker-b' });
  for (const status of ['done', 'cancelled']) code(() => updateItem(db, 'worker-b', item.id, status), 'forbidden');
  code(() => updateItem(db, 'prez', item.id, 'done'), 'forbidden');
  assert.equal(updateItem(db, 'worker-b', item.id, 'blocked').status, 'blocked');
  updateItem(db, 'lead-a', item.id, 'cancelled');
  code(() => updateItem(db, 'worker-b', item.id, 'open'), 'forbidden');
});

test('a hand-over drops approval and verification', t => {
  const db = setup(t), item = createItem(db, 'prez', { title: 'x', assignee: 'lead-a', verifier: 'worker-b' });
  updateItem(db, 'lead-a', item.id, 'done');
  approveItem(db, 'worker-b', item.id, 1);
  updateItem(db, 'worker-b', item.id, 'verified');
  const handed = assignItem(db, 'prez', item.id, 'lead-b');
  assert.deepEqual([handed.status, handed.version, handed.approved_version], ['open', 2, null]);
  code(() => updateItem(db, 'worker-b', item.id, 'verified'), 'conflict');
  assert.equal(assignItem(db, 'prez', item.id, 'lead-b').version, 2, 'handing it to the same owner changes nothing');
});

test('a Hub-compatible task needs a known verifier with access to its community', t => {
  const db = setup(t);
  code(() => hubTask(db, { verifier: null }), 'invalid');
  code(() => hubTask(db, { verifier: 'nobody' }), 'invalid');
  code(() => hubTask(db, { verifier: 'outsider' }), 'invalid');
  code(() => hubTask(db, { assignee: 'worker-a' }), 'invalid');
  code(() => hubTask(db, { community: 'no-such-room' }), 'not_found');
  assert.equal(hubTask(db).community, 'room');
});

test('every change to a Hub-compatible task names its version, and decisions are refused', t => {
  const db = setup(t), item = hubTask(db);
  code(() => updateItem(db, 'lead-a', item.id, 'done'), 'invalid');
  code(() => assignItem(db, 'prez', item.id, 'lead-b'), 'invalid');
  code(() => assignItem(db, 'prez', item.id, 'lead-b', 9), 'conflict');
  code(() => updateItem(db, 'prez', item.id, 'blocked', '', 1), 'forbidden');
  code(() => decideItem(db, 'prez', item.id, 'Final'), 'forbidden');
  code(() => flagConflict(db, 'lead-a', item.id, 'why'), 'forbidden');
  updateItem(db, 'lead-a', item.id, 'done', '', 1);
  assert.equal(assignItem(db, 'prez', item.id, 'lead-b', 1).version, 2);
});

test('outsiders cannot see or touch a Hub-compatible task', t => {
  const db = setup(t), item = hubTask(db);
  assert.equal(listItems(db).length, 0, 'no viewer, nothing shown');
  assert.equal(listItems(db, { viewer: 'outsider' }).length, 0);
  assert.equal(listItems(db, { viewer: 'worker-b' }).length, 1);
  code(() => itemHistory(db, item.id), 'not_found');
  code(() => itemHistory(db, item.id, 'outsider'), 'not_found');
  code(() => updateItem(db, 'outsider', item.id, 'done', '', 1), 'not_found');
  code(() => assignItem(db, 'outsider', item.id, 'outsider', 1), 'not_found');
  code(() => approveItem(db, 'outsider', item.id, 1), 'not_found');
});

test('a scoped seat reads and updates only its own tasks in its communities', t => {
  const db = setup(t);
  const mine = hubTask(db, { assignee: 'seat' }), other = hubTask(db);
  createItem(db, 'prez', { title: 'native', assignee: 'lead-a' });
  assert.deepEqual(listItems(db, { viewer: 'seat' }).map(i => i.id), [mine.id]);
  code(() => itemHistory(db, other.id, 'seat'), 'not_found');
  code(() => createItem(db, 'seat', { title: 'y' }), 'forbidden');
  code(() => assignItem(db, 'seat', mine.id, 'lead-a', 1), 'forbidden');
  code(() => approveItem(db, 'seat', mine.id, 1), 'forbidden');
  assert.equal(updateItem(db, 'seat', mine.id, 'done', '', 1).status, 'done');
  defineCommunity(db, { name: 'room', members: ['prez', 'lead-a', 'worker-b'] });
  code(() => updateItem(db, 'seat', mine.id, 'open', '', 1), 'not_found');
});

test('the HTTP routes apply the same access rules to lists, history and changes', async t => {
  const db = setup(t), item = hubTask(db);
  const tokens = { 'worker-b': 'verifier-token-'.repeat(3), outsider: 'outsider-token-'.repeat(3) };
  const server = serveHub({ db, repos: [] }, { tokens, port: 0 });
  await listening(server);
  t.after(() => { server.closeAllConnections(); return new Promise(done => server.close(done)); });
  const call = async (who, method, path, body) => {
    const response = await fetch(`http://127.0.0.1:${server.address().port}${path}`, { method, headers: { authorization: `Bearer ${tokens[who]}`, ...(body && { 'content-type': 'application/json' }) }, body: body && JSON.stringify(body) });
    return { status: response.status, data: await response.json() };
  };
  assert.equal((await call('worker-b', 'GET', '/v1/items')).data.items.length, 1);
  assert.equal((await call('outsider', 'GET', '/v1/items')).data.items.length, 0);
  assert.equal((await call('worker-b', 'GET', `/v1/items/${item.id}/history`)).status, 200);
  assert.equal((await call('outsider', 'GET', `/v1/items/${item.id}/history`)).status, 404);
  assert.equal((await call('outsider', 'POST', `/v1/items/${item.id}/status`, { status: 'done', expected_version: 1 })).status, 404);
  assert.equal((await call('worker-b', 'POST', `/v1/items/${item.id}/status`, { status: 'blocked' })).status, 400);
});

test('an upgrade keeps a backup of the older database, and restoring it rolls back', t => {
  const dir = dirOf(t), file = join(dir, 'mesh.db'), old = MIGRATIONS.length - 1;
  const before = new DatabaseSync(file);
  for (const sql of MIGRATIONS.slice(0, old)) before.exec(sql);
  before.exec(`PRAGMA user_version = ${old}`);
  before.prepare("INSERT INTO items (title, body, owner, creator, created_at, updated_at) VALUES ('kept', '', 'lead-a', 'prez', 1, 1)").run();
  before.close();
  openDb(file).close();
  const backup = `${file}.v${old}.bak`;
  assert.equal(existsSync(backup), true);
  if (process.platform !== 'win32') assert.equal(statSync(backup).mode & 0o777, 0o600);
  const restored = join(dir, 'restored.db');
  copyFileSync(backup, restored);
  const check = new DatabaseSync(restored);
  t.after(() => check.close());
  assert.equal(check.prepare('PRAGMA user_version').get().user_version, old);
  assert.equal(check.prepare('SELECT title FROM items').get().title, 'kept');
  assert.equal(check.prepare("SELECT count(*) AS n FROM pragma_table_info('items') WHERE name = 'verifier'").get().n, 0);
});

test('a scoped seat cannot be given a task it could not see, even in an open community', t => {
  const db = setup(t);
  defineCommunity(db, { name: 'lobby', restricted: false });
  code(() => hubTask(db, { assignee: 'seat', community: 'lobby' }), 'invalid');
  code(() => createItem(db, 'prez', { title: 'native', assignee: 'seat' }), 'invalid');
  const item = hubTask(db, { community: 'lobby' });
  code(() => assignItem(db, 'prez', item.id, 'seat', 1), 'invalid');
  assert.equal(listItems(db, { viewer: 'prez' }).length, 1);
});

test('a scoped seat cannot be named verifier, before or after it becomes scoped', t => {
  const db = setup(t);
  code(() => hubTask(db, { verifier: 'seat' }), 'invalid');
  code(() => createItem(db, 'prez', { title: 'native', assignee: 'lead-a', verifier: 'seat' }), 'invalid');
  hubTask(db);
  assert.throws(() => useCorp(db, { chain: CHAIN, scoped: ['worker-b'] }), /cannot be scoped while it verifies/);
});

test('the HTTP list filters by verified like the MCP tool', async t => {
  const db = setup(t), item = hubTask(db);
  updateItem(db, 'lead-a', item.id, 'done', '', 1);
  approveItem(db, 'worker-b', item.id, 1);
  updateItem(db, 'worker-b', item.id, 'verified', '', 1);
  const token = 'verifier-token-'.repeat(3), server = serveHub({ db, repos: [] }, { tokens: { 'worker-b': token }, port: 0 });
  await listening(server);
  t.after(() => { server.closeAllConnections(); return new Promise(done => server.close(done)); });
  const response = await fetch(`http://127.0.0.1:${server.address().port}/v1/items?status=verified`, { headers: { authorization: `Bearer ${token}` } });
  assert.equal(response.status, 200);
  assert.deepEqual((await response.json()).items.map(i => i.id), [item.id]);
});

test('an older backup is kept aside and a fresh one is taken at the next upgrade', t => {
  const dir = dirOf(t), file = join(dir, 'mesh.db'), old = MIGRATIONS.length - 1, backup = `${file}.v${old}.bak`;
  const make = (path, title) => {
    const db = new DatabaseSync(path);
    for (const sql of MIGRATIONS.slice(0, old)) db.exec(sql);
    db.exec(`PRAGMA user_version = ${old}`);
    db.prepare("INSERT INTO items (title, body, owner, creator, created_at, updated_at) VALUES (?, '', 'lead-a', 'prez', 1, 1)").run(title);
    db.close();
  };
  make(backup, 'stale');
  make(file, 'current');
  openDb(file).close();
  const title = path => { const db = new DatabaseSync(path); try { return db.prepare('SELECT title FROM items').get().title; } finally { db.close(); } };
  assert.equal(title(backup), 'current');
  const aside = readdirSync(dir).filter(name => name.startsWith(`mesh.db.v${old}.bak.`) && /\.\d+$/.test(name));
  assert.equal(aside.length, 1);
  assert.equal(title(join(dir, aside[0])), 'stale');
});

// Moving tasks from a signed Hub export, with made-up agents and text.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash, createHmac, randomBytes } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { DatabaseSync } from '../src/core/sqlite.mjs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { useCorp } from '../src/core/corp.mjs';
import { openDb } from '../src/core/db.mjs';
import { itemHistory, listItems, updateItem } from '../src/core/items.mjs';
import { defineCommunity } from '../src/core/scopes.mjs';
import { canonical, importTasks, openTarget, plan, verifyBundle } from '../scripts/import-hub-items.mjs';

const key = randomBytes(32), who = { key, principal: 'agt_export', keyId: 'k1' };
const MAP = { importer: 'prez', agents: { agt_a: 'lead-a', agt_b: 'worker-b' }, rooms: { main: { community: 'hub-main', members: ['prez', 'lead-a', 'worker-b'] } } };
const row = (id, status, version) => ({ id, title: `Task ${id} é`, owner_id: 'agt_a', owner_name: 'a', verifier_id: 'agt_b', verifier_name: 'b', due_at: 1800000000000, room: 'main', status, version, note: 'made up \u007f 😀', created_at: 1, updated_at: 2, created_by: 'agt_a' });
const rows = () => ({
  items: [row('itm_one', 'verified', 2), row('itm_two', 'open', 1)],
  approvals: [{ item_id: 'itm_one', version: 2, approver_id: 'agt_b', created_at: 3 }],
  events: [{ id: 1, item_id: 'itm_one', version: 1, actor_id: 'agt_a', actor_name: 'a', action: 'create', detail: 'x', created_at: 1 }, { id: 2, item_id: 'itm_two', version: 1, actor_id: 'agt_zz', actor_name: 'gone', action: 'create', detail: 'y', created_at: 1 }],
});
export function bundleOf(data, signKey = key, change = page => page) {
  const counts = { items: data.items.length, approvals: data.approvals.length, events: data.events.length };
  const page = (stream, list) => {
    const payload = change({ format: 'agentmesh-item-export/v1', key_id: 'k1', principal: 'agt_export', issued_at: 10, ok: true, revision: 2, counts, stream, after: null, next: null, rows: list });
    return { ...payload, signature: createHmac('sha256', signKey).update(canonical(payload)).digest('hex') };
  };
  return { manifest: page('manifest', []), pages: { items: [page('items', data.items)], approvals: [page('approvals', data.approvals)], events: [page('events', data.events)] }, final_manifest: page('manifest', []) };
}
const setup = t => {
  const dir = mkdtempSync(join(tmpdir(), 'imp-')), db = openDb(join(dir, 'mesh.db'));
  t.after(() => { db.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });
  useCorp(db, { chain: [['owner'], ['prez'], ['lead-a'], ['worker-b', 'outsider']] });
  defineCommunity(db, { name: 'hub-main', members: ['prez', 'lead-a', 'worker-b'] });
  return db;
};
const tasks = () => plan(verifyBundle(bundleOf(rows()), who), MAP);

test('a dry run writes nothing; applying keeps version, approval, verification and history, once', t => {
  const db = setup(t);
  assert.equal(importTasks(db, tasks(), { importer: 'prez' }).applied, false);
  assert.equal(listItems(db, { viewer: 'prez' }).length, 0);
  const done = importTasks(db, tasks(), { importer: 'prez', apply: true });
  assert.deepEqual([done.added, done.tasks, done.approvals, done.events, done.destination_digest === done.source_digest], [2, 2, 1, 2, true]);
  assert.equal(importTasks(db, tasks(), { importer: 'prez', apply: true }).added, 0, 'running it again adds nothing');
  const [one, two] = listItems(db, { viewer: 'lead-a' });
  assert.deepEqual([one.status, one.version, one.approved_version, two.status], ['verified', 2, 2, 'open']);
  assert.match(one.body, /Due: 2027-01-15/);
  assert.equal(listItems(db, { viewer: 'outsider' }).length, 0);
  assert.deepEqual(itemHistory(db, two.id, 'lead-a').map(e => [e.actor, e.kind]), [['hub:agt_zz', 'hub:create']]);
  assert.equal(db.prepare('SELECT count(*) AS n FROM messages').get().n + db.prepare('SELECT count(*) AS n FROM wake_deliveries').get().n, 0, 'nothing is sent or woken');
  assert.equal(updateItem(db, 'lead-a', two.id, 'done', '', 1).status, 'done', 'work carries on here');
  assert.throws(() => importTasks(db, tasks(), { importer: 'prez', apply: true }), /already here and differs/);
});

test('tampering, unmapped agents and a community without the agents stop the whole import', t => {
  const db = setup(t);
  const bad = bundleOf(rows());
  bad.pages.items[0].rows[0].title = 'changed';
  assert.throws(() => verifyBundle(bad, who), /bad signature/);
  assert.throws(() => verifyBundle(bundleOf(rows(), randomBytes(32)), who), /bad signature/);
  const short = bundleOf(rows());
  short.pages.events = [];
  assert.throws(() => verifyBundle(short, who), /no events pages/);
  const twice = rows(); twice.events.push(twice.events[1]);
  assert.throws(() => verifyBundle(bundleOf(twice), who), /repeat or are out of order/);
  const doubled = rows(); doubled.approvals.push(doubled.approvals[0]);
  assert.throws(() => verifyBundle(bundleOf(doubled), who), /repeat or are out of order/);
  const extra = rows(); extra.items[0].secret = 'x';
  assert.throws(() => verifyBundle(bundleOf(extra), who), /row is malformed/);
  assert.throws(() => verifyBundle(bundleOf(rows(), key, page => page.stream === 'items' ? { ...page, next: { id: 'itm_zzz' } } : page), who), /do not chain/);
  assert.throws(() => plan(verifyBundle(bundleOf(rows()), who), { ...MAP, agents: { agt_a: 'lead-a', agt_b: 'lead-a' } }), /map to the same target/);
  defineCommunity(db, { name: 'hub-main', members: ['prez', 'lead-a', 'worker-b', 'outsider'] });
  assert.throws(() => importTasks(db, tasks(), { importer: 'prez' }), /not exactly the mapped members/);
  assert.throws(() => plan(verifyBundle(bundleOf(rows()), who), { ...MAP, agents: { agt_a: 'lead-a' } }), /no agent mapped for agt_b/);
  defineCommunity(db, { name: 'hub-main', members: ['prez', 'lead-a'] });
  assert.throws(() => importTasks(db, tasks(), { importer: 'prez', apply: true }), /"worker-b" is not a member/);
  assert.equal(listItems(db, { viewer: 'prez' }).length, 0);
});

test('an approval by an earlier verifier is kept as history and approves nothing now', () => {
  const data = rows();
  data.items[0] = { ...row('itm_one', 'done', 3) };
  data.approvals = [{ item_id: 'itm_one', version: 2, approver_id: 'agt_old', created_at: 3 }];
  const [one] = plan(verifyBundle(bundleOf(data), who), { ...MAP, agents: { ...MAP.agents, agt_old: 'former' } });
  assert.deepEqual([one.approvals, one.verified_version], [[{ version: 2, approver: 'former', at: 3 }], null]);
});

test('a dry run never creates, upgrades or writes a database', t => {
  const dir = mkdtempSync(join(tmpdir(), 'dry-'));
  t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 5 }));
  const missing = join(dir, 'none.db'), old = join(dir, 'old.db'), current = join(dir, 'new.db');
  assert.throws(() => openTarget(missing, false), /does not exist/);
  assert.ok(!existsSync(missing));
  const raw = new DatabaseSync(old); raw.exec('CREATE TABLE t (x); PRAGMA user_version = 9'); raw.close();
  const before = readFileSync(old);
  for (const apply of [false, true]) assert.throws(() => openTarget(old, apply), /schema version 9/);
  assert.deepEqual(readFileSync(old), before);
  assert.ok(!existsSync(`${old}.bak`));
  openDb(current).close();
  const db = openTarget(current, false);
  t.after(() => db.close());
  assert.throws(() => db.exec('CREATE TABLE t (x)'), /readonly/);
});

test('a community changed just before the write is caught inside it, and nothing is written', t => {
  const db = setup(t);
  const racing = new Proxy(db, { get: (real, key) => key === 'exec'
    ? sql => { if (sql === 'BEGIN IMMEDIATE') real.prepare("INSERT INTO agent_communities (agent, community) VALUES ('outsider', 'hub-main')").run(); return real.exec(sql); }
    : typeof real[key] === 'function' ? real[key].bind(real) : real[key] });
  assert.throws(() => importTasks(racing, tasks(), { importer: 'prez', apply: true }), /not exactly the mapped members/);
  assert.equal(db.prepare('SELECT count(*) AS n FROM items').get().n, 0);
});

test('a signed row with a missing name or due date is refused', () => {
  for (const [field, value] of [['owner_name', null], ['verifier_name', 7], ['created_by', null], ['due_at', null]]) {
    const data = rows(); data.items[0][field] = value;
    assert.throws(() => verifyBundle(bundleOf(data), who), /row is malformed/, field);
  }
});

test('reserved or invalid names anywhere in the map are refused', () => {
  const streams = verifyBundle(bundleOf(rows()), who);
  for (const bad of ['owner', 'agentmesh', 'No Spaces']) {
    for (const map of [{ ...MAP, agents: { ...MAP.agents, agt_a: bad } }, { ...MAP, agents: { ...MAP.agents, agt_b: bad } }, { ...MAP, agents: { ...MAP.agents, agt_old: bad } },
      { ...MAP, rooms: { main: { community: 'hub-main', members: [...MAP.rooms.main.members, bad] } } }]) assert.throws(() => plan(streams, map), /reserved|name/i, bad);
  }
});

test('the command applies only the reviewed bundle and map', t => {
  const dir = mkdtempSync(join(tmpdir(), 'cli-')), path = name => join(dir, name), script = new URL('../scripts/import-hub-items.mjs', import.meta.url).pathname;
  t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 5 }));
  const db = openDb(path('mesh.db'));
  defineCommunity(db, { name: 'hub-main', members: ['prez', 'lead-a', 'worker-b'] });
  db.close();
  writeFileSync(path('b.json'), JSON.stringify(bundleOf(rows())));
  writeFileSync(path('m.json'), JSON.stringify(MAP));
  const sha = name => createHash('sha256').update(readFileSync(path(name))).digest('hex');
  const run = (...extra) => spawnSync(process.execPath, [script, '--bundle', path('b.json'), '--map', path('m.json'), '--db', path('mesh.db'), '--principal', 'agt_export', '--key-id', 'k1', ...extra],
    { encoding: 'utf8', env: { ...process.env, AGENTMESH_ITEM_EXPORT_VERIFY_KEY: key.toString('hex') } });
  const count = () => { const d = openTarget(path('mesh.db'), false); try { return d.prepare('SELECT count(*) AS n FROM items').get().n; } finally { d.close(); } };
  assert.equal(JSON.parse(run().stdout).bundle_sha256, sha('b.json'));
  const wrong = '0'.repeat(64);
  for (const hashes of [[], ['--bundle-sha256', wrong, '--map-sha256', sha('m.json')], ['--bundle-sha256', sha('b.json'), '--map-sha256', wrong]]) {
    const answer = run('--apply', ...hashes);
    assert.equal(answer.status, 1);
    assert.match(answer.stderr, /--bundle-sha256/);
    assert.equal(count(), 0);
  }
  assert.equal(run('--apply', '--bundle-sha256', sha('b.json'), '--map-sha256', sha('m.json')).status, 0);
  assert.equal(count(), 2);
});

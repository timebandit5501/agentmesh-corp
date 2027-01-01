// Moving tasks from a signed Hub export, with made-up agents and text.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createHmac, randomBytes } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { useCorp } from '../src/core/corp.mjs';
import { openDb } from '../src/core/db.mjs';
import { itemHistory, listItems, updateItem } from '../src/core/items.mjs';
import { defineCommunity } from '../src/core/scopes.mjs';
import { canonical, importTasks, plan, verifyBundle } from '../scripts/import-hub-items.mjs';

const key = randomBytes(32), who = { key, principal: 'agt_export', keyId: 'k1' };
const MAP = { importer: 'prez', agents: { agt_a: 'lead-a', agt_b: 'worker-b' }, rooms: { main: 'hub-main' } };
const row = (id, status, version) => ({ id, title: `Task ${id} é`, owner_id: 'agt_a', owner_name: 'a', verifier_id: 'agt_b', verifier_name: 'b', due_at: 1800000000000, room: 'main', status, version, note: 'made up \u007f 😀', created_at: 1, updated_at: 2, created_by: 'agt_a' });
const rows = () => ({
  items: [row('itm_one', 'verified', 2), row('itm_two', 'open', 1)],
  approvals: [{ item_id: 'itm_one', version: 2, approver_id: 'agt_b', created_at: 3 }],
  events: [{ id: 1, item_id: 'itm_one', version: 1, actor_id: 'agt_a', actor_name: 'a', action: 'create', detail: 'x', created_at: 1 }, { id: 2, item_id: 'itm_two', version: 1, actor_id: 'agt_zz', actor_name: 'gone', action: 'create', detail: 'y', created_at: 1 }],
});
export function bundleOf(data, signKey = key) {
  const counts = { items: data.items.length, approvals: data.approvals.length, events: data.events.length };
  const page = (stream, list) => {
    const payload = { format: 'agentmesh-item-export/v1', key_id: 'k1', principal: 'agt_export', issued_at: 10, ok: true, revision: 2, counts, stream, after: null, next: null, rows: list };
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
  assert.deepEqual(itemHistory(db, two.id, 'lead-a').map(e => [e.actor, e.kind]), [['gone', 'hub:create']]);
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
  assert.throws(() => plan(verifyBundle(bundleOf(rows()), who), { ...MAP, agents: { agt_a: 'lead-a' } }), /no agent mapped for agt_b/);
  defineCommunity(db, { name: 'hub-main', members: ['prez', 'lead-a'] });
  assert.throws(() => importTasks(db, tasks(), { importer: 'prez', apply: true }), /"worker-b" is not a member/);
  assert.equal(listItems(db, { viewer: 'prez' }).length, 0);
});

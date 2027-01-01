// Independent verification of items: one owner, a different verifier, approval of one exact version.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { useCorp } from '../src/core/corp.mjs';
import { openDb } from '../src/core/db.mjs';
import { approveItem, assignItem, createItem, decideItem, itemHistory, listItems, updateItem } from '../src/core/items.mjs';

const CHAIN = [['owner'], ['prez'], ['lead-a', 'lead-b'], ['worker-a', 'worker-b']];
const setup = t => {
  const dir = mkdtempSync(join(tmpdir(), 'verify-')), file = join(dir, 'mesh.db'), db = openDb(file);
  t.after(() => { try { db.close(); } catch { /* already closed */ } rmSync(dir, { recursive: true, force: true }); });
  useCorp(db, { chain: CHAIN });
  return { db, file };
};
const code = (fn, want) => assert.throws(fn, error => error.code === want, `should be ${want}`);
const task = db => createItem(db, 'prez', { title: 'Build it', assignee: 'lead-a', verifier: 'worker-b' });

test('the owner and the verifier are always different agents', t => {
  const { db } = setup(t);
  code(() => createItem(db, 'prez', { title: 'x', assignee: 'lead-a', verifier: 'lead-a' }), 'invalid');
  const item = task(db);
  code(() => assignItem(db, 'prez', item.id, 'worker-b'), 'invalid');
  code(() => assignItem(db, 'worker-b', item.id, 'worker-a'), 'forbidden');
  assert.throws(() => db.prepare("UPDATE items SET owner = 'worker-b' WHERE id = ?").run(item.id), /constraint/i);
});

test('only the verifier approves and verifies, and only done, approved work', t => {
  const { db } = setup(t), item = task(db);
  updateItem(db, 'lead-a', item.id, 'done');
  for (const who of ['lead-a', 'prez', 'lead-b']) {
    code(() => approveItem(db, who, item.id, 1), 'forbidden');
    code(() => updateItem(db, who, item.id, 'verified'), 'forbidden');
  }
  code(() => updateItem(db, 'worker-b', item.id, 'verified'), 'conflict');
  assert.equal(approveItem(db, 'worker-b', item.id, 1).approved_version, 1);
  assert.equal(approveItem(db, 'worker-b', item.id, 1).status, 'done', 'approval alone does not verify, and repeats are harmless');
  code(() => updateItem(db, 'worker-b', item.id, 'verified', 'looks good'), 'invalid');
  assert.equal(updateItem(db, 'worker-b', item.id, 'verified').status, 'verified');
  assert.equal(listItems(db, { status: 'verified' }).length, 1);
  assert.equal(listItems(db, { status: 'done' }).length, 0);
  assert.equal(listItems(db, { open: true }).length, 0);
  assert.deepEqual(itemHistory(db, item.id).map(e => e.kind), ['created', 'status', 'approved', 'verified']);
});

test('an approval never carries to a later version', t => {
  const { db } = setup(t), item = task(db);
  updateItem(db, 'lead-a', item.id, 'done');
  approveItem(db, 'worker-b', item.id, 1);
  const changed = updateItem(db, 'lead-a', item.id, 'done', 'changed after review');
  assert.equal(changed.version, 2);
  assert.equal(changed.approved_version, null);
  code(() => approveItem(db, 'worker-b', item.id, 1), 'conflict');
  code(() => updateItem(db, 'worker-b', item.id, 'verified'), 'conflict');
  approveItem(db, 'worker-b', item.id, 2);
  updateItem(db, 'worker-b', item.id, 'verified');
  const reopened = updateItem(db, 'lead-a', item.id, 'in_progress');
  assert.deepEqual([reopened.status, reopened.version, reopened.approved_version], ['in_progress', 3, null]);
  assert.equal(updateItem(db, 'lead-a', item.id, 'done').status, 'done', 'finishing again needs a new review');
});

test('the verifier can send work back; unfinished, cancelled, decided and unassigned items cannot be verified', t => {
  const { db } = setup(t), item = task(db);
  approveItem(db, 'worker-b', item.id, 1);
  code(() => updateItem(db, 'worker-b', item.id, 'verified'), 'conflict');
  assert.equal(updateItem(db, 'worker-b', item.id, 'in_progress', 'redo the tests').version, 2);
  updateItem(db, 'lead-a', item.id, 'cancelled');
  code(() => approveItem(db, 'worker-b', item.id, 2), 'conflict');
  const plain = createItem(db, 'prez', { title: 'No verifier', assignee: 'lead-a' });
  updateItem(db, 'lead-a', plain.id, 'done');
  code(() => updateItem(db, 'lead-a', plain.id, 'verified'), 'forbidden');
  const closed = task(db);
  decideItem(db, 'prez', closed.id, 'Final');
  code(() => approveItem(db, 'worker-b', closed.id, 1), 'forbidden');
});

test('verification survives a restart', t => {
  const { db, file } = setup(t), item = task(db);
  updateItem(db, 'lead-a', item.id, 'done');
  approveItem(db, 'worker-b', item.id, 1);
  updateItem(db, 'worker-b', item.id, 'verified');
  db.close();
  const again = openDb(file);
  t.after(() => again.close());
  const [row] = listItems(again, { status: 'verified' });
  assert.deepEqual([row.id, row.verifier, row.approved_version], [item.id, 'worker-b', 1]);
});

test('a retried create makes one item, and the key cannot be reused for other work', t => {
  const { db } = setup(t);
  const send = title => createItem(db, 'prez', { title, assignee: 'lead-a', verifier: 'worker-b', idempotency_key: 'k1' });
  const first = send('Once');
  assert.equal(send('Once').id, first.id);
  code(() => send('Other'), 'conflict');
  assignItem(db, 'prez', first.id, 'lead-b');
  assert.equal(send('Once').id, first.id, 'a later hand-over does not break the retry');
  assert.equal(listItems(db).length, 1);
});

test('a stale writer is refused, and a refused verify leaves nothing behind', t => {
  const { db } = setup(t), item = task(db);
  updateItem(db, 'lead-a', item.id, 'done', 'first pass');
  code(() => updateItem(db, 'lead-a', item.id, 'blocked', '', 1), 'conflict');
  approveItem(db, 'worker-b', item.id, 2);
  const before = JSON.stringify([listItems(db), itemHistory(db, item.id)]);
  code(() => updateItem(db, 'worker-b', item.id, 'verified', 'and a note'), 'invalid');
  assert.equal(JSON.stringify([listItems(db), itemHistory(db, item.id)]), before);
});

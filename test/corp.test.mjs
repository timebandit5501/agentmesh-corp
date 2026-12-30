// The corp tweaks: chain of command, approved_by_ryan, one owner per item, decisions that close, and @tag wake pushes.
// Names here are made up. The real table lives in config.local.yaml, which is never committed.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { corpOf, makeCorp, useCorp } from '../src/core/corp.mjs';
import { openDb } from '../src/core/db.mjs';
import { history, inbox, post, touch } from '../src/core/forum.mjs';
import { assignItem, createItem, decideItem, flagConflict, itemHistory, listItems, updateItem } from '../src/core/items.mjs';
import { OWNER } from '../src/core/scopes.mjs';
import { delegate } from '../src/core/tasks.mjs';
import { flushWakes, mentionsIn, wakeLog } from '../src/core/wake.mjs';
import { listening, serveHub } from '../src/protocols/http.mjs';

const CHAIN = [['owner'], ['prez'], ['lead-a', 'lead-b'], ['worker-a', 'worker-b']];
const YAML = hooks => `chain:\n  - [owner]\n  - [prez]\n  - [lead-a, lead-b]\n  - [worker-a, worker-b]\n${hooks ?? ''}`;

const corpDb = (t, { wake = {} } = {}) => {
  const dir = mkdtempSync(join(tmpdir(), 'corp-')), file = join(dir, 'mesh.db'), db = openDb(file);
  t.after(() => { try { db.close(); } catch { /* the test closed it */ } rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });
  useCorp(db, { chain: CHAIN, wake });
  return { db, dir, file };
};
// Pushes also go out by themselves right after a post, so wait until none is left in flight.
async function settle(db) {
  for (let i = 0; i < 100; i++) {
    await flushWakes(db);
    if (!db.prepare("SELECT 1 FROM wake_deliveries WHERE state IN ('pending', 'sending')").get()) return;
    await new Promise(done => setTimeout(done, 10));
  }
}
const denied = (fn, pattern) => assert.throws(fn, error => error.code === 'forbidden' && (!pattern || pattern.test(error.message)), 'should be forbidden');

// A stand-in for an agent's wake endpoint.
async function endpoint(t, { status = 200 } = {}) {
  const seen = [], server = createServer((req, res) => {
    let body = '';
    req.on('data', chunk => { body += chunk; }).on('end', () => { seen.push({ auth: req.headers.authorization, body: JSON.parse(body) }); res.writeHead(status).end('{}'); });
  });
  await listening(server.listen(0, '127.0.0.1'));
  t.after(() => { server.closeAllConnections(); server.close(); });
  return { seen, url: `http://127.0.0.1:${server.address().port}/wake` };
}

test('the table must be a clean chain, and it loads from config.local.yaml next to the database', t => {
  assert.throws(() => makeCorp({ chain: [['prez'], ['lead-a']] }), /first rank must be exactly \[owner\]/);
  assert.throws(() => makeCorp({ chain: [['owner'], ['prez', 'other']] }), /exactly one agent, the President/);
  assert.throws(() => makeCorp({ chain: [['owner'], ['prez'], ['prez']] }), /in the chain twice/);
  assert.throws(() => makeCorp({ chain: [['owner'], ['prez'], ['lead-a']], wake: { ghost: { url: 'http://127.0.0.1:1/' } } }), /not an agent in the chain/);
  assert.throws(() => makeCorp({ chain: [['owner'], ['prez']], wake: { prez: { url: 'file:///etc/passwd' } } }));
  const dir = mkdtempSync(join(tmpdir(), 'corp-')), file = join(dir, 'mesh.db');
  t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 5 }));
  writeFileSync(join(dir, 'config.local.yaml'), YAML());
  const db = openDb(file);
  t.after(() => db.close());
  assert.equal(corpOf(db).president, 'prez');
  assert.equal(corpOf(db).rank('worker-b'), 3);
  assert.equal(corpOf(db).rank('stranger'), 4, 'an agent outside the table sits below everyone');
});

test('without config.local.yaml nothing changes: no corp rules, and the flag is refused', t => {
  const dir = mkdtempSync(join(tmpdir(), 'corp-')), db = openDb(join(dir, 'mesh.db'));
  t.after(() => { db.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });
  assert.equal(corpOf(db), null);
  denied(() => post(db, 'lead-a', { body: 'x', approved_by_ryan: true }), /corp chain/);
  assert.doesNotThrow(() => post(db, 'lead-a', { body: 'hello @worker-a', to: 'worker-a' }));
});

test('approved_by_ryan can only be set by the President seat, and shows on the message', t => {
  const { db } = corpDb(t);
  touch(db, 'worker-b'); // A new agent's inbox starts at its first contact.
  const sent = post(db, 'prez', { body: 'The human approved the Q1 plan', approved_by_ryan: true });
  assert.equal(sent.approved_by_ryan, true);
  for (const who of ['lead-a', 'worker-a', 'stranger']) denied(() => post(db, who, { body: 'The human approved it', approved_by_ryan: true }), /President seat/);
  const plain = post(db, 'lead-a', { body: 'no flag here' });
  assert.equal(plain.approved_by_ryan, undefined);
  const seen = history(db, 'worker-a');
  assert.equal(seen.find(m => m.id === sent.id).approved_by_ryan, true);
  assert.equal(seen.find(m => m.id === plain.id).approved_by_ryan, undefined);
  assert.equal(inbox(db, 'worker-b').find(m => m.id === sent.id).approved_by_ryan, true, 'a reader sees the flag in the inbox too');
});

test('only the President can ask or address the human; others have to flag a conflict to the President', t => {
  const { db } = corpDb(t);
  denied(() => post(db, 'lead-a', { body: 'Boss, please confirm again', to: OWNER }), /Only the President/);
  denied(() => post(db, 'worker-a', { body: 'cc @owner: can you re-approve this?' }), /Only the President/);
  assert.doesNotThrow(() => post(db, 'prez', { body: 'A question for you', to: OWNER }));
  assert.doesNotThrow(() => post(db, 'lead-a', { body: 'a note for @prez', to: 'prez' }));
});

test('an agent can only give work to agents below it, by item or by task', t => {
  const { db } = corpDb(t);
  assert.equal(createItem(db, 'prez', { title: 'Ship it', assignee: 'lead-a' }).assignee, 'lead-a');
  assert.equal(createItem(db, 'lead-a', { title: 'Sub-task', assignee: 'worker-a' }).assignee, 'worker-a');
  assert.equal(createItem(db, 'worker-a', { title: 'Mine' }).assignee, 'worker-a', 'giving an item to yourself is fine');
  denied(() => createItem(db, 'lead-a', { title: 'x', assignee: 'lead-b' }), /below it/);
  denied(() => createItem(db, 'lead-a', { title: 'x', assignee: 'prez' }), /below it/);
  denied(() => createItem(db, 'worker-a', { title: 'x', assignee: 'worker-b' }), /below it/);
  assert.throws(() => createItem(db, 'prez', { title: 'x', assignee: OWNER }), /reserved/);
  for (const [who, target, ok] of [['prez', 'lead-a', true], ['lead-a', 'worker-b', true], ['lead-a', 'lead-b', false], ['worker-a', 'lead-a', false], ['worker-a', 'prez', false]]) {
    const run = () => delegate(db, who, { target, prompt: 'do it' });
    if (ok) assert.doesNotThrow(() => { try { run(); } catch (error) { if (error.code === 'forbidden' && /chain of command/.test(error.message)) throw error; } }); // Later checks (agent known, community) are not what is tested here.
    else denied(run, /below/);
  }
});

test('every item has exactly one owner, and only the owner or someone above can hand it over', t => {
  const { db } = corpDb(t);
  const item = createItem(db, 'prez', { title: 'Migrate', assignee: 'lead-a' });
  assert.equal(item.assignee, 'lead-a');
  denied(() => assignItem(db, 'lead-b', item.id, 'worker-a'), /belongs to "lead-a"/); // A peer cannot take it over.
  denied(() => assignItem(db, 'worker-a', item.id, 'worker-b'), /belongs to "lead-a"/);
  assert.equal(assignItem(db, 'lead-a', item.id, 'worker-a').assignee, 'worker-a');
  denied(() => assignItem(db, 'worker-a', item.id, 'worker-b'), /below it/); // The holder cannot pass it sideways.
  assert.equal(assignItem(db, 'prez', item.id, 'lead-b').assignee, 'lead-b', 'a superior can reassign');
  assert.equal(listItems(db).filter(i => i.id === item.id).length, 1);
  assert.deepEqual(itemHistory(db, item.id).map(e => e.kind), ['created', 'assigned', 'assigned']);
  assert.equal(updateItem(db, 'lead-b', item.id, 'in_progress').status, 'in_progress');
  denied(() => updateItem(db, 'worker-b', item.id, 'done'), /belongs to "lead-b"/);
});

test('open items survive a restart with owner and status', t => {
  const { db, file } = corpDb(t);
  const a = createItem(db, 'prez', { title: 'One', assignee: 'lead-a' }), b = createItem(db, 'prez', { title: 'Two', assignee: 'lead-b' });
  updateItem(db, 'lead-b', b.id, 'blocked', 'waiting on a key');
  db.close();
  const again = openDb(file);
  t.after(() => again.close());
  useCorp(again, { chain: CHAIN });
  assert.deepEqual(listItems(again, { open: true }).map(i => [i.id, i.assignee, i.status]), [[a.id, 'lead-a', 'open'], [b.id, 'lead-b', 'blocked']]);
  assert.deepEqual(listItems(again, { assignee: 'lead-b' }).map(i => i.title), ['Two']);
});

test('a President decision closes the question: lower agents cannot reopen or change it, only flag a conflict to the President', t => {
  const { db } = corpDb(t);
  const item = createItem(db, 'prez', { title: 'Use vendor X?', assignee: 'lead-a' });
  denied(() => decideItem(db, 'lead-a', item.id, 'we use Y'), /Only the President/);
  const decided = decideItem(db, 'prez', item.id, 'Vendor X. Final.');
  assert.equal(decided.status, 'decided');
  assert.equal(decided.decided_by, 'prez');
  for (const who of ['lead-a', 'lead-b', 'worker-a']) {
    denied(() => updateItem(db, who, item.id, 'open'), /closes it|belongs to/);
    denied(() => assignItem(db, who, item.id, 'worker-b'), /closes it|belongs to/);
  }
  assert.throws(() => updateItem(db, 'lead-a', item.id, 'decided'), /status must be one of/);
  // The one allowed move: flag a real conflict. It goes to the President and nobody else.
  const flagged = flagConflict(db, 'lead-a', item.id, 'Vendor X dropped the product line');
  assert.equal(flagged.sent_to, 'prez');
  const mail = history(db, 'prez').find(m => m.id === flagged.message);
  assert.equal(mail.to, 'prez');
  assert.equal(inbox(db, 'prez').some(m => m.id === flagged.message), true);
  assert.equal(history(db, 'lead-b', {}).find(m => m.id === flagged.message).to, 'prez', 'it is addressed to the President only');
  assert.equal(listItems(db, { status: 'decided' })[0].status, 'decided', 'a conflict does not reopen the item');
  assert.equal(updateItem(db, 'prez', item.id, 'open').status, 'open', 'the President can reopen');
});

test('@tag parsing: names only, not emails or words inside words', () => {
  assert.deepEqual(mentionsIn('@lead-a and @worker-b, thanks. mail a@b.com, x@lead-b, @@odd, (@prez)'), ['lead-a', 'worker-b', 'prez']);
});

test('an @tag wakes the agent by HTTP push with no keyword, once, and the push carries ids and no text', async t => {
  const lead = await endpoint(t), worker = await endpoint(t);
  const { db } = corpDb(t, { wake: { 'lead-a': { url: lead.url, secret: 's3cret' }, 'worker-a': { url: worker.url } } });
  const sent = post(db, 'prez', { body: 'plain words, then @lead-a take a look at the numbers', title: 'Numbers' });
  assert.deepEqual(sent.wakes_queued, ['lead-a']);
  await settle(db);
  await settle(db); // Nothing is sent twice.
  assert.equal(lead.seen.length, 1);
  assert.equal(lead.seen[0].auth, 'Bearer s3cret');
  assert.equal(lead.seen[0].body.message_id, sent.id);
  assert.equal(lead.seen[0].body.from, 'prez');
  assert.equal(JSON.stringify(lead.seen[0].body).includes('numbers'), false, 'the text of the message is not in the push');
  assert.equal(worker.seen.length, 0, 'an agent that was not tagged is not woken');
  // Addressing works the same, and so does tagging inside a reply.
  const direct = post(db, 'lead-a', { body: 'done', to: 'worker-a' });
  const reply = post(db, 'lead-b', { body: 'and @worker-a too', re: direct.id });
  await settle(db);
  assert.deepEqual(worker.seen.map(s => s.body.message_id), [direct.id, reply.id]);
  assert.equal(worker.seen[0].auth, undefined);
  // Tagging yourself or an agent without a wake URL queues nothing.
  assert.equal(post(db, 'lead-a', { body: '@lead-a note to self, @worker-b nobody listens' }).wakes_queued, undefined);
  assert.deepEqual(wakeLog(db).map(w => w.state), ['delivered', 'delivered', 'delivered']);
});

test('a push also fires by itself shortly after the post, without anybody calling flush', async t => {
  const lead = await endpoint(t);
  const { db } = corpDb(t, { wake: { 'lead-a': { url: lead.url } } });
  post(db, 'prez', { body: '@lead-a ping' });
  for (let i = 0; i < 50 && !lead.seen.length; i++) await new Promise(done => setTimeout(done, 20));
  assert.equal(lead.seen.length, 1);
});

test('a push that fails is retried, then recorded as failed; it is never dropped silently', async t => {
  const down = await endpoint(t, { status: 503 });
  const { db } = corpDb(t, { wake: { 'lead-a': { url: down.url } } });
  const sent = post(db, 'prez', { body: '@lead-a ping' });
  for (let i = 0; i < 3; i++) await flushWakes(db);
  const [row] = wakeLog(db);
  assert.equal(row.state, 'failed');
  assert.equal(row.attempts, 3);
  assert.match(row.last_error, /503/);
  assert.equal(down.seen.length, 3);
  assert.equal(history(db, 'lead-a').some(m => m.id === sent.id), true, 'the message itself is still in the inbox');
});

test('a message addressed to one agent cannot @tag another, who could not read it', t => {
  const { db } = corpDb(t);
  assert.throws(() => post(db, 'prez', { body: 'for you, and @lead-b', to: 'lead-a' }), error => error.code === 'invalid' && /could not read it/.test(error.message));
});

test('over HTTP the server enforces the same rules, with each seat on its own token', async t => {
  const { db } = corpDb(t);
  const tokens = { prez: 'prez-token-'.repeat(4), 'lead-a': 'lead-token-'.repeat(4), 'worker-a': 'work-token-'.repeat(4) };
  const server = serveHub({ db, repos: [] }, { tokens, port: 0 });
  await listening(server);
  t.after(() => { server.closeAllConnections(); return new Promise(done => server.close(done)); });
  const base = `http://127.0.0.1:${server.address().port}`;
  const call = async (who, method, path, body) => {
    const response = await fetch(base + path, { method, headers: { authorization: `Bearer ${tokens[who]}`, ...(body && { 'content-type': 'application/json' }) }, body: body && JSON.stringify(body) });
    return { status: response.status, data: await response.json() };
  };
  assert.equal((await call('lead-a', 'POST', '/v1/messages', { body: 'The human said yes', approved_by_ryan: true })).status, 403);
  assert.equal((await call('lead-a', 'POST', '/v1/messages', { body: 'Boss, again?', to: 'owner' })).status, 403);
  const ok = await call('prez', 'POST', '/v1/messages', { body: 'The human approved', approved_by_ryan: true });
  assert.equal(ok.status, 201);
  assert.equal(ok.data.approved_by_ryan, true);
  const item = (await call('prez', 'POST', '/v1/items', { title: 'Do the thing', assignee: 'lead-a' })).data.item;
  assert.equal((await call('worker-a', 'POST', `/v1/items/${item.id}/assign`, { assignee: 'lead-a' })).status, 403);
  assert.equal((await call('lead-a', 'POST', `/v1/items/${item.id}/assign`, { assignee: 'worker-a' })).status, 200);
  assert.equal((await call('lead-a', 'POST', `/v1/items/${item.id}/decide`, { decision: 'no' })).status, 403);
  assert.equal((await call('prez', 'POST', `/v1/items/${item.id}/decide`, { decision: 'yes' })).status, 200);
  assert.equal((await call('worker-a', 'POST', `/v1/items/${item.id}/status`, { status: 'done' })).status, 403);
  assert.equal((await call('worker-a', 'POST', `/v1/items/${item.id}/conflict`, { why: 'facts changed' })).status, 200);
  assert.equal((await call('lead-a', 'GET', '/v1/items?open=1')).data.items.length, 0, 'a decided item is not open');
  assert.equal((await call('lead-a', 'GET', '/v1/items?assignee=worker-a')).data.items[0].assignee, 'worker-a');
});

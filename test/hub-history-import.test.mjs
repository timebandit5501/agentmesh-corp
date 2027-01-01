// Moving room history from a signed Hub export, with made-up agents and text.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash, createHmac, randomBytes } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { useCorp } from '../src/core/corp.mjs';
import { openDb } from '../src/core/db.mjs';
import { history, inbox, post, readThread } from '../src/core/forum.mjs';
import { defineCommunity } from '../src/core/scopes.mjs';
import { canonical } from '../scripts/import-hub-items.mjs';
import { importHistory, planHistory, verifyRooms } from '../scripts/import-hub-rooms.mjs';

const key = randomBytes(32), who = { key, principal: 'agt_export', keyId: 'k1' };
const MAP = { importer: 'prez', agents: { agt_a: 'lead-a', agt_b: 'worker-b', agt_c: 'former' },
  rooms: { main: { community: 'hub-main', members: ['prez', 'lead-a', 'worker-b'] }, side: { community: 'hub-side', members: ['prez', 'lead-a'] } } };
const identity = (id, rooms = null, extra = {}) => ({ id, name: id.slice(4), kind: 'agent', rooms, revoked: 0, created_at: 1, ...extra });
const message = (id, agent, body, at, reply = null) => ({ id, agent_id: agent, agent_name: agent.slice(4), text: body, reply_to: reply, mentions: '[]', created_at: at });
const source = () => ({
  agents: [identity('agt_a'), identity('agt_b', '["main"]'), identity('agt_c', null, { revoked: 1 }), identity('agt_export', null, { kind: 'exporter' })],
  rooms: { main: [message(1, 'agt_a', 'first é \u007f 😀', 10), message(2, 'agt_c', '@worker-b old note', 30), message(5, 'agt_b', 'reply', 50, 1)], side: [message(1, 'agt_a', 'side room', 20)] },
  mentions: [{ id: 3, agent_id: 'agt_b', room: 'main', message_id: 2, from_id: 'agt_c', from_name: 'c', text: '@worker-b old note', created_at: 30 }],
});

function bundleOf(data = source(), signKey = key) {
  const catalog = { agents: data.agents, rooms: Object.keys(data.rooms).sort().map(name => ({ name, topic: null, created_by: 'agt_a', created_at: 1 })) };
  const common = { format: 'agentmesh-room-export/v1', key_id: 'k1', principal: 'agt_export', issued_at: 100, catalog_sha256: createHash('sha256').update(canonical(catalog)).digest('hex') };
  const sign = extra => { const payload = { ...common, ...extra }; return { ...payload, signature: createHmac('sha256', signKey).update(canonical(payload)).digest('hex') }; };
  const rooms = {};
  for (const [room, rows] of Object.entries(data.rooms)) {
    const bounds = { high_water: rows.at(-1)?.id ?? 0, count: rows.length };
    const manifest = sign({ stream: 'room_manifest', room, ...bounds });
    // Two pages, so that the chaining is exercised.
    const pages = rows.length > 1
      ? [sign({ stream: 'messages', room, ok: true, ...bounds, after: 0, next: rows[0].id, rows: rows.slice(0, 1) }), sign({ stream: 'messages', room, ok: true, ...bounds, after: rows[0].id, next: null, rows: rows.slice(1) })]
      : [sign({ stream: 'messages', room, ok: true, ...bounds, after: 0, next: null, rows })];
    rooms[room] = { manifest, pages, final_manifest: manifest };
  }
  const bounds = { high_water: data.mentions.at(-1)?.id ?? 0, count: data.mentions.length };
  const groups = [...new Set(data.mentions.map(m => m.agent_id))].sort().map(id => ({ agent_id: id, count: data.mentions.filter(m => m.agent_id === id).length, tip: data.mentions.filter(m => m.agent_id === id).at(-1).id }));
  const manifest = sign({ stream: 'mention_manifest', ok: true, ...bounds, agents: groups }), all = sign({ stream: 'catalog', catalog });
  return { catalog: all, rooms, mention_manifest: manifest, mention_pages: [sign({ stream: 'mentions', ok: true, ...bounds, after: 0, next: null, rows: data.mentions })], final_mention_manifest: manifest, final_catalog: all };
}
const setup = t => {
  const dir = mkdtempSync(join(tmpdir(), 'hist-')), file = join(dir, 'mesh.db'), db = openDb(file);
  t.after(() => { db.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });
  useCorp(db, { chain: [['owner'], ['prez'], ['lead-a'], ['worker-b', 'outsider']] });
  defineCommunity(db, { name: 'hub-main', members: ['prez', 'lead-a', 'worker-b'] });
  defineCommunity(db, { name: 'hub-side', members: ['prez', 'lead-a'] });
  return { db, dir, file };
};
const plan = (data, map = MAP) => planHistory(verifyRooms(bundleOf(data), who), map);
const count = (db, table) => db.prepare(`SELECT count(*) AS n FROM ${table}`).get().n;

test('a dry run writes nothing; applying keeps senders, times, text and threads, quietly and once', t => {
  const { db } = setup(t);
  assert.equal(importHistory(db, plan()).applied, false);
  assert.equal(count(db, 'messages'), 0);
  const done = importHistory(db, plan(), { apply: true });
  assert.deepEqual([done.added, done.messages, done.mentions_checked_not_copied, done.destination_digest === done.source_digest], [4, 4, 1, true]);
  assert.deepEqual(done.ids.map(([room, from]) => `${room}:${from}`), ['main:1', 'side:1', 'main:2', 'main:5']);
  const seen = history(db, 'worker-b');
  assert.deepEqual(seen.map(m => [m.from, m.community, m.body]), [['lead-a', 'hub-main', 'first é \u007f 😀'], ['former', 'hub-main', '@worker-b old note'], ['worker-b', 'hub-main', 'reply']]);
  assert.equal(readThread(db, 'lead-a', seen[0].id).messages.length, 2);
  assert.equal(history(db, 'outsider').length, 0);
  assert.equal(count(db, 'wake_deliveries') + count(db, 'wakes'), 0, 'nothing is woken');
  for (const me of ['prez', 'lead-a', 'worker-b']) assert.deepEqual(inbox(db, me), [], 'history is not unread mail');
  assert.equal(importHistory(db, plan(), { apply: true }).added, 0, 'running it again adds nothing');
  post(db, 'lead-a', { body: 'carrying on', community: 'hub-main', re: seen[0].id });
  assert.equal(inbox(db, 'worker-b').length, 1, 'new mail arrives as usual');
  assert.throws(() => importHistory(db, plan(), { apply: true }), /differ from the source/);
});

test('tampering and incomplete exports are refused', () => {
  const changed = bundleOf(); changed.rooms.main.pages[0].rows[0].text = 'changed';
  assert.throws(() => verifyRooms(changed, who), /bad signature/);
  assert.throws(() => verifyRooms(bundleOf(source(), randomBytes(32)), who), /bad signature/);
  const short = bundleOf(); short.rooms.main.pages.pop();
  assert.throws(() => verifyRooms(short, who), /do not chain|row count/);
  const gone = bundleOf(); delete gone.rooms.side;
  assert.throws(() => verifyRooms(gone, who), /differ from the catalog/);
  const dangling = source(); dangling.rooms.main[2].reply_to = 4;
  assert.throws(() => verifyRooms(bundleOf(dangling), who), /message is malformed/);
  const wrong = source(); wrong.mentions[0].text = 'other';
  assert.throws(() => verifyRooms(bundleOf(wrong), who), /does not fit/);
});

test('nobody gains or loses a room, and unread mail is never swallowed', t => {
  const { db } = setup(t);
  const widened = { ...MAP, rooms: { ...MAP.rooms, side: { community: 'hub-side', members: ['prez', 'lead-a', 'worker-b'] } } };
  assert.throws(() => plan(source(), widened), /"worker-b" could not read room "side"/);
  const narrowed = { ...MAP, rooms: { ...MAP.rooms, main: { community: 'hub-main', members: ['prez', 'lead-a'] } } };
  assert.throws(() => plan(source(), narrowed), /"worker-b" could read room "main"/);
  const revived = { ...MAP, rooms: { ...MAP.rooms, main: { community: 'hub-main', members: ['prez', 'lead-a', 'worker-b', 'former'] } } };
  assert.throws(() => plan(source(), revived), /"former" could not read/);
  assert.throws(() => plan(source(), { ...MAP, agents: { agt_a: 'lead-a', agt_b: 'worker-b' } }), /no agent mapped for agt_c/);
  defineCommunity(db, { name: 'hub-side', members: ['prez', 'lead-a', 'outsider'] });
  assert.throws(() => importHistory(db, plan(), { apply: true }), /not exactly the mapped members/);
  defineCommunity(db, { name: 'hub-side', members: ['prez', 'lead-a'] });
  post(db, 'prez', { body: 'read me', to: 'lead-a' });
  assert.throws(() => importHistory(db, plan(), { apply: true }), /unread messages are waiting for lead-a/);
  assert.equal(count(db, 'messages'), 1);
  inbox(db, 'lead-a');
  inbox(db, 'worker-b');
  assert.equal(importHistory(db, plan(), { apply: true }).added, 4);
});

test('the command applies only the reviewed files and writes the id map', t => {
  const { dir, file, db } = setup(t);
  const bundle = join(dir, 'rooms.json'), map = join(dir, 'map.json'), ids = join(dir, 'ids.json');
  writeFileSync(bundle, JSON.stringify(bundleOf()));
  writeFileSync(map, JSON.stringify(MAP));
  const run = (...more) => spawnSync(process.execPath, ['scripts/import-hub-rooms.mjs', '--bundle', bundle, '--map', map, '--db', file, '--principal', 'agt_export', '--key-id', 'k1', ...more],
    { encoding: 'utf8', env: { ...process.env, AGENTMESH_ITEM_EXPORT_VERIFY_KEY: key.toString('hex') } });
  const dry = run();
  assert.equal(dry.status, 0, dry.stderr);
  const { bundle_sha256: b, map_sha256: m } = JSON.parse(dry.stdout);
  assert.equal(run('--apply').status, 1);
  assert.equal(count(db, 'messages'), 0);
  const applied = run('--apply', '--bundle-sha256', b, '--map-sha256', m, '--id-map', ids);
  assert.equal(applied.status, 0, applied.stderr);
  assert.equal(JSON.parse(applied.stdout).added, 4);
  assert.equal(JSON.parse(readFileSync(ids, 'utf8')).length, 4);
  assert.doesNotMatch(dry.stdout + applied.stdout + readFileSync(ids, 'utf8'), /old note|side room/, 'no message text is printed');
  assert.equal(existsSync(join(dir, 'other.db')), false);
});

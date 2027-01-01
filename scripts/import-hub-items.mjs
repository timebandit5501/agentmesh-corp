#!/usr/bin/env node
// Moves tasks from a signed agent-hub item export (format agentmesh-item-export/v1) into an AgentMesh database.
// Without --apply it only checks and reports. It is all or nothing, it never wakes anybody or posts a message, and it prints no task text.
//
//   AGENTMESH_ITEM_EXPORT_VERIFY_KEY=<hex> node scripts/import-hub-items.mjs --bundle b.json --map map.json --db mesh.db --principal <id> --key-id <id> [--apply]
//
// map.json: { "importer": "<agent>", "agents": { "<hub agent id>": "<agent>" }, "rooms": { "<hub room>": "<restricted community>" } }
// Every task keeps its version, approvals and history. Its note and due date go into the body, because tasks here have no due date field.
import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { pathToFileURL } from 'node:url';
import { openDb, tx } from '../src/core/db.mjs';
import { assertAgent } from '../src/core/scopes.mjs';

const STREAMS = ['items', 'approvals', 'events'];
const STATUSES = ['open', 'in_progress', 'blocked', 'done', 'verified', 'cancelled'];

/** The same bytes as the exporter signs: sorted keys, ASCII only. */
export const canonical = value => {
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (value && typeof value === 'object') return `{${Object.keys(value).sort().map(k => `${canonical(k)}:${canonical(value[k])}`).join(',')}}`;
  return JSON.stringify(value).replace(/[\u007f-\uffff]/g, c => `\\u${c.charCodeAt(0).toString(16).padStart(4, '0')}`);
};
const digest = value => createHash('sha256').update(canonical(value)).digest('hex');
const need = (ok, why) => { if (!ok) throw new Error(why); };

/** Checks every signature and that the pages form one complete snapshot. Returns the three streams. */
export function verifyBundle(bundle, { key, principal, keyId }) {
  const signed = page => {
    const { signature, ...payload } = page ?? {};
    const want = createHmac('sha256', key).update(canonical(payload)).digest('hex');
    need(typeof signature === 'string' && signature.length === want.length && timingSafeEqual(Buffer.from(signature), Buffer.from(want)), 'a page has a bad signature');
    need(payload.format === 'agentmesh-item-export/v1' && payload.ok === true && payload.principal === principal && payload.key_id === keyId, 'a page is from another format, principal or key');
    return payload;
  };
  const first = signed(bundle.manifest), last = signed(bundle.final_manifest);
  const same = page => page.revision === first.revision && canonical(page.counts) === canonical(first.counts);
  need(first.stream === 'manifest' && last.stream === 'manifest' && same(last), 'the source changed during the export');
  const streams = {};
  for (const stream of STREAMS) {
    const pages = bundle.pages?.[stream];
    need(Array.isArray(pages) && pages.length > 0, `no ${stream} pages`);
    let after = null;
    streams[stream] = pages.flatMap((raw, index) => {
      const page = signed(raw);
      need(same(page) && page.stream === stream && canonical(page.after) === canonical(after) && (index < pages.length - 1) === (page.next !== null), `the ${stream} pages do not chain`);
      after = page.next;
      return page.rows;
    });
    need(streams[stream].length === first.counts[stream], `${stream} count differs from the manifest`);
  }
  need(new Set(streams.items.map(i => i.id)).size === streams.items.length, 'a task id appears twice');
  return streams;
}

/** What each task must look like here. Throws with every problem at once, as ids and names only. */
export function plan(streams, map) {
  const problems = new Set(), ids = new Set(streams.items.map(i => i.id));
  const agent = hubId => map.agents?.[hubId] ?? (problems.add(`no agent mapped for ${hubId}`), hubId);
  const tasks = streams.items.map(item => {
    if (!/^itm_[A-Za-z0-9_-]{1,100}$/.test(item.id)) problems.add('a task has a malformed id');
    if (!STATUSES.includes(item.status)) problems.add(`${item.id} has an unknown status`);
    const owner = agent(item.owner_id), verifier = agent(item.verifier_id);
    if (owner === verifier) problems.add(`${item.id} maps owner and verifier to the same agent`);
    const community = map.rooms?.[item.room];
    if (!community) problems.add(`no community mapped for room of ${item.id}`);
    const approvals = streams.approvals.filter(a => a.item_id === item.id).map(a => {
      if (a.approver_id !== item.verifier_id || a.version > item.version) problems.add(`${item.id} has an approval that does not fit it`);
      return { version: a.version, approver: verifier, at: a.created_at };
    });
    if (item.status === 'verified' && !approvals.some(a => a.version === item.version)) problems.add(`${item.id} is verified without an approval of its version`);
    const due = Number.isFinite(item.due_at) ? new Date(item.due_at).toISOString() : 'none';
    return { source: item.id, title: item.title, body: `${item.note ? `${item.note}\n\n` : ''}Due: ${due}\nMoved from Agent Hub ${item.id}`, owner, verifier, community,
      status: item.status === 'verified' ? 'done' : item.status, version: item.version, verified_version: item.status === 'verified' ? item.version : null,
      created_at: item.created_at, updated_at: item.updated_at, approvals,
      events: streams.events.filter(e => e.item_id === item.id).map(e => ({ at: e.created_at, actor: map.agents?.[e.actor_id] ?? e.actor_name, kind: `hub:${e.action}`, detail: `v${e.version} ${e.detail ?? ''}`.trimEnd() })) };
  });
  if ([...streams.approvals, ...streams.events].some(row => !ids.has(row.item_id))) problems.add('an approval or event belongs to no exported task');
  need(!problems.size, `not importable:\n  ${[...problems].join('\n  ')}`);
  return tasks;
}

/** Writes the tasks in one transaction, reads them back, and refuses to keep anything that differs from the plan. */
export function importTasks(db, tasks, { importer, apply = false }) {
  assertAgent(importer);
  const member = db.prepare('SELECT 1 FROM agent_communities WHERE agent = ? AND community = ?');
  const closed = db.prepare('SELECT 1 FROM communities WHERE name = ? AND restricted = 1');
  const problems = new Set();
  for (const t of tasks) {
    if (!closed.get(t.community)) problems.add(`community "${t.community}" is missing or not restricted`);
    for (const who of [t.owner, t.verifier]) if (!member.get(who, t.community)) problems.add(`"${who}" is not a member of "${t.community}"`);
  }
  need(!problems.size, `not importable:\n  ${[...problems].join('\n  ')}`);
  const find = db.prepare('SELECT * FROM items WHERE creator = ? AND idempotency_key = ?');
  const read = source => {
    const row = find.get(importer, `hub:${source}`);
    return row && { source, title: row.title, body: row.body, owner: row.owner, verifier: row.verifier, community: row.community, status: row.status, version: row.version,
      verified_version: row.verified_version, created_at: row.created_at, updated_at: row.updated_at,
      approvals: db.prepare('SELECT version, approver, at FROM item_approvals WHERE item_id = ? ORDER BY version').all(row.id).map(a => ({ ...a })),
      events: db.prepare('SELECT at, actor, kind, detail FROM item_events WHERE item_id = ? ORDER BY id').all(row.id).map(e => ({ ...e })) };
  };
  const sorted = tasks.map(t => ({ ...t, approvals: [...t.approvals].sort((a, b) => a.version - b.version) }));
  const report = { tasks: tasks.length, approvals: tasks.reduce((n, t) => n + t.approvals.length, 0), events: tasks.reduce((n, t) => n + t.events.length, 0), source_digest: digest(sorted) };
  const write = () => {
    let added = 0;
    for (const t of sorted) {
      const existing = read(t.source);
      if (existing) { need(digest(existing) === digest(t), `${t.source} is already here and differs; import into a fresh database`); continue; }
      const id = Number(db.prepare(`INSERT INTO items (title, body, owner, creator, verifier, community, status, version, verified_version, idempotency_key, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`).run(t.title, t.body, t.owner, importer, t.verifier, t.community, t.status, t.version, t.verified_version, `hub:${t.source}`, t.created_at, t.updated_at).lastInsertRowid);
      for (const a of t.approvals) db.prepare('INSERT INTO item_approvals (item_id, version, approver, at) VALUES (?, ?, ?, ?)').run(id, a.version, a.approver, a.at);
      for (const e of t.events) db.prepare('INSERT INTO item_events (item_id, at, actor, kind, detail) VALUES (?, ?, ?, ?, ?)').run(id, e.at, e.actor, e.kind, e.detail);
      added++;
    }
    const back = sorted.map(t => read(t.source));
    need(digest(back) === report.source_digest, 'what was written differs from the source');
    return { ...report, added, destination_digest: digest(back) };
  };
  return apply ? { applied: true, ...tx(db, write) } : { applied: false, ...report };
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const { values } = parseArgs({ options: { bundle: { type: 'string' }, map: { type: 'string' }, db: { type: 'string' }, principal: { type: 'string' }, 'key-id': { type: 'string' }, apply: { type: 'boolean', default: false } } });
  const key = Buffer.from(process.env.AGENTMESH_ITEM_EXPORT_VERIFY_KEY ?? '', 'hex');
  if (!values.bundle || !values.map || !values.db || !values.principal || !values['key-id'] || key.length < 32) {
    console.error('Usage: AGENTMESH_ITEM_EXPORT_VERIFY_KEY=<hex> node scripts/import-hub-items.mjs --bundle b.json --map map.json --db mesh.db --principal <id> --key-id <id> [--apply]');
    process.exit(2);
  }
  try {
    const streams = verifyBundle(JSON.parse(readFileSync(values.bundle, 'utf8')), { key, principal: values.principal, keyId: values['key-id'] });
    const map = JSON.parse(readFileSync(values.map, 'utf8')), tasks = plan(streams, map);
    const db = openDb(values.db);
    try { console.log(JSON.stringify(importTasks(db, tasks, { importer: map.importer, apply: values.apply }), null, 2)); } finally { db.close(); }
  } catch (error) {
    console.error(error instanceof SyntaxError ? 'A file is not valid JSON' : error.message);
    process.exit(1);
  }
}

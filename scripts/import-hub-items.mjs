#!/usr/bin/env node
// Moves tasks from a signed agent-hub item export (format agentmesh-item-export/v1) into an AgentMesh database.
// Without --apply it opens the database read only, and checks and reports. The database must exist already, at this schema version. It is all or nothing, it never wakes anybody or posts a message, and it prints no task text.
//
//   AGENTMESH_ITEM_EXPORT_VERIFY_KEY=<hex> node scripts/import-hub-items.mjs --bundle b.json --map map.json --db mesh.db --principal <id> --key-id <id> [--apply]
// --apply also needs --bundle-sha256 and --map-sha256, as printed by the dry run that was reviewed.
//
// map.json: { "importer": "<agent>", "agents": { "<hub agent id>": "<agent>" },
//             "rooms": { "<hub room>": { "community": "<restricted community>", "members": ["<agent>", ...] } } }
// "members" is the operator's statement of who can read that room on the Hub; the export holds no room access, so it cannot be checked
// against the Hub here. The community's members must be exactly that list. No two Hub agents or rooms may share a target.
// Every task keeps its version, approvals and history. Its note and due date go into the body, because tasks here have no due date field.
import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { pathToFileURL } from 'node:url';
import { MIGRATIONS, openDb, tx } from '../src/core/db.mjs';
import { OWNER, SYSTEM, assertAgent } from '../src/core/scopes.mjs';
import { DatabaseSync } from '../src/core/sqlite.mjs';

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

const int = (x, min = 0) => Number.isSafeInteger(x) && x >= min;
const text = x => typeof x === 'string';
const keys = (x, names) => x !== null && typeof x === 'object' && !Array.isArray(x) && Object.keys(x).sort().join() === names.split(' ').sort().join();
const itemId = x => text(x) && /^itm_[A-Za-z0-9_-]{1,100}$/.test(x);
const FIELDS = {
  items: 'id title owner_id owner_name verifier_id verifier_name due_at room status version note created_at updated_at created_by',
  approvals: 'item_id version approver_id created_at',
  events: 'id item_id version actor_id actor_name action detail created_at',
};
const CURSOR = { items: r => ({ id: r.id }), approvals: r => ({ id: r.item_id, version: r.version }), events: r => ({ event_id: r.id }) };
const after = (stream, a, b) => stream === 'events' ? b.id > a.id : stream === 'items' ? b.id > a.id : b.item_id > a.item_id || (b.item_id === a.item_id && b.version > a.version);
const ROW = {
  items: r => itemId(r.id) && ['title', 'owner_id', 'owner_name', 'verifier_id', 'verifier_name', 'created_by', 'room'].every(k => text(r[k])) && (r.note === null || text(r.note)) && STATUSES.includes(r.status)
    && r.owner_id !== r.verifier_id && int(r.created_at) && int(r.updated_at) && int(r.due_at),
  approvals: r => itemId(r.item_id) && text(r.approver_id) && int(r.created_at),
  events: r => int(r.id, 1) && itemId(r.item_id) && ['actor_id', 'actor_name', 'action'].every(k => text(r[k])) && (r.detail === null || text(r.detail)) && int(r.created_at),
};

/** Checks every signature, every row and that the pages form one complete snapshot, as strictly as the exporter's own verifier. Returns the three streams. */
export function verifyBundle(bundle, { key, principal, keyId }) {
  need(keys(bundle, 'manifest pages final_manifest') && keys(bundle.pages, STREAMS.join(' ')), 'the bundle has missing or extra parts');
  const signed = page => {
    need(keys(page, 'format key_id principal issued_at ok revision counts stream after next rows signature'), 'a page has missing or extra fields');
    const { signature, ...payload } = page;
    const want = createHmac('sha256', key).update(canonical(payload)).digest('hex');
    need(text(signature) && signature.length === want.length && timingSafeEqual(Buffer.from(signature), Buffer.from(want)), 'a page has a bad signature');
    need(payload.format === 'agentmesh-item-export/v1' && payload.ok === true && payload.principal === principal && payload.key_id === keyId, 'a page is from another format, principal or key');
    need(int(payload.revision) && int(payload.issued_at) && keys(payload.counts, STREAMS.join(' ')) && STREAMS.every(s => int(payload.counts[s])) && Array.isArray(payload.rows), 'a page is malformed');
    return payload;
  };
  const first = signed(bundle.manifest), last = signed(bundle.final_manifest);
  const same = page => page.revision === first.revision && canonical(page.counts) === canonical(first.counts);
  for (const m of [first, last]) need(m.stream === 'manifest' && m.after === null && m.next === null && m.rows.length === 0, 'a manifest is malformed');
  need(same(last) && last.issued_at >= first.issued_at, 'the source changed during the export');
  const streams = {};
  for (const stream of STREAMS) {
    const pages = bundle.pages[stream];
    need(Array.isArray(pages) && pages.length > 0, `no ${stream} pages`);
    let cursor = null, prior = null;
    streams[stream] = pages.flatMap((raw, index) => {
      const page = signed(raw), end = index === pages.length - 1;
      need(same(page) && page.stream === stream && canonical(page.after) === canonical(cursor) && page.rows.length <= 100 && page.issued_at >= first.issued_at && page.issued_at <= last.issued_at,
        `the ${stream} pages do not chain`);
      for (const row of page.rows) {
        need(keys(row, FIELDS[stream]) && int(row.version, 1) && ROW[stream](row), `a ${stream} row is malformed`);
        need(!prior || after(stream, prior, row), `the ${stream} rows repeat or are out of order`);
        prior = row;
      }
      cursor = page.next;
      need(end ? cursor === null : page.rows.length > 0 && canonical(cursor) === canonical(CURSOR[stream](page.rows.at(-1))), `the ${stream} pages do not chain`);
      return page.rows;
    });
    need(streams[stream].length === first.counts[stream], `${stream} count differs from the manifest`);
  }
  need((streams.events.at(-1)?.id ?? 0) === first.revision, 'the events do not reach the snapshot revision');
  const items = new Map(streams.items.map(i => [i.id, i]));
  for (const row of [...streams.approvals, ...streams.events]) need(row.version <= items.get(row.item_id)?.version, 'an approval or event fits no exported task');
  return streams;
}

/** What each task must look like here. Throws with every problem at once, as ids and names only. */
export function plan(streams, map) {
  const problems = new Set();
  const once = (values, what) => { if (new Set(values).size !== values.length) problems.add(`two Hub ${what} map to the same target`); };
  once(Object.values(map.agents ?? {}), 'agents');
  // Every name in the map, used or not. "owner" and the hub's own name are refused here, because the hub puts both in every community.
  for (const name of [...Object.values(map.agents ?? {}), ...Object.values(map.rooms ?? {}).flatMap(r => Array.isArray(r?.members) ? r.members : [])]) {
    try { assertAgent(name); } catch (error) { problems.add(error.message); }
  }
  once(Object.values(map.rooms ?? {}).map(r => r?.community), 'rooms');
  const agent = hubId => map.agents?.[hubId] ?? (problems.add(`no agent mapped for ${hubId}`), hubId);
  const tasks = streams.items.map(item => {
    const owner = agent(item.owner_id), verifier = agent(item.verifier_id);
    const room = map.rooms?.[item.room];
    if (!room?.community || !Array.isArray(room.members)) problems.add(`no community and members mapped for room of ${item.id}`);
    const approvals = streams.approvals.filter(a => a.item_id === item.id).map(a => {
      // An earlier version may have had another verifier. That approval is kept as history; it approves nothing now.
      if (a.version === item.version && a.approver_id !== item.verifier_id) problems.add(`${item.id} has a current approval by somebody who is not its verifier`);
      return { version: a.version, approver: agent(a.approver_id), at: a.created_at };
    });
    if (item.status === 'verified' && !approvals.some(a => a.version === item.version)) problems.add(`${item.id} is verified without an approval of its version`);
    const due = new Date(item.due_at).toISOString();
    return { source: item.id, title: item.title, body: `${item.note ? `${item.note}\n\n` : ''}Due: ${due}\nMoved from Agent Hub ${item.id}`, owner, verifier, community: room?.community, members: room?.members,
      status: item.status === 'verified' ? 'done' : item.status, version: item.version, verified_version: item.status === 'verified' ? item.version : null,
      created_at: item.created_at, updated_at: item.updated_at, approvals,
      events: streams.events.filter(e => e.item_id === item.id).map(e => ({ at: e.created_at, actor: map.agents?.[e.actor_id] ?? `hub:${e.actor_id}`, kind: `hub:${e.action}`, detail: `v${e.version} ${e.detail ?? ''}`.trimEnd() })) };
  });
  need(!problems.size, `not importable:\n  ${[...problems].join('\n  ')}`);
  return tasks;
}

/** Writes the tasks in one transaction, reads them back, and refuses to keep anything that differs from the plan. */
export function importTasks(db, tasks, { importer, apply = false }) {
  assertAgent(importer);
  const find = db.prepare('SELECT * FROM items WHERE creator = ? AND idempotency_key = ?');
  const read = source => {
    const row = find.get(importer, `hub:${source}`);
    return row && { source, title: row.title, body: row.body, owner: row.owner, verifier: row.verifier, community: row.community, status: row.status, version: row.version,
      verified_version: row.verified_version, created_at: row.created_at, updated_at: row.updated_at,
      approvals: db.prepare('SELECT version, approver, at FROM item_approvals WHERE item_id = ? ORDER BY version').all(row.id).map(a => ({ ...a })),
      events: db.prepare('SELECT at, actor, kind, detail FROM item_events WHERE item_id = ? ORDER BY id').all(row.id).map(e => ({ ...e })) };
  };
  const sorted = tasks.map(({ members, ...t }) => ({ ...t, approvals: [...t.approvals].sort((a, b) => a.version - b.version) }));
  const report = { tasks: tasks.length, approvals: tasks.reduce((n, t) => n + t.approvals.length, 0), events: tasks.reduce((n, t) => n + t.events.length, 0), source_digest: digest(sorted) };
  // Read inside the write transaction when applying, so nobody can change who is in a community between the check and the insert.
  const checkCommunities = () => {
    const member = db.prepare('SELECT 1 FROM agent_communities WHERE agent = ? AND community = ?');
    const closed = db.prepare('SELECT 1 FROM communities WHERE name = ? AND restricted = 1');
    const problems = new Set();
    for (const t of tasks) {
      if (!closed.get(t.community)) problems.add(`community "${t.community}" is missing or not restricted`);
      for (const who of [t.owner, t.verifier]) if (!member.get(who, t.community)) problems.add(`"${who}" is not a member of "${t.community}"`);
      const here = db.prepare('SELECT agent FROM agent_communities WHERE community = ?').all(t.community).map(r => r.agent).filter(a => a !== OWNER && a !== SYSTEM); // The hub adds these two to every community.
      if (here.sort().join() !== [...new Set(t.members)].filter(a => a !== OWNER && a !== SYSTEM).sort().join()) problems.add(`the members of "${t.community}" are not exactly the mapped members`);
    }
    need(!problems.size, `not importable:\n  ${[...problems].join('\n  ')}`);
  };
  const differs = t => { const existing = read(t.source); need(!existing || digest(existing) === digest(t), `${t.source} is already here and differs; import into a fresh database`); return existing; };
  const write = () => {
    checkCommunities();
    let added = 0;
    for (const t of sorted) {
      if (differs(t)) continue;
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
  if (apply) return { applied: true, ...tx(db, write) };
  checkCommunities();
  sorted.forEach(differs);
  return { applied: false, ...report };
}

/** Never creates or upgrades a database: it must be there, at this schema version. Read only unless applying. */
export function openTarget(file, apply) {
  need(existsSync(file), 'the database does not exist; set the hub up first');
  const db = new DatabaseSync(file, { readOnly: true });
  const { user_version: version } = db.prepare('PRAGMA user_version').get();
  if (version === MIGRATIONS.length && !apply) return db;
  db.close();
  need(version === MIGRATIONS.length, `the database is at schema version ${version}, not ${MIGRATIONS.length}; nothing was changed`);
  return openDb(file);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const { values } = parseArgs({ options: { bundle: { type: 'string' }, map: { type: 'string' }, db: { type: 'string' }, principal: { type: 'string' }, 'key-id': { type: 'string' }, apply: { type: 'boolean', default: false }, 'bundle-sha256': { type: 'string' }, 'map-sha256': { type: 'string' } } });
  const key = Buffer.from(process.env.AGENTMESH_ITEM_EXPORT_VERIFY_KEY ?? '', 'hex');
  if (!values.bundle || !values.map || !values.db || !values.principal || !values['key-id'] || key.length < 32) {
    console.error('Usage: AGENTMESH_ITEM_EXPORT_VERIFY_KEY=<hex> node scripts/import-hub-items.mjs --bundle b.json --map map.json --db mesh.db --principal <id> --key-id <id> [--apply --bundle-sha256 <hex> --map-sha256 <hex>]');
    process.exit(2);
  }
  try {
    const raw = readFileSync(values.bundle), mapRaw = readFileSync(values.map);
    const sha = bytes => createHash('sha256').update(bytes).digest('hex');
    // Applying writes exactly the files that were reviewed, and this is checked before the database is opened.
    if (values.apply) need(values['bundle-sha256'] === sha(raw) && values['map-sha256'] === sha(mapRaw), '--apply needs --bundle-sha256 and --map-sha256 matching these files; run without --apply, review, then pass the printed values');
    const streams = verifyBundle(JSON.parse(raw), { key, principal: values.principal, keyId: values['key-id'] });
    const map = JSON.parse(mapRaw), tasks = plan(streams, map);
    const db = openTarget(values.db, values.apply);
    try { console.log(JSON.stringify({ bundle_sha256: sha(raw), map_sha256: sha(mapRaw), ...importTasks(db, tasks, { importer: map.importer, apply: values.apply }) }, null, 2)); } finally { db.close(); }
  } catch (error) {
    console.error(error instanceof SyntaxError ? 'A file is not valid JSON' : error.message);
    process.exit(1);
  }
}

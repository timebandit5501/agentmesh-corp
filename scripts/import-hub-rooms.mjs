#!/usr/bin/env node
// Moves room history from a signed agent-hub room export (format agentmesh-room-export/v1) into an AgentMesh database.
// Without --apply it opens the database read only, and checks and reports. The database must exist already, at this schema version. It is all or nothing,
// it never wakes anybody, it leaves no history unread, and it prints no message text.
//
//   AGENTMESH_ITEM_EXPORT_VERIFY_KEY=<hex> node scripts/import-hub-rooms.mjs --bundle rooms.json --map map.json --db mesh.db --principal <id> --key-id <id> [--apply]
// --apply also needs --bundle-sha256 and --map-sha256, as printed by the dry run that was reviewed. --id-map <new file> writes Hub message id to new id.
//
// map.json is the one import-hub-items.mjs takes. Every Hub room needs a restricted community of its own, set up with exactly the listed members, and
// holding no other messages. Members must match who could read the room on the Hub; only the importer may be a member without a Hub identity.
// Every Hub identity that could read a room needs a mapped seat in it; revoke it on the Hub first if it should not have one. The owner's read mark moves past
// the history too; the hub's own name reads no mail. --id-map needs --apply, and an existing file is accepted only when it already holds exactly those ids.
// The import records, in the database and in the same transaction, which export and map it took and each Hub room and id with its new id. A rerun is accepted
// only for that same export content and map, and the id map comes only from that record. One import per database.
// Message ids change, because ids here are global and Hub ids are per room. The @name mentions stay in the text; the Hub's separate mention feed is
// not copied (each entry is only checked for its room, message, author and text, not against the message's own mention list or time), and nothing is marked as approved by the human.
import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { existsSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { pathToFileURL } from 'node:url';
import { canonical, openTarget } from './import-hub-items.mjs';
import { tx } from '../src/core/db.mjs';
import { OWNER, SYSTEM, assertAgent, visible } from '../src/core/scopes.mjs';

const KINDS = ['agent', 'worker', 'reviewer', 'dispatcher', 'runner', 'exporter'];
const digest = value => createHash('sha256').update(canonical(value)).digest('hex');
const need = (ok, why) => { if (!ok) throw new Error(why); };
const int = x => Number.isSafeInteger(x) && x >= 0;
const text = x => typeof x === 'string';
const keys = (x, names) => x !== null && typeof x === 'object' && !Array.isArray(x) && Object.keys(x).sort().join() === names.split(' ').sort().join();
const names = json => {
  let list;
  try { list = JSON.parse(json); } catch { list = null; }
  need(Array.isArray(list) && list.every(text), 'a list of names is malformed');
  return list;
};
const ascending = values => values.every((v, i) => i === 0 || values[i - 1] < v);

/** Checks every signature, every row and that the pages form one complete snapshot, as strictly as the exporter's own verifier. */
export function verifyRooms(bundle, { key, principal, keyId }) {
  need(keys(bundle, 'catalog rooms mention_manifest mention_pages final_mention_manifest final_catalog'), 'the bundle has missing or extra parts');
  let catalogSha;
  const signed = (page, fields, stream) => {
    need(keys(page, `format key_id principal issued_at stream catalog_sha256 signature ${fields}`), 'a page has missing or extra fields');
    const { signature, ...payload } = page;
    const want = createHmac('sha256', key).update(canonical(payload)).digest('hex');
    need(text(signature) && signature.length === want.length && timingSafeEqual(Buffer.from(signature), Buffer.from(want)), 'a page has a bad signature');
    need(page.format === 'agentmesh-room-export/v1' && page.principal === principal && page.key_id === keyId && page.stream === stream && int(page.issued_at), 'a page is from another format, principal, key or stream');
    catalogSha ??= page.catalog_sha256;
    need(page.catalog_sha256 === catalogSha, 'a page belongs to another catalog');
    return page;
  };
  const first = signed(bundle.catalog, 'catalog', 'catalog'), last = signed(bundle.final_catalog, 'catalog', 'catalog');
  need(digest(first.catalog) === catalogSha && canonical(last.catalog) === canonical(first.catalog) && last.issued_at >= first.issued_at, 'the source changed during the export');
  need(keys(first.catalog, 'agents rooms') && Array.isArray(first.catalog.agents) && Array.isArray(first.catalog.rooms), 'the catalog is malformed');
  const { agents, rooms } = first.catalog;
  need(ascending(agents.map(a => a.id)) && ascending(rooms.map(r => r.name)), 'the catalog repeats or is out of order');
  const roomNames = rooms.map(r => r.name), known = new Set(agents.map(a => a.id));
  for (const a of agents) {
    need(keys(a, 'id name kind rooms revoked created_at') && text(a.id) && text(a.name) && KINDS.includes(a.kind) && (a.revoked === 0 || a.revoked === 1) && int(a.created_at), 'an identity in the catalog is malformed');
    if (a.rooms !== null) need(a.kind === 'agent' && names(a.rooms).every(r => roomNames.includes(r)), 'a room restriction in the catalog is malformed');
  }
  for (const r of rooms) need(keys(r, 'name topic created_by created_at') && known.has(r.created_by) && int(r.created_at), 'a room in the catalog is malformed');
  need(bundle.rooms !== null && typeof bundle.rooms === 'object' && Object.keys(bundle.rooms).sort().join() === [...roomNames].sort().join(), 'the rooms differ from the catalog');

  const within = (page, from, to) => need(from.issued_at <= page.issued_at && page.issued_at <= to.issued_at, 'a page is outside its snapshot');
  const boundary = page => { need(int(page.high_water) && int(page.count) && page.count <= page.high_water, 'a manifest is malformed'); within(page, first, last); };
  const chain = (pages, check, manifest, fields) => {
    need(Array.isArray(pages) && pages.length > 0, 'pages are missing');
    const rows = [];
    let after = 0;
    pages.forEach((page, index) => {
      check(page);
      need(page.ok === true && page.high_water === manifest.high_water && page.count === manifest.count && page.after === after && Array.isArray(page.rows) && page.rows.length <= 100, 'the pages do not chain');
      for (const row of page.rows) {
        need(keys(row, fields) && int(row.id) && row.id > after && row.id <= manifest.high_water, 'a row is malformed, repeated or out of order');
        after = row.id;
        rows.push(row);
      }
      need(index === pages.length - 1 ? page.next === null : page.rows.length > 0 && page.next === after, 'the pages do not chain');
    });
    need(rows.length === manifest.count, 'the row count differs from the manifest');
    return rows;
  };
  const messages = new Map();
  for (const room of roomNames) {
    const block = bundle.rooms[room];
    need(keys(block, 'manifest pages final_manifest'), 'a room has missing or extra parts');
    const start = signed(block.manifest, 'room high_water count', 'room_manifest'), end = signed(block.final_manifest, 'room high_water count', 'room_manifest');
    need(start.room === room && end.room === room && end.high_water === start.high_water && end.count === start.count, 'a room changed during the export');
    boundary(start);
    within(end, start, last);
    const rows = chain(block.pages, page => { signed(page, 'room ok high_water count after next rows', 'messages'); need(page.room === room, 'a page is from another room'); within(page, start, end); }, start, 'id agent_id agent_name text reply_to mentions created_at');
    need((rows.at(-1)?.id ?? 0) === start.high_water, 'the messages do not reach the snapshot');
    const seen = new Set();
    for (const row of rows) {
      need(known.has(row.agent_id) && text(row.agent_name) && text(row.text) && int(row.created_at) && (row.reply_to === null || seen.has(row.reply_to)), 'a message is malformed');
      names(row.mentions);
      seen.add(row.id);
    }
    messages.set(room, rows);
  }
  const start = signed(bundle.mention_manifest, 'ok high_water count agents', 'mention_manifest'), end = signed(bundle.final_mention_manifest, 'ok high_water count agents', 'mention_manifest');
  need(start.ok === true && end.ok === true && end.high_water === start.high_water && end.count === start.count && canonical(end.agents) === canonical(start.agents), 'the mentions changed during the export');
  boundary(start);
  within(end, start, last);
  const mentions = chain(bundle.mention_pages, page => { signed(page, 'ok high_water count after next rows', 'mentions'); within(page, start, end); }, start, 'id agent_id room message_id from_id from_name text created_at');
  const byRoom = new Map([...messages].map(([room, rows]) => [room, new Map(rows.map(r => [r.id, r]))]));
  const groups = new Map();
  for (const m of mentions) {
    const source = byRoom.get(m.room)?.get(m.message_id);
    need(known.has(m.agent_id) && known.has(m.from_id) && source && source.agent_id === m.from_id && source.text === m.text, 'a mention does not fit its message');
    const group = groups.get(m.agent_id) ?? { agent_id: m.agent_id, count: 0, tip: 0 };
    groups.set(m.agent_id, { agent_id: m.agent_id, count: group.count + 1, tip: m.id });
  }
  need(canonical(start.agents) === canonical([...groups.keys()].sort().map(k => groups.get(k))), 'the mention totals differ');
  // Everything the Hub said, without the time of export, so the same content exported again is recognised.
  return { agents, rooms: roomNames, messages, mentions: mentions.length, sha256: digest({ catalog: first.catalog, rooms: Object.fromEntries(messages), mentions }) };
}

/** What each message must look like here, oldest first. Throws with every problem at once, as ids and names only. */
export function planHistory(source, map) {
  const problems = new Set();
  const once = (values, what) => { if (new Set(values).size !== values.length) problems.add(`two Hub ${what} map to the same target`); };
  once(Object.values(map.agents ?? {}), 'agents');
  for (const name of [map.importer, ...Object.values(map.agents ?? {}), ...Object.values(map.rooms ?? {}).flatMap(r => Array.isArray(r?.members) ? r.members : [])]) {
    try { assertAgent(name); } catch (error) { problems.add(error.message); }
  }
  once(Object.values(map.rooms ?? {}).map(r => r?.community), 'rooms');
  const hubIdOf = new Map(Object.entries(map.agents ?? {}).map(([hubId, name]) => [name, hubId]));
  const catalog = new Map(source.agents.map(a => [a.id, a]));
  const rooms = [];
  for (const room of source.rooms) {
    const target = map.rooms?.[room];
    if (!target?.community || !Array.isArray(target.members)) { problems.add(`no community and members mapped for room "${room}"`); continue; }
    // A restriction of null means every room. Only identities of kind "agent" read rooms; giving any other one a seat here would be new access.
    const reads = a => a && a.kind === 'agent' && !a.revoked && (a.rooms === null || names(a.rooms).includes(room));
    for (const member of target.members) {
      if (member === map.importer && !hubIdOf.has(member)) continue;
      if (!reads(catalog.get(hubIdOf.get(member)))) problems.add(`"${member}" could not read room "${room}" on the Hub`);
    }
    for (const a of source.agents) {
      if (!reads(a)) continue;
      const name = map.agents?.[a.id];
      if (!name) problems.add(`${a.id} could read room "${room}" on the Hub and has no mapped seat`);
      else if (!target.members.includes(name)) problems.add(`"${name}" could read room "${room}" on the Hub and is not a member`);
    }
    rooms.push({ room, community: target.community, members: target.members, rows: source.messages.get(room) });
  }
  for (const rows of source.messages.values()) for (const row of rows) if (!map.agents?.[row.agent_id]) problems.add(`no agent mapped for ${row.agent_id}`);
  need(!problems.size, `not importable:\n  ${[...problems].join('\n  ')}`);
  // Merge the rooms by time, but never reorder one room: a reply must stay after what it answers.
  const next = rooms.map(() => 0), planned = [], position = new Map();
  for (;;) {
    let pick = -1;
    rooms.forEach((r, i) => { if (next[i] < r.rows.length && (pick < 0 || r.rows[next[i]].created_at < rooms[pick].rows[next[pick]].created_at)) pick = i; });
    if (pick < 0) break;
    const { room, community, rows } = rooms[pick], row = rows[next[pick]++];
    position.set(`${room}\n${row.id}`, planned.length);
    planned.push({ room, source: row.id, community, sender: map.agents[row.agent_id], at: row.created_at, body: row.text, re: row.reply_to === null ? null : position.get(`${room}\n${row.reply_to}`) });
  }
  return { planned, rooms, mentions: source.mentions, identity: { source: source.sha256, map: digest(map) } };
}

/** Writes the history in one transaction, reads it back, and refuses to keep anything that differs from the plan. */
export function importHistory(db, { planned, rooms, mentions, identity }, { apply = false } = {}) {
  const shape = m => ({ room: m.room, source: m.source, community: m.community, sender: m.sender, at: m.at, body: m.body, re: m.re });
  const report = { rooms: rooms.length, messages: planned.length, mentions_checked_not_copied: mentions, source_digest: digest(planned.map(shape)), full_source_digest: identity.source, map_digest: identity.map };
  const communities = rooms.map(r => r.community), marks = communities.map(() => '?').join();
  const anyThere = () => communities.length > 0 && Boolean(db.prepare(`SELECT 1 FROM messages WHERE community IN (${marks}) LIMIT 1`).get(...communities));
  const recorded = () => db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'hub_history_import'").get() && db.prepare('SELECT * FROM hub_history_import').get();
  // Reads the messages by the recorded ids, never by looking for matching text, and checks that each is still what was imported.
  const verified = () => {
    const find = db.prepare('SELECT message FROM hub_history_ids WHERE room = ? AND source = ?'), message = db.prepare('SELECT * FROM messages WHERE id = ?');
    const woken = db.prepare('SELECT 1 FROM wake_deliveries WHERE message_id = ?');
    const ids = planned.map(m => find.get(m.room, m.source)?.message);
    need(db.prepare('SELECT count(*) AS n FROM hub_history_ids').get().n === planned.length && ids.every(id => id !== undefined), 'the import record differs from the source');
    const back = planned.map((m, i) => {
      const r = message.get(ids[i]), thread = m.re === null ? ids[i] : message.get(ids[m.re])?.thread;
      need(r && r.recipient === null && r.title === null && r.pinned === 0 && r.hops === 0 && r.approved_by_ryan === 0 && r.trust_level === 'peer_agent' && r.thread === thread && r.re === (m.re === null ? null : ids[m.re]),
        'imported messages differ from the source');
      return { room: m.room, source: m.source, community: r.community, sender: r.sender, at: r.at, body: r.body, re: m.re };
    });
    need(digest(back) === report.source_digest, 'imported messages differ from the source');
    need(!ids.some(id => woken.get(id)), 'imported messages have wake-ups attached');
    return planned.map((m, i) => [m.room, m.source, ids[i]]);
  };
  // Read inside the write transaction when applying, so nobody can change who is in a community between the check and the insert.
  const checkTarget = () => {
    const closed = db.prepare('SELECT 1 FROM communities WHERE name = ? AND restricted = 1');
    const problems = new Set();
    for (const r of rooms) {
      if (!closed.get(r.community)) problems.add(`community "${r.community}" is missing or not restricted`);
      // Exactly the mapped members, plus the owner and the hub's own name, which every restricted community has.
      const seated = db.prepare('SELECT agent FROM agent_communities WHERE community = ?').all(r.community).map(x => x.agent);
      if (seated.sort().join() !== [...new Set([...r.members, OWNER, SYSTEM])].sort().join()) problems.add(`the members of "${r.community}" are not exactly the mapped members, the owner and "${SYSTEM}"`);
    }
    need(!problems.size, `not importable:\n  ${[...problems].join('\n  ')}`);
  };
  // The owner is seated in every restricted community and has a read mark like anybody else.
  const members = [...new Set([...rooms.flatMap(r => r.members), OWNER])];
  // Moving the read mark past the history must not swallow mail that somebody has not read yet.
  const checkUnread = () => {
    const unread = db.prepare(`SELECT count(*) AS n FROM messages WHERE id > COALESCE((SELECT seen FROM agents WHERE name = :me), COALESCE((SELECT min(id) - 1 FROM messages WHERE recipient = :me), (SELECT max(id) FROM messages), 0))
      AND sender != :me AND (recipient IS NULL OR recipient = :me) AND ${visible()}`);
    const waiting = members.filter(me => unread.get({ me }).n > 0);
    need(!waiting.length, `not importable: unread messages are waiting for ${waiting.join(', ')}; let them read first, or import into a fresh database`);
  };
  // The ids of an earlier import of exactly this, or nothing when there is none and the communities are empty.
  const existing = () => {
    const record = recorded();
    if (record) {
      need(record.source_sha256 === identity.source && record.map_sha256 === identity.map, 'this database already holds an import of another export or map');
      return verified();
    }
    need(!anyThere(), 'these communities already hold messages that were not imported; import into empty communities');
    return null;
  };
  const write = () => {
    checkTarget();
    const before = existing();
    if (before) return { ...report, added: 0, destination_digest: report.source_digest, ids: before };
    checkUnread();
    const insert = db.prepare(`INSERT INTO messages (at, sender, re, thread, community, body, trust_level) VALUES (?, ?, ?, ?, ?, ?, 'peer_agent')`);
    const made = [];
    for (const m of planned) {
      const parent = m.re === null ? null : made[m.re];
      const id = Number(insert.run(m.at, m.sender, parent?.id ?? null, parent?.thread ?? null, m.community, m.body).lastInsertRowid);
      if (!parent) db.prepare('UPDATE messages SET thread = id WHERE id = ?').run(id);
      made.push({ id, thread: parent?.thread ?? id });
    }
    // A seat is not a contact, so its time stays at 0. Everybody who can read the history starts after it.
    const top = made.at(-1)?.id;
    if (top) for (const me of members) db.prepare('INSERT INTO agents (name, at, seen) VALUES (?, 0, ?) ON CONFLICT(name) DO UPDATE SET seen = max(seen, excluded.seen)').run(me, top);
    const behind = db.prepare('SELECT 1 FROM agents WHERE name = ? AND seen >= ?');
    need(!top || members.every(me => behind.get(me, top)), 'a read mark was not moved past the history');
    db.exec(`CREATE TABLE hub_history_import (id INTEGER PRIMARY KEY CHECK (id = 1), source_sha256 TEXT NOT NULL, map_sha256 TEXT NOT NULL, at INTEGER NOT NULL);
      CREATE TABLE hub_history_ids (room TEXT NOT NULL, source INTEGER NOT NULL, message INTEGER NOT NULL UNIQUE, PRIMARY KEY (room, source))`);
    db.prepare('INSERT INTO hub_history_import VALUES (1, ?, ?, ?)').run(identity.source, identity.map, Date.now());
    const note = db.prepare('INSERT INTO hub_history_ids VALUES (?, ?, ?)');
    planned.forEach((m, i) => note.run(m.room, m.source, made[i].id));
    return { ...report, added: planned.length, destination_digest: report.source_digest, ids: verified() };
  };
  if (apply) return { applied: true, ...tx(db, write) };
  checkTarget();
  const before = existing();
  if (before) return { applied: false, ...report, ids: before };
  checkUnread();
  return { applied: false, ...report };
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const { values } = parseArgs({ options: { bundle: { type: 'string' }, map: { type: 'string' }, db: { type: 'string' }, principal: { type: 'string' }, 'key-id': { type: 'string' }, apply: { type: 'boolean', default: false }, 'bundle-sha256': { type: 'string' }, 'map-sha256': { type: 'string' }, 'id-map': { type: 'string' } } });
  const key = Buffer.from(process.env.AGENTMESH_ITEM_EXPORT_VERIFY_KEY ?? '', 'hex');
  if (!values.bundle || !values.map || !values.db || !values.principal || !values['key-id'] || key.length < 32) {
    console.error('Usage: AGENTMESH_ITEM_EXPORT_VERIFY_KEY=<hex> node scripts/import-hub-rooms.mjs --bundle rooms.json --map map.json --db mesh.db --principal <id> --key-id <id> [--apply --bundle-sha256 <hex> --map-sha256 <hex>] [--id-map ids.json]');
    process.exit(2);
  }
  try {
    const idMap = values['id-map'];
    need(!idMap || values.apply, '--id-map needs --apply');
    const raw = readFileSync(values.bundle), mapRaw = readFileSync(values.map);
    const sha = bytes => createHash('sha256').update(bytes).digest('hex');
    // Applying writes exactly the files that were reviewed, and this is checked before the database is opened.
    if (values.apply) need(values['bundle-sha256'] === sha(raw) && values['map-sha256'] === sha(mapRaw), '--apply needs --bundle-sha256 and --map-sha256 matching these files; run without --apply, review, then pass the printed values');
    const plan = planHistory(verifyRooms(JSON.parse(raw), { key, principal: values.principal, keyId: values['key-id'] }), JSON.parse(mapRaw));
    // A bad id-map path must stop the run before anything is written to the database.
    const there = Boolean(idMap) && existsSync(idMap);
    if (there) {
      const look = openTarget(values.db, false);
      try {
        const { ids } = importHistory(look, plan);
        need(ids && readFileSync(idMap, 'utf8') === JSON.stringify(ids), 'the id-map file exists and does not match; choose a new path');
      } finally { look.close(); }
    } else if (idMap) {
      writeFileSync(idMap, '', { flag: 'wx', mode: 0o600 });
      rmSync(idMap);
    }
    const db = openTarget(values.db, values.apply);
    try {
      const { ids, ...result } = importHistory(db, plan, { apply: values.apply });
      // Written after the commit. If that fails, run again with a new path: it adds nothing and writes the ids.
      if (idMap && !there) writeFileSync(idMap, JSON.stringify(ids), { flag: 'wx', mode: 0o600 });
      console.log(JSON.stringify({ bundle_sha256: sha(raw), map_sha256: sha(mapRaw), ...result }, null, 2));
    } finally { db.close(); }
  } catch (error) {
    console.error(error instanceof SyntaxError ? 'A file is not valid JSON' : error.message);
    process.exit(1);
  }
}

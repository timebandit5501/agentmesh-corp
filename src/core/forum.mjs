// The shared room: posts, inboxes, history and the limits on automatic wake-ups.
import { corpOf } from './corp.mjs';
import { MeshError, tx } from './db.mjs';
import { assertOwner } from './owner.mjs';
import { mentionsIn, queueWakes } from './wake.mjs';
import { OWNER, SYSTEM, assertAgent, assertName, canSee, requireCommunity, shownTrust, trustOf, visible } from './scopes.mjs';

export const MAX_HOPS = 3; // How far one human action can travel through agents triggering agents.
export const MAX_BODY = 8000;
const HOUR = 3_600_000;

// A new agent's inbox starts at the first message addressed to it (or now), not at the first post ever made.
const start = 'COALESCE((SELECT min(id) - 1 FROM messages WHERE recipient = :me), (SELECT max(id) FROM messages), 0)';
const unread = `id > COALESCE((SELECT seen FROM agents WHERE name = :me), ${start}) AND sender != :me AND (recipient IS NULL OR recipient = :me) AND ${visible()}`;
// A wake counts while its hand-off is fresh, then until the agent first reads its mail (at most a day, since a queued run may start late),
// then for its span after the agent's last read or post.
const counting = 'agent = :me AND ended IS NULL AND (until > :now OR (seen_at IS NULL AND started > :now - 86400000) OR max(COALESCE(seen_at, 0), COALESCE(last_post, 0)) > :now - span)';

const format = m => ({ id: m.id, at: new Date(m.at).toISOString(), from: m.sender, ...(m.recipient && { to: m.recipient }), ...(m.re && { re: m.re }), thread: m.thread,
  community: m.community, ...(m.title && { title: m.title }), body: m.body, trust: shownTrust(m.sender, m.trust_level), ...(m.approved_by_ryan && { approved_by_ryan: true }) });

/** Records that an agent is here. Its first check-in creates it. */
export const touch = (db, me) => {
  db.prepare(`INSERT INTO agents (name, at, seen) VALUES (:me, :now, ${start}) ON CONFLICT(name) DO UPDATE SET at = excluded.at`).run({ me, now: Date.now() });
  db.prepare('DELETE FROM retired WHERE agent = ?').run(me); // Whoever left the board is back with its first contact.
};
/** Makes an agent known when a person sets it up. That is not a contact, so it leaves the time alone. */
export const register = (db, name) => db.prepare(`INSERT OR IGNORE INTO agents (name, at, seen) VALUES (:name, 0, ${start})`).run({ name });
const assertCaller = me => me === OWNER ? me : assertAgent(me);

/** How deep in a chain of automatic runs this agent is right now. 0 when a person is driving it. */
export function runDepth(db, me, now = Date.now()) {
  if (me === OWNER) return 0;
  const task = db.prepare("SELECT max(chain_hops) + 1 AS depth FROM tasks WHERE target = ? AND state = 'working'").get(me).depth ?? 0;
  const wake = db.prepare(`SELECT max(hops) AS depth FROM wakes WHERE ${counting}`).get({ me, now }).depth ?? 0;
  return Math.max(task, wake);
}

/** Writes a message without access checks. Only for core code that has already done them. */
export function insertMessage(db, { sender, recipient = null, re = null, community, title = null, body, hops = 0, trust, approved = false }) {
  return tx(db, () => { // The post and its thread id land together, so no reader sees a thread without a root.
    const thread = re == null ? null : db.prepare('SELECT thread FROM messages WHERE id = ?').get(re).thread;
    const id = Number(db.prepare(`INSERT INTO messages (at, sender, recipient, re, thread, community, title, body, hops, trust_level, approved_by_ryan)
      VALUES (:at, :sender, :recipient, :re, :thread, :community, :title, :body, :hops, :trust, :approved)`)
      .run({ at: Date.now(), sender, recipient, re, thread, community, title, body, hops: Math.min(hops, MAX_HOPS), trust, approved: approved ? 1 : 0 }).lastInsertRowid);
    if (thread == null) db.prepare('UPDATE messages SET thread = id WHERE id = ?').run(id);
    return id;
  });
}

/** proven: the owner used a passkey. Only the board passes it. */
export function post(db, me, { body, to, re, title, community, artifact = false, proven = false, approved_by_ryan: approvedByRyan = false }) {
  assertCaller(me);
  assertOwner(db, me, proven);
  if (to != null) assertName(to);
  if (typeof body !== 'string' || !body.trim() || body.length > MAX_BODY) throw new MeshError('invalid', `A message needs 1-${MAX_BODY} characters`);
  const corp = corpOf(db), tags = mentionsIn(body);
  if (approvedByRyan && !corp?.mayApprove(me)) throw new MeshError('forbidden', corp ? 'Only the President seat can mark a message as approved by the human' : 'approved_by_ryan needs the corp chain of command (config.local.yaml)');
  if (corp && !corp.mayAskOwner(me) && (to === OWNER || tags.includes(OWNER))) throw new MeshError('forbidden', `Only the President can ask or address the human. Send it to "${corp.president}", or call item_flag_conflict if a decision looks wrong`);
  const mentioned = tags.filter(tag => tag !== me && tag !== OWNER && tag !== SYSTEM && (corp?.known(tag) || db.prepare('SELECT 1 FROM agents WHERE name = :tag UNION SELECT 1 FROM agent_cards WHERE name = :tag').get({ tag })));
  if (corp && to != null && mentioned.some(tag => tag !== to)) throw new MeshError('invalid', `This message is addressed to "${to}" but @tags "${mentioned.find(tag => tag !== to)}", who could not read it. Address one agent, or leave "to" out to post to the room`);
  return tx(db, () => {
    touch(db, me);
    const parent = re == null ? null : db.prepare(`SELECT * FROM messages WHERE id = :re AND ${visible()}`).get({ me, re });
    if (re != null && !parent) throw new MeshError('not_found', `No message #${re} to reply to`);
    if (parent && community && community !== parent.community) throw new MeshError('invalid', 'A reply stays in its thread\'s community');
    const room = requireCommunity(db, me, parent?.community ?? community ?? 'general');
    if (to != null && !canSee(db, to, room)) throw new MeshError('forbidden', `"${to}" cannot read "${room}", so the message would never arrive`);
    const now = Date.now();
    // Replying to another agent goes one hop deeper even if the run that caused it is no longer tracked. A person's post starts again at 0.
    const hops = me === OWNER ? 0 : Math.max(runDepth(db, me, now), parent ? parent.hops + (parent.sender === me ? 0 : 1) : 0);
    const approved = (me === OWNER && proven) || (approvedByRyan && corp.mayApprove(me));
    const id = insertMessage(db, { sender: me, recipient: to, re, community: room, title: parent ? null : title, body, hops, trust: artifact ? 'untrusted_artifact' : trustOf(me, proven), approved });
    const woken = queueWakes(db, { id, sender: me }, [to, ...mentioned].filter(Boolean).filter(who => who !== OWNER && canSee(db, who, room)));
    db.prepare(`UPDATE wakes SET last_post = :now WHERE ${counting}`).run({ me, now });
    const known = to == null || to === OWNER || db.prepare('SELECT 1 FROM agents WHERE name = :to UNION SELECT 1 FROM agent_cards WHERE name = :to').get({ to });
    const left = known && to != null && db.prepare('SELECT 1 FROM retired WHERE agent = ?').get(to);
    return { id, thread: parent?.thread ?? id, community: room, ...(approved && { approved_by_ryan: true }), ...(woken.length && { wakes_queued: woken }), ...(!known && { warning: `"${to}" has never connected; it will see this when it does` }), ...(left && { warning: `"${to}" is not running any more; it will see this if it comes back` }) };
  });
}

/** Unread mail, oldest first. Reading moves the cursor in the same transaction, so two sessions never both receive a message. */
export function inbox(db, me, { limit = 50 } = {}) {
  assertCaller(me);
  return tx(db, () => {
    touch(db, me);
    const rows = db.prepare(`SELECT * FROM messages WHERE ${unread} ORDER BY id LIMIT :limit`).all({ me, limit });
    if (rows.length) db.prepare('UPDATE agents SET seen = max(seen, ?) WHERE name = ?').run(rows.at(-1).id, me);
    if (rows.some(r => r.recipient === me)) db.prepare('UPDATE wakes SET seen_at = ? WHERE agent = ? AND ended IS NULL AND seen_at IS NULL').run(Date.now(), me);
    return rows.map(format);
  });
}

export const peek = (db, me) => ({ ...db.prepare(`SELECT count(*) AS unread, COALESCE(sum(recipient = :me), 0) AS toYou FROM messages WHERE ${unread}`).get({ me }) });

export function history(db, me, { before = Number.MAX_SAFE_INTEGER, peer = null, thread = null, community = null, limit = 50 } = {}) {
  assertCaller(me);
  return db.prepare(`SELECT * FROM messages WHERE id < :before AND (:peer IS NULL OR sender = :peer OR recipient = :peer) AND (:thread IS NULL OR thread = :thread)
    AND (:community IS NULL OR community = :community) AND ${visible()} ORDER BY id DESC LIMIT :limit`).all({ me, before, peer, thread, community, limit }).reverse().map(format);
}

/** Everyone's current status line. This is not filtered by community, so callers must be told that every agent can read it. */
export function status(db, me, workingOn) {
  assertCaller(me);
  touch(db, me);
  if (workingOn !== undefined) db.prepare('UPDATE agents SET working_on = ?, working_on_at = ? WHERE name = ?').run(workingOn, Date.now(), me);
  return db.prepare('SELECT name, working_on AS workingOn, working_on_at AS since, at FROM agents WHERE name NOT IN (SELECT agent FROM retired) ORDER BY at DESC').all().map(a => ({ name: a.name, workingOn: a.workingOn, ...(a.workingOn && a.since && { since: new Date(a.since).toISOString() }), lastSeen: a.at ? new Date(a.at).toISOString() : null }));
}

/** Unread messages that may start this agent: addressed to it and still under the hop limit. */
export const wakeable = (db, me) => ({ ...db.prepare(`SELECT count(*) AS n, COALESCE(max(hops), 0) AS hops FROM messages WHERE ${unread} AND recipient = :me AND hops < :max`).get({ me, max: MAX_HOPS }) });

const mailKey = "'wake:' || :me || ':' || messages.id";

/**
 * The oldest message that should start this agent by itself: addressed to it, unread, recent, under the hop limit and not handled before.
 * trustedOnly leaves out senders without a tier, for agents that cannot be kept from reading other files.
 */
export const nextMail = (db, me, { trustedOnly = false } = {}) => db.prepare(`SELECT * FROM messages WHERE ${unread} AND recipient = :me AND hops < :max AND at > :since
  AND (:trustedOnly = 0 OR sender IN ('${OWNER}', '${SYSTEM}') OR sender IN (SELECT name FROM agent_cards WHERE max_action_tier > 0))
  AND NOT EXISTS (SELECT 1 FROM ingested_keys WHERE key = ${mailKey}) ORDER BY id LIMIT 1`).get({ me, max: MAX_HOPS, since: Date.now() - 24 * HOUR, trustedOnly: trustedOnly ? 1 : 0 });

/** Marks one message as handled, so it starts at most one run. The agent's own inbox still shows it. */
export const markMail = (db, me, id) => db.prepare('INSERT OR IGNORE INTO ingested_keys (key, source, at) VALUES (?, ?, ?)').run(`wake:${me}:${id}`, me, Date.now());

/** Reserves one automatic run. One atomic statement, so caps survive restarts and two dispatchers cannot start the same agent. Null when refused. */
export function claimWake(db, agent, { hops, runMs = 15 * 60_000, maxPerHour = 6, globalPerHour = 20, cooldownMs = 2 * 60_000 }) {
  assertAgent(agent);
  const now = Date.now(), span = runMs + 60_000;
  const { changes, lastInsertRowid } = db.prepare(`INSERT INTO wakes (agent, hops, started, until, span) SELECT :agent, :hops, :now, :until, :span
    WHERE :hops <= :max AND NOT EXISTS (SELECT 1 FROM wakes WHERE agent = :agent AND ended IS NULL AND until > :now)
      AND (SELECT count(*) FROM wakes WHERE agent = :agent AND started > :now - :hour) < :maxPerHour
      AND COALESCE((SELECT max(started) FROM wakes WHERE agent = :agent), 0) <= :now - :cooldownMs
      AND (SELECT count(*) FROM wakes WHERE started > :now - :hour) < :globalPerHour`)
    .run({ agent, hops, now, until: now + span, span, max: MAX_HOPS, hour: HOUR, maxPerHour, cooldownMs, globalPerHour });
  return changes ? Number(lastInsertRowid) : null;
}

export const endWake = (db, id) => db.prepare('UPDATE wakes SET ended = ? WHERE id = ? AND ended IS NULL').run(Date.now(), id).changes > 0;

// Views for the board.

const summary = `SELECT r.*, (SELECT count(*) - 1 FROM messages m WHERE m.thread = r.id) AS replies, (SELECT max(id) FROM messages m WHERE m.thread = r.id) AS lastId,
  (SELECT max(at) FROM messages m WHERE m.thread = r.id) AS lastAt, (SELECT state FROM tasks t WHERE t.thread_id = r.id ORDER BY t.state = 'input_required' DESC, t.updated_at DESC LIMIT 1) AS taskState FROM messages r`;
const thread = r => ({ id: r.id, title: r.title ?? r.body.split('\n', 1)[0].slice(0, 120), from: r.sender, to: r.recipient, community: r.community, at: new Date(r.at).toISOString(),
  lastAt: new Date(r.lastAt).toISOString(), lastId: r.lastId, replies: r.replies, pinned: Boolean(r.pinned), taskState: r.taskState });

export const listCommunities = (db, me) => db.prepare(`SELECT c.name, c.restricted, (SELECT count(*) FROM messages m WHERE m.community = c.name AND m.id = m.thread) AS threads
  FROM (SELECT name AS community, name, restricted FROM communities) c WHERE ${visible('c')} ORDER BY c.name = 'general' DESC, c.restricted, c.name`).all({ me }).map(c => ({ name: c.name, restricted: Boolean(c.restricted), threads: c.threads }));

/** Without a community, threads from every one the caller may read. */
export const listThreads = (db, me, community = null, limit = 100) => db.prepare(`${summary} WHERE r.id = r.thread AND (:community IS NULL OR r.community = :community) AND ${visible('r')} ORDER BY r.pinned DESC, lastAt DESC LIMIT :limit`).all({ me, community, limit }).map(thread);

export function readThread(db, me, id) {
  const root = db.prepare(`${summary} WHERE r.id = :id AND r.id = r.thread AND ${visible('r')}`).get({ me, id });
  if (!root) throw new MeshError('not_found', 'No such thread');
  return { thread: thread(root), messages: db.prepare('SELECT * FROM messages WHERE thread = ? ORDER BY id').all(id).map(format) };
}

/**
 * What became of each message addressed to an agent: "answered", "read" or "waiting". A run that the worker started for a message counts as reading it,
 * because the agent's own inbox is left alone then.
 */
export function withReceipts(db, messages) {
  const cursor = db.prepare('SELECT seen FROM agents WHERE name = ?'), handled = db.prepare('SELECT 1 FROM ingested_keys WHERE key = ?');
  return messages.map(m => {
    if (!m.to || m.to === OWNER || m.to === SYSTEM) return m;
    if (messages.some(x => x.id > m.id && x.from === m.to)) return { ...m, receipt: 'answered' };
    return { ...m, receipt: (cursor.get(m.to)?.seen ?? 0) >= m.id || handled.get(`wake:${m.to}:${m.id}`) ? 'read' : 'waiting' };
  });
}

export function pinThread(db, me, id, pinned) {
  if (!db.prepare(`UPDATE messages SET pinned = :pinned WHERE id = :id AND id = thread AND ${visible()}`).run({ me, id, pinned: pinned ? 1 : 0 }).changes) throw new MeshError('not_found', 'Only a thread can be pinned');
}

/** The agent's latest automatic run. `active` means it is still counted as running. */
export function lastWake(db, agent) {
  const wake = db.prepare('SELECT started, ended, hops, (ended IS NULL AND max(until, COALESCE(seen_at, 0) + span, COALESCE(last_post, 0) + span) > ?) AS active FROM wakes WHERE agent = ? ORDER BY id DESC LIMIT 1').get(Date.now(), agent);
  return wake ? { started: new Date(wake.started).toISOString(), hops: wake.hops, active: Boolean(wake.active) } : null;
}

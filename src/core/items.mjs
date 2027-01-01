// Open items: work that must not get lost. Every item has exactly one owner and a status, and lives in the database until it is done.
// With the corp tweaks on, the chain of command decides who may create, hand over and close items; the server enforces it.
// An item with a community is a Hub-compatible task. It needs a known verifier, only members of the community see it, every change
// names the version it was made against, and whatever is not explicitly allowed for it is refused.
import { MeshError, tx } from './db.mjs';
import { corpOf } from './corp.mjs';
import { post } from './forum.mjs';
import { assertAgent, canSee, requireCommunity } from './scopes.mjs';

export const STATUSES = ['open', 'in_progress', 'blocked', 'done', 'cancelled'];
/** 'verified' is not stored in the status column: it is a done item whose current version its verifier verified. */
export const VERIFIED = 'verified';
const MAX_TITLE = 200, MAX_TEXT = 8000;

const text = (value, max, what, min = 0) => {
  if (typeof value !== 'string' || value.trim().length < min || value.length > max) throw new MeshError('invalid', `${what} needs ${min ? `${min}-` : 'up to '}${max} characters`);
  return value;
};
const caller = me => assertAgent(me); // Items are for agents. The human acts through the President.
const isScoped = (db, who) => Boolean(corpOf(db)?.isScoped(who));
/** Without a viewer, Hub-compatible tasks stay hidden. A scoped seat sees only its own, in communities that list it. */
const canAccess = (db, viewer, item) => {
  if (viewer && isScoped(db, viewer)) return Boolean(item.community) && item.owner === viewer && Boolean(db.prepare('SELECT 1 FROM agent_communities WHERE agent = ? AND community = ?').get(viewer, item.community));
  return !item.community || Boolean(viewer && canSee(db, viewer, item.community));
};
/** A hidden item gets the same answer as a missing one. */
const load = (db, viewer, id) => {
  const item = db.prepare('SELECT * FROM items WHERE id = ?').get(id);
  if (!item || !canAccess(db, viewer, item)) throw new MeshError('not_found', `No item #${id}`);
  return item;
};
const assertNotScoped = (db, me, what) => { if (isScoped(db, me)) throw new MeshError('forbidden', `"${me}" is a scoped seat and cannot ${what}`); };
/** Somebody the chain of command names, or without one, an agent this hub has met or configured. */
const known = (db, name) => corpOf(db)?.known(name) ?? Boolean(db.prepare('SELECT 1 FROM agents WHERE name = :name UNION SELECT 1 FROM agent_cards WHERE name = :name UNION SELECT 1 FROM agent_communities WHERE agent = :name').get({ name }));
const assertSeats = (db, community, ...names) => {
  for (const name of names) if (!known(db, name) || !canSee(db, name, community)) throw new MeshError('invalid', `"${name}" is not a known agent with access to community "${community}"`);
};
/** A scoped seat must be able to see what it is given: only tasks in a community that lists it. */
const assertScopedCanHold = (db, name, community) => {
  if (isScoped(db, name) && !(community && db.prepare('SELECT 1 FROM agent_communities WHERE agent = ? AND community = ?').get(name, community))) throw new MeshError('invalid', `"${name}" is a scoped seat: it can only own a task in a community that lists it as a member`);
};
const assertVersion = (item, expected) => {
  if (expected === undefined && item.community) throw new MeshError('invalid', `Item #${item.id} needs expected_version: it is at version ${item.version}`);
  if (expected !== undefined && expected !== item.version) throw new MeshError('conflict', `Item #${item.id} is at version ${item.version}, not ${expected}. Read it again before changing it`);
};
const event = (db, id, actor, kind, detail = null) => db.prepare('INSERT INTO item_events (item_id, at, actor, kind, detail) VALUES (?, ?, ?, ?, ?)').run(id, Date.now(), actor, kind, detail);
const statusOf = item => item.status === 'done' && item.verified_version === item.version ? VERIFIED : item.status;
const approved = (db, item) => Boolean(item.verifier) && Boolean(db.prepare('SELECT 1 FROM item_approvals WHERE item_id = ? AND version = ? AND approver = ?').get(item.id, item.version, item.verifier));
const show = (db, item) => ({ id: item.id, title: item.title, body: item.body, assignee: item.owner, creator: item.creator, status: statusOf(item), version: item.version,
  ...(item.community && { community: item.community }), ...(item.verifier && { verifier: item.verifier, approved_version: approved(db, item) ? item.version : null }), ...(item.decision && { decision: item.decision, decided_by: item.decided_by }),
  created: new Date(item.created_at).toISOString(), updated: new Date(item.updated_at).toISOString() });

/** An agent may give an item to itself, or to an agent below it. */
const assertMayGive = (db, me, to) => {
  assertAgent(to);
  const corp = corpOf(db);
  if (corp && to !== me && !corp.canAssign(me, to)) throw new MeshError('forbidden', `"${me}" may only give work to agents below it in the chain of command, and "${to}" is not below "${me}"`);
};
/** Whoever holds an item, and anyone above them, may change it. */
const assertMayChange = (db, me, item) => {
  const corp = corpOf(db);
  if (me === item.verifier) return; // The verifier may send work back, whatever its rank.
  if (corp && me !== item.owner && !(corp.rank(me) < corp.rank(item.owner))) throw new MeshError('forbidden', `Item #${item.id} belongs to "${item.owner}". Only it, or an agent above it, can change it`);
  if (!corp && me !== item.owner && me !== item.creator) throw new MeshError('forbidden', `Item #${item.id} belongs to "${item.owner}". Only it or its creator can change it`);
};
/** A decision of the President closes a question. Nobody else can reopen it or change it. */
const assertNotDecided = (db, me, item) => {
  const corp = corpOf(db);
  if (item.status === 'decided' && !(corp ? corp.mayApprove(me) : me === item.decided_by)) throw new MeshError('forbidden', `Item #${item.id} was decided by "${item.decided_by}". That closes it. If you think the decision does not fit the facts, call item_flag_conflict: it goes to the President and nobody else`);
};

export function createItem(db, me, { title, body = '', assignee = me, verifier = null, community = null, idempotency_key: key = null }) {
  caller(me);
  text(title, MAX_TITLE, 'A title', 1); text(body, MAX_TEXT, 'The body');
  assertNotScoped(db, me, 'create items');
  assertMayGive(db, me, assignee);
  if (community !== null) {
    requireCommunity(db, me, community);
    if (verifier === null) throw new MeshError('invalid', 'A task in a community needs a verifier');
    assertSeats(db, community, assignee, verifier);
  }
  assertScopedCanHold(db, assignee, community);
  if (verifier !== null) {
    assertAgent(verifier);
    if (isScoped(db, verifier)) throw new MeshError('invalid', `"${verifier}" is a scoped seat and cannot verify`);
    if (verifier === assignee) throw new MeshError('invalid', 'The owner and the verifier must be different agents');
  }
  if (key !== null) text(key, MAX_TITLE, 'An idempotency key', 1);
  return tx(db, () => {
    const sent = key === null ? null : db.prepare('SELECT * FROM items WHERE creator = ? AND idempotency_key = ?').get(me, key);
    if (sent) { // A retry returns the item it made. The same key for different work is a mistake.
      const first = db.prepare("SELECT detail FROM item_events WHERE item_id = ? AND kind = 'created'").get(sent.id);
      if (sent.title !== title || sent.body !== body || first.detail !== assignee || sent.verifier !== verifier || sent.community !== community) throw new MeshError('conflict', `That idempotency key already made item #${sent.id} with different content`);
      return show(db, load(db, me, sent.id));
    }
    const now = Date.now(), id = Number(db.prepare('INSERT INTO items (title, body, owner, creator, verifier, community, idempotency_key, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)').run(title, body, assignee, me, verifier, community, key, now, now).lastInsertRowid);
    event(db, id, me, 'created', assignee);
    return show(db, load(db, me, id));
  });
}

export function assignItem(db, me, id, to, expectedVersion) {
  caller(me);
  return tx(db, () => {
    const item = load(db, me, id);
    assertNotDecided(db, me, item);
    assertNotScoped(db, me, 'hand items over');
    if (me === item.verifier) throw new MeshError('forbidden', `"${me}" verifies item #${id}, so it cannot hand it over`);
    assertVersion(item, expectedVersion);
    assertMayChange(db, me, item);
    assertMayGive(db, me, to);
    if (to === item.verifier) throw new MeshError('invalid', `"${to}" verifies item #${id}, so it cannot also own it`);
    if (item.community) assertSeats(db, item.community, to);
    assertScopedCanHold(db, to, item.community);
    if (to !== item.owner) {
      // A hand-over starts a new version. Reviewed work goes back to open: the new owner has not said it is done.
      const status = item.verifier && item.status === 'done' ? 'open' : item.status;
      db.prepare('UPDATE items SET owner = ?, status = ?, version = version + 1, updated_at = ? WHERE id = ?').run(to, status, Date.now(), id);
    }
    event(db, id, me, 'assigned', `${item.owner} -> ${to}`);
    return show(db, db.prepare('SELECT * FROM items WHERE id = ?').get(id)); // The one handing over may no longer see it.
  });
}

export function updateItem(db, me, id, status, note = '', expectedVersion) {
  caller(me);
  if (status !== VERIFIED && !STATUSES.includes(status)) throw new MeshError('invalid', `status must be one of ${[...STATUSES, VERIFIED].join(', ')}. Only the President can use item_decide`);
  text(note, MAX_TEXT, 'The note');
  return tx(db, () => {
    const item = load(db, me, id), was = statusOf(item);
    assertNotDecided(db, me, item);
    assertVersion(item, expectedVersion);
    if (status === VERIFIED) { assertNotScoped(db, me, 'verify items'); return verify(db, me, item, note); }
    assertMayChange(db, me, item);
    if (item.community && me !== item.owner && me !== item.verifier) throw new MeshError('forbidden', `Only the owner or the verifier can change item #${id}`);
    if (me === item.verifier && (item.status === 'cancelled' || !['open', 'in_progress', 'blocked'].includes(status))) throw new MeshError('forbidden', `The verifier can only send item #${id} back: open, in_progress or blocked`);
    if (status === 'done' && item.verifier && me !== item.owner) throw new MeshError('forbidden', `Only "${item.owner}" can say item #${id} is done`);
    // A note is new work, and so is reopening finished work: either starts a version that no earlier approval covers.
    const reopened = (item.status === 'done' || item.status === 'cancelled') && status !== item.status;
    const version = item.version + (note || reopened ? 1 : 0);
    db.prepare('UPDATE items SET status = ?, version = ?, updated_at = ? WHERE id = ?').run(status, version, Date.now(), id);
    event(db, id, me, 'status', `${was} -> ${status}${note ? `: ${note}` : ''}`);
    return show(db, load(db, me, id));
  });
}

/** Only the named verifier, only on done work, and only after it approved the current version. */
function verify(db, me, item, note) {
  if (me !== item.verifier) throw new MeshError('forbidden', item.verifier ? `Only "${item.verifier}" can verify item #${item.id}` : `Item #${item.id} has no verifier, so it cannot be verified`);
  if (note) throw new MeshError('invalid', 'A note would start a new version. Verify without one');
  if (item.status !== 'done') throw new MeshError('conflict', `Item #${item.id} is ${item.status}; only done work can be verified`);
  if (!approved(db, item)) throw new MeshError('conflict', `Version ${item.version} of item #${item.id} is not approved yet`);
  if (item.verified_version !== item.version) {
    db.prepare('UPDATE items SET verified_version = version, updated_at = ? WHERE id = ?').run(Date.now(), item.id);
    event(db, item.id, me, VERIFIED, `version ${item.version}`);
  }
  return show(db, load(db, me, item.id));
}

/** The verifier approves one exact version. Approval never carries to a later one. */
export function approveItem(db, me, id, version) {
  caller(me);
  return tx(db, () => {
    const item = load(db, me, id);
    assertNotDecided(db, me, item);
    assertNotScoped(db, me, 'approve items');
    if (me !== item.verifier) throw new MeshError('forbidden', item.verifier ? `Only "${item.verifier}" can approve item #${id}` : `Item #${id} has no verifier`);
    if (version !== item.version) throw new MeshError('conflict', `Version ${version} is not current; item #${id} is at version ${item.version}`);
    if (item.status === 'cancelled') throw new MeshError('conflict', `Item #${id} is cancelled`);
    if (!approved(db, item)) {
      db.prepare('INSERT INTO item_approvals (item_id, version, approver, at) VALUES (?, ?, ?, ?)').run(id, version, me, Date.now());
      event(db, id, me, 'approved', `version ${version}`);
    }
    return show(db, load(db, me, id));
  });
}

/** The President (or the human) closes a question. */
export function decideItem(db, me, id, decision) {
  caller(me);
  text(decision, MAX_TEXT, 'The decision', 1);
  const corp = corpOf(db);
  if (!corp?.mayApprove(me)) throw new MeshError('forbidden', corp ? 'Only the President can decide' : 'Decisions need the corp chain of command (config.local.yaml)');
  return tx(db, () => {
    const item = load(db, me, id);
    if (item.community) throw new MeshError('forbidden', `Item #${id} is a Hub-compatible task: decisions on it are not supported`);
    db.prepare("UPDATE items SET status = 'decided', decision = ?, decided_by = ?, updated_at = ? WHERE id = ?").run(decision, me, Date.now(), id);
    event(db, id, me, 'decided', decision);
    return show(db, load(db, me, id));
  });
}

/** The only thing a lower agent can do about a decision: tell the President there is a real conflict. It never reaches the human. */
export function flagConflict(db, me, id, why) {
  caller(me);
  text(why, MAX_TEXT - 100, 'The reason', 1);
  const corp = corpOf(db);
  if (!corp) throw new MeshError('forbidden', 'Conflicts go to the President, which needs the corp chain of command (config.local.yaml)');
  return tx(db, () => {
    const item = load(db, me, id);
    if (item.community) throw new MeshError('forbidden', `Item #${id} is a Hub-compatible task: conflict notices for it are not supported`);
    event(db, id, me, 'conflict', why);
    const sent = post(db, me, { to: corp.president, title: `Conflict on item #${id}: ${item.title}`.slice(0, 200), body: `Item #${id} (${item.status}${item.decision ? `, decided: ${item.decision}` : ''}). ${why}` });
    return { item: show(db, load(db, me, id)), sent_to: corp.president, message: sent.id };
  });
}

export function listItems(db, { assignee, status, open = false, viewer } = {}) {
  const rows = db.prepare(`SELECT * FROM items WHERE (:owner IS NULL OR owner = :owner) AND (:status IS NULL OR CASE WHEN status = 'done' AND verified_version = version THEN 'verified' ELSE status END = :status)
    AND (:open = 0 OR status IN ('open', 'in_progress', 'blocked')) ORDER BY id`).all({ owner: assignee ?? null, status: status ?? null, open: open ? 1 : 0 });
  return rows.filter(row => canAccess(db, viewer, row)).map(row => show(db, row));
}

export const itemHistory = (db, id, viewer) => { load(db, viewer, id); return db.prepare('SELECT at, actor, kind, detail FROM item_events WHERE item_id = ? ORDER BY id').all(id).map(e => ({ ...e, at: new Date(e.at).toISOString() })); };

// Open items: work that must not get lost. Every item has exactly one owner and a status, and lives in the database until it is done.
// With the corp tweaks on, the chain of command decides who may create, hand over and close items; the server enforces it.
import { MeshError, tx } from './db.mjs';
import { corpOf } from './corp.mjs';
import { post } from './forum.mjs';
import { assertAgent } from './scopes.mjs';

export const STATUSES = ['open', 'in_progress', 'blocked', 'done', 'cancelled'];
const MAX_TITLE = 200, MAX_TEXT = 8000;

const text = (value, max, what, min = 0) => {
  if (typeof value !== 'string' || value.trim().length < min || value.length > max) throw new MeshError('invalid', `${what} needs ${min ? `${min}-` : 'up to '}${max} characters`);
  return value;
};
const caller = me => assertAgent(me); // Items are for agents. The human acts through the President.
const load = (db, id) => {
  const item = db.prepare('SELECT * FROM items WHERE id = ?').get(id);
  if (!item) throw new MeshError('not_found', `No item #${id}`);
  return item;
};
const event = (db, id, actor, kind, detail = null) => db.prepare('INSERT INTO item_events (item_id, at, actor, kind, detail) VALUES (?, ?, ?, ?, ?)').run(id, Date.now(), actor, kind, detail);
const show = item => ({ id: item.id, title: item.title, body: item.body, assignee: item.owner, creator: item.creator, status: item.status, ...(item.decision && { decision: item.decision, decided_by: item.decided_by }),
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
  if (corp && me !== item.owner && !(corp.rank(me) < corp.rank(item.owner))) throw new MeshError('forbidden', `Item #${item.id} belongs to "${item.owner}". Only it, or an agent above it, can change it`);
  if (!corp && me !== item.owner && me !== item.creator) throw new MeshError('forbidden', `Item #${item.id} belongs to "${item.owner}". Only it or its creator can change it`);
};
/** A decision of the President closes a question. Nobody else can reopen it or change it. */
const assertNotDecided = (db, me, item) => {
  const corp = corpOf(db);
  if (item.status === 'decided' && !(corp ? corp.mayApprove(me) : me === item.decided_by)) throw new MeshError('forbidden', `Item #${item.id} was decided by "${item.decided_by}". That closes it. If you think the decision does not fit the facts, call item_flag_conflict: it goes to the President and nobody else`);
};

export function createItem(db, me, { title, body = '', assignee = me }) {
  caller(me);
  text(title, MAX_TITLE, 'A title', 1); text(body, MAX_TEXT, 'The body');
  assertMayGive(db, me, assignee);
  return tx(db, () => {
    const now = Date.now(), id = Number(db.prepare('INSERT INTO items (title, body, owner, creator, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)').run(title, body, assignee, me, now, now).lastInsertRowid);
    event(db, id, me, 'created', assignee);
    return show(load(db, id));
  });
}

export function assignItem(db, me, id, to) {
  caller(me);
  return tx(db, () => {
    const item = load(db, id);
    assertNotDecided(db, me, item);
    assertMayChange(db, me, item);
    assertMayGive(db, me, to);
    db.prepare('UPDATE items SET owner = ?, updated_at = ? WHERE id = ?').run(to, Date.now(), id);
    event(db, id, me, 'assigned', `${item.owner} -> ${to}`);
    return show(load(db, id));
  });
}

export function updateItem(db, me, id, status, note = '') {
  caller(me);
  if (!STATUSES.includes(status)) throw new MeshError('invalid', `status must be one of ${STATUSES.join(', ')}. Only the President can use item_decide`);
  text(note, MAX_TEXT, 'The note');
  return tx(db, () => {
    const item = load(db, id);
    assertNotDecided(db, me, item);
    assertMayChange(db, me, item);
    db.prepare('UPDATE items SET status = ?, updated_at = ? WHERE id = ?').run(status, Date.now(), id);
    event(db, id, me, 'status', `${item.status} -> ${status}${note ? `: ${note}` : ''}`);
    return show(load(db, id));
  });
}

/** The President (or the human) closes a question. */
export function decideItem(db, me, id, decision) {
  caller(me);
  text(decision, MAX_TEXT, 'The decision', 1);
  const corp = corpOf(db);
  if (!corp?.mayApprove(me)) throw new MeshError('forbidden', corp ? 'Only the President can decide' : 'Decisions need the corp chain of command (config.local.yaml)');
  return tx(db, () => {
    const item = load(db, id);
    db.prepare("UPDATE items SET status = 'decided', decision = ?, decided_by = ?, updated_at = ? WHERE id = ?").run(decision, me, Date.now(), id);
    event(db, id, me, 'decided', decision);
    return show(load(db, id));
  });
}

/** The only thing a lower agent can do about a decision: tell the President there is a real conflict. It never reaches the human. */
export function flagConflict(db, me, id, why) {
  caller(me);
  text(why, MAX_TEXT - 100, 'The reason', 1);
  const corp = corpOf(db);
  if (!corp) throw new MeshError('forbidden', 'Conflicts go to the President, which needs the corp chain of command (config.local.yaml)');
  return tx(db, () => {
    const item = load(db, id);
    event(db, id, me, 'conflict', why);
    const sent = post(db, me, { to: corp.president, title: `Conflict on item #${id}: ${item.title}`.slice(0, 200), body: `Item #${id} (${item.status}${item.decision ? `, decided: ${item.decision}` : ''}). ${why}` });
    return { item: show(load(db, id)), sent_to: corp.president, message: sent.id };
  });
}

export function listItems(db, { assignee, status, open = false } = {}) {
  const rows = db.prepare(`SELECT * FROM items WHERE (:owner IS NULL OR owner = :owner) AND (:status IS NULL OR status = :status)
    AND (:open = 0 OR status IN ('open', 'in_progress', 'blocked')) ORDER BY id`).all({ owner: assignee ?? null, status: status ?? null, open: open ? 1 : 0 });
  return rows.map(show);
}

export const itemHistory = (db, id) => { load(db, id); return db.prepare('SELECT at, actor, kind, detail FROM item_events WHERE item_id = ? ORDER BY id').all(id).map(e => ({ ...e, at: new Date(e.at).toISOString() })); };

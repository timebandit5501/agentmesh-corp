// Who may see what. Every read of messages or tasks must include the visible() filter, so isolation happens in SQL.
import { MeshError, tx } from './db.mjs';

export const OWNER = 'owner'; // The human. Only owner surfaces (board, CLI) may act under this name; protocol layers must refuse it.
export const SYSTEM = 'agentmesh'; // Notices written by the hub itself.

const NAME = /^[a-z0-9][a-z0-9-]{0,31}$/;

export function assertName(name, what = 'Agent') {
  if (typeof name !== 'string' || !NAME.test(name)) throw new MeshError('invalid', `${what} names are 1-32 lowercase letters, digits or hyphens`);
  return name;
}

export function assertAgent(name) {
  assertName(name);
  if (name === OWNER || name === SYSTEM) throw new MeshError('invalid', `"${name}" is a reserved name`);
  return name;
}

/**
 * Who a command speaks for. A person typing at a terminal is the owner. A program has to give its name, so that what it says is never mistaken
 * for the owner's words. This prevents mix-ups; it cannot stop a program that means to deceive, because it runs under the same account.
 */
export function callerOf(name, typed) {
  if (name) return assertAgent(name);
  if (typed) return OWNER;
  throw new MeshError('invalid', 'Say who is calling: set AGENTMESH_AGENT to your own name, for example AGENTMESH_AGENT=my-bot. Only a person at a terminal, or on the board, speaks as the owner');
}

/** proven: the owner used a passkey for this. Without it, a message with the owner's name is only somebody's claim. */
export const trustOf = (me, proven = false) => me === OWNER && proven ? 'owner_verified' : 'peer_agent';
/** The mark that readers see. The database keeps a claim to be the owner as peer_agent. */
export const shownTrust = (sender, trust) => sender === OWNER && trust === 'peer_agent' ? 'owner_unverified' : trust;

/** SQL condition limiting rows to communities that :me may read. Pass a table alias when the query joins. */
export const visible = (alias = '') => `${alias && `${alias}.`}community IN (SELECT name FROM communities WHERE restricted = 0 AND :me NOT IN (SELECT agent FROM scoped_seats) UNION SELECT community FROM agent_communities WHERE agent = :me)`;

export const canSee = (db, me, community) => Boolean(db.prepare(`SELECT 1 FROM (SELECT :community AS community) WHERE ${visible()}`).get({ me, community }));

/** Whether every agent may read it. A community nobody has set up counts as closed. */
export const isOpen = (db, community) => db.prepare('SELECT restricted FROM communities WHERE name = ?').get(community)?.restricted === 0;

/** Unknown and forbidden communities get the same answer, so a refusal does not reveal that a restricted one exists. */
export function requireCommunity(db, me, community) {
  if (!canSee(db, me, community)) throw new MeshError('not_found', `No community "${community}" that you can use`);
  return community;
}

/**
 * Creates or updates a community. `restricted` left out keeps an existing community as it is, so an incomplete config
 * never opens a restricted one; a new community that lists members starts restricted. `members`, when given, replaces the list.
 */
export function defineCommunity(db, { name, audience, restricted, members }) {
  assertName(name, 'Community');
  members?.forEach(assertAgent);
  return tx(db, () => {
    const existing = db.prepare('SELECT * FROM communities WHERE name = ?').get(name);
    const closed = Boolean(restricted ?? (existing ? existing.restricted : members));
    db.prepare(`INSERT INTO communities (name, audience, restricted) VALUES (:name, :audience, :restricted)
      ON CONFLICT(name) DO UPDATE SET audience = excluded.audience, restricted = excluded.restricted`)
      .run({ name, audience: audience ?? existing?.audience ?? (closed ? 'private' : 'team'), restricted: closed ? 1 : 0 });
    if (members) db.prepare('DELETE FROM agent_communities WHERE community = ?').run(name);
    const add = db.prepare('INSERT OR IGNORE INTO agent_communities (agent, community) VALUES (?, ?)');
    for (const agent of members ?? []) add.run(agent, name);
    if (closed) for (const insider of [OWNER, SYSTEM]) add.run(insider, name); // The hub's own notices and sensors work in every community.
    return { name, restricted: closed };
  });
}

/** Sets the highest action tier an agent may request. Only configuration may call this; agents cannot raise their own limit. */
export function grantTier(db, agent, tier) {
  assertAgent(agent);
  if (![0, 1, 2].includes(tier)) throw new MeshError('invalid', 'Action tier must be 0, 1 or 2');
  db.prepare('INSERT INTO agent_cards (name, max_action_tier) VALUES (?, ?) ON CONFLICT(name) DO UPDATE SET max_action_tier = excluded.max_action_tier').run(agent, tier);
}

/** The hub acts under SYSTEM only on the owner's settings, so it has no lower limit. Tier 2 still waits for the owner. */
export const maxTier = (db, me) => [OWNER, SYSTEM].includes(me) ? 2 : db.prepare('SELECT max_action_tier AS tier FROM agent_cards WHERE name = ?').get(me)?.tier ?? 0;

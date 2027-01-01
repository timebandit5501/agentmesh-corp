// Corp tweaks: a strict chain of command, read from config.local.yaml next to mesh.yaml (git-ignored, never committed).
// Without that file nothing here is active and AgentMesh behaves as upstream does.
//
//   chain:                       # highest first. One rank per entry.
//     - [owner]                  # rank 0: the human. Always the built-in "owner".
//     - [president]              # rank 1: exactly one agent, the only one that may speak for or ask the human.
//     - [lead-a, lead-b]         # rank 2 and below: any number of agents per rank.
//     - [worker-a]
//   wake:                        # optional: an HTTP push per agent, sent whenever it is @tagged or addressed
//     lead-a: { url: "http://127.0.0.1:9301/wake", secret: "shared secret for that endpoint" }
//   wake_max_per_hour: 30        # optional loop guard per agent
import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { parse } from 'yaml';
import { z } from 'zod';
import { MeshError, tx } from './db.mjs';
import { OWNER, SYSTEM, assertAgent } from './scopes.mjs';

const name = z.string().regex(/^[a-z0-9][a-z0-9-]{0,31}$/, 'use 1-32 lowercase letters, digits or hyphens');
const schema = z.strictObject({
  chain: z.array(z.array(name).min(1)).min(2),
  wake: z.record(name, z.strictObject({ url: z.url({ protocol: /^https?$/ }), secret: z.string().min(1).max(500).optional() })).default({}),
  wake_max_per_hour: z.number().int().min(1).max(1000).default(30),
  scoped: z.array(name).default([]), // Seats that only read and update their own tasks in communities they are members of.
});

/** Builds the rules from a plain object. Throws a readable Error when the table is not a clean chain. */
export function makeCorp(raw) {
  const { chain, wake, wake_max_per_hour: wakeMax, scoped } = schema.parse(raw);
  if (chain[0].length !== 1 || chain[0][0] !== OWNER) throw new Error(`config.local: the first rank must be exactly [${OWNER}]`);
  if (chain[1].length !== 1) throw new Error('config.local: the second rank must be exactly one agent, the President');
  const rank = new Map([[OWNER, 0]]);
  chain.slice(1).forEach((names, index) => names.forEach(agent => {
    assertAgent(agent);
    if (rank.has(agent)) throw new Error(`config.local: "${agent}" is in the chain twice`);
    rank.set(agent, index + 1);
  }));
  for (const agent of Object.keys(wake)) if (!rank.has(agent) || agent === OWNER) throw new Error(`config.local: wake.${agent} is not an agent in the chain`);
  for (const agent of scoped) if (!rank.has(agent) || rank.get(agent) < 2) throw new Error(`config.local: scoped "${agent}" must be an agent below the President`);
  const president = chain[1][0], depth = chain.length;
  const rankOf = who => who === SYSTEM ? 0 : rank.get(who) ?? depth; // An agent that is not in the table sits below everyone.
  return {
    scoped, isScoped: who => scoped.includes(who),
    president, wake: new Map(Object.entries(wake)), wakeMax, known: name => rank.has(name),
    rank: rankOf,
    /** Strictly above: nobody gives work to their own rank or to a superior. */
    canAssign: (from, to) => to !== OWNER && rankOf(from) < rankOf(to),
    /** Only the President (and the human) may mark a message as approved by the human, or address the human. */
    mayApprove: who => who === OWNER || who === president,
    mayAskOwner: who => who === OWNER || who === SYSTEM || who === president,
    isPresident: who => who === president,
  };
}

/** Rules are not switched on over unfinished tasks that they would leave impossible to finish. */
const assertBindings = (db, corp) => {
  const open = db.prepare("SELECT id, verifier FROM items WHERE verifier IS NOT NULL AND status IN ('open', 'in_progress', 'blocked', 'done') AND verified_version IS NOT version").all();
  const stuck = open.find(item => corp.isScoped(item.verifier));
  if (stuck) throw new Error(`config.local: "${stuck.verifier}" cannot be scoped while it verifies unfinished item #${stuck.id}`);
};

/** A scoped seat reads only communities that list it. Written only when it differs. */
const syncScoped = (db, corp) => {
  const want = [...(corp?.scoped ?? [])].sort().join(), have = db.prepare('SELECT agent FROM scoped_seats ORDER BY agent').all().map(row => row.agent).join();
  if (want === have) return;
  tx(db, () => { // Only seats that really left are deleted: deleting one ends its connector sign-ins.
    const out = db.prepare('DELETE FROM scoped_seats WHERE agent = ?');
    for (const { agent } of db.prepare('SELECT agent FROM scoped_seats').all()) if (!corp?.scoped.includes(agent)) out.run(agent);
    for (const agent of corp?.scoped ?? []) db.prepare('INSERT OR IGNORE INTO scoped_seats (agent) VALUES (?)').run(agent);
  });
};

const loaded = new WeakMap();
/** The rules for this database, or null when the corp tweaks are off. Read once per connection; restart to change them. */
export function corpOf(db) {
  if (loaded.has(db)) return loaded.get(db);
  let corp = null;
  const file = db.location?.();
  if (file) {
    const path = join(dirname(file), 'config.local.yaml');
    if (existsSync(path)) {
      try { corp = makeCorp(parse(readFileSync(path, 'utf8'))); assertBindings(db, corp); } catch (error) { throw new Error(`${path}: ${error.message}`); } // A broken table must not mean "no rules".
    }
  }
  syncScoped(db, corp);
  loaded.set(db, corp);
  return corp;
}
/** For tests and for code that already holds the rules. */
export const useCorp = (db, corp) => {
  const rules = corp ? (corp.canAssign ? corp : makeCorp(corp)) : null;
  if (rules) assertBindings(db, rules);
  syncScoped(db, rules);
  loaded.set(db, rules);
  return rules;
};

/** Throws unless `me` outranks `target`. No-op when the corp tweaks are off. */
export function assertCanAssign(db, me, target) {
  const corp = corpOf(db);
  if (!corp || me === OWNER || me === SYSTEM) return;
  if (!corp.canAssign(me, target)) throw new MeshError('forbidden', `"${me}" may only give work to agents below it in the chain of command, and "${target}" is not below "${me}"`);
}

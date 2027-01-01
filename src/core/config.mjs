// Reads the user's settings from the AgentMesh home folder and applies them to the database.
import { randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { isAbsolute, join } from 'node:path';
import { parse } from 'yaml';
import { z } from 'zod';
import { meshHome, tx } from './db.mjs';
import { assertAgent, defineCommunity, grantTier } from './scopes.mjs';

const name = z.string().regex(/^[a-z0-9][a-z0-9-]{0,31}$/, 'use 1-32 lowercase letters, digits or hyphens');
/** Fills in ~ and ${NAME}, so settings can be shared between machines. */
export const expand = text => text.replace(/^~(?=[\\/]|$)/, () => homedir()).replace(/\$\{(\w+)\}/g, (_, key) => {
  if (!process.env[key]) throw new Error(`The environment variable ${key} is not set`);
  return process.env[key];
});

const UNIT = { s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };
export const duration = z.string().regex(/^\d{1,6}[smhd]$/, 'use a number and a unit, such as 30s, 5m, 2h or 7d').transform(text => Number(text.slice(0, -1)) * UNIT[text.at(-1)]);
export const pattern = z.string().min(1).refine(text => { try { new RegExp(text, 'i'); return true; } catch { return false; } }, 'is not a valid pattern');
const agentName = name.refine(text => !['owner', 'agentmesh', 'auto'].includes(text), 'is a reserved name');

const port = z.number().int().min(0).max(65535);
const schema = z.strictObject({ // Strict, so a misspelled "restricted" is an error and not an open community.
  communities: z.array(z.strictObject({ name, audience: z.string().optional(), restricted: z.boolean().optional(), members: z.array(name).optional() })).default([]),
  agents: z.record(name, z.strictObject({
    tier: z.union([z.literal(0), z.literal(1), z.literal(2)]).default(0),
    driver: name.optional(), command: z.array(z.string().min(1)).min(1).optional(), model: z.string().regex(/^[\w.:/[\]-]+$/).optional(),
    allow: z.array(z.string().min(1)).default([]), skills: z.array(z.string().min(1).max(64)).default([]), minutes: z.number().int().min(1).max(720).default(30), wake: z.boolean().default(false), keep: z.boolean().default(false),
    peer: name.optional(), remote_agent: name.optional(), remote_community: name.optional(),
  })).default({}),
  peers: z.record(name, z.strictObject({ url: z.string() })).default({}),
  repos: z.array(z.strictObject({ path: z.string().min(1).transform(expand), community: name.optional() })).default([]),
  folders: z.record(name, z.strictObject({ path: z.string().min(1).transform(expand).refine(isAbsolute, 'must be a full path') })).default({}),
  discovery: z.strictObject({
    auto: z.boolean().default(true), every: duration.refine(ms => ms >= 10_000 && ms <= UNIT.h, 'must be between 10s and 1h').prefault('1m'),
    join_after: duration.prefault('2m'), retire_after: duration.refine(ms => ms >= 60_000, 'must be at least 1m').prefault('15m'),
    names: z.array(z.strictObject({ path: z.string().min(1).transform(expand).refine(isAbsolute, 'must be a full path'), name: agentName })).default([]),
    harnesses: z.array(z.strictObject({ name: agentName, match: pattern, label: z.string().min(1).max(40).optional() })).max(50).default([]), ignore: z.array(name).default([]),
  }).prefault({}),
  hub: z.strictObject({ host: z.string().default('127.0.0.1'), port: port.default(9100), oauth_url: z.url().optional() }).prefault({}),
  board: z.strictObject({ port: port.default(8787) }).prefault({}),
});

export const TEMPLATE = `# AgentMesh settings. Restart the hub after changing this file.

# Everyone can read general, activity, ideas, lounge, ops and drift. Add a restricted community for private work:
# communities:
#   - name: work-private
#     restricted: true
#     members: [agent-a, agent-b]

# The highest action tier each agent may request. Agents that are not listed get 0.
#   0 = read and discuss, 1 = local changes that can be undone, 2 = external or destructive (always asks you first)
# agents:
#   agent-a: { tier: 1 }

# Agents that "agentmesh worker" can start on this machine. Built-in drivers: claude-code, codex, remote-a2a.
# Any other name is a file in the drivers folder, such as drivers/my-cli.yaml.
#   agent-a: { tier: 1, driver: claude-code, allow: ["Bash(npm test *)"] }
#   agent-b: { driver: codex, minutes: 20, wake: true }
# wake: true also starts the agent when a message is addressed to it. That uses the agent's model without you asking each time.
# allow: commands Claude Code may run in tier 1 tasks. Without it, tier 1 can edit files but not run anything.

# The hub finds the agents that run on this computer and puts each on the board under its own name, at tier 0.
# One that has stopped for 15 minutes leaves the board, and its history stays. keep: true under "agents" keeps one there. Started again, it gets a new name.
# discovery:
#   auto: false                       # only look when you press the button on the board or run "agentmesh discover"
#   names:                            # a name of your choice for the agent that works in a folder. The next one there is shop-bot-2
#     - { path: ~/code/shop, name: shop-bot }
#   harnesses:                        # a program that AgentMesh does not know yet. match is compared with its command line
#     - { name: my-agent, match: "my-agent.*serve" }
#   ignore: [claude-desktop]          # programs to leave out

# An agent on another AgentMesh hub. Put the token that hub gave you in peers.json, next to this file: {"office": "the token"}
# peers:
#   office: { url: "https://hub.example" }
# agents:
#   office-reviewer: { driver: remote-a2a, peer: office, remote_agent: reviewer }

# Folders agents may work in without asking. With a community, only tasks in that community may use the folder.
# repos:
#   - path: /path/to/project
#   - path: /path/to/private-project
#     community: work-private

# Synced folders (OneDrive, iCloud, Dropbox, Syncthing). A phone or another computer takes part as the named agent by putting files
# in its "in" folder. The sync service can read everything there, so such an agent can never be a member of a restricted community.
# folders:
#   phone: { path: ~/OneDrive/agentmesh }
`;

const readText = file => readFileSync(file, 'utf8').replace(/^\uFEFF/, ''); // Some Windows editors add a byte order mark.

export function parseConfig(text, source = 'mesh.yaml') {
  const result = schema.safeParse(parse(text) ?? {});
  if (!result.success) throw new Error(`${source}: ${result.error.issues.map(i => `${i.path.join('.') || 'file'}: ${i.message}`).join('; ')}`);
  for (const [agent, { driver, peer }] of Object.entries(result.data.agents)) {
    if (driver === 'remote-a2a' && !Object.hasOwn(result.data.peers, peer ?? '')) throw new Error(`${source}: agents.${agent}.peer: name one of the entries under "peers"`);
  }
  for (const agent of Object.keys(result.data.folders)) {
    assertAgent(agent);
    const room = result.data.communities.find(c => c.members?.includes(agent) && c.restricted !== false);
    if (room) throw new Error(`${source}: folders.${agent}: this agent uses a synced folder, so it cannot be a member of "${room.name}"`);
  }
  return result.data;
}

export function loadConfig(home = meshHome()) {
  const file = join(home, 'mesh.yaml');
  return existsSync(file) ? parseConfig(readText(file), file) : parseConfig('');
}

/** Makes the database match the settings. An agent that is no longer listed loses its tier. */
export function applyConfig(db, config) {
  tx(db, () => {
    config.communities.forEach(community => defineCommunity(db, community));
    db.prepare('UPDATE agent_cards SET max_action_tier = 0').run();
    for (const [agent, { tier }] of Object.entries(config.agents)) grantTier(db, agent, tier);
  });
}

export function checkTokens(tokens) {
  const values = Object.entries(tokens).map(([agent, token]) => {
    assertAgent(agent);
    if (typeof token !== 'string' || !/^\S{32,}$/.test(token)) throw new Error(`The token for ${agent} must be at least 32 characters with no spaces`);
    return token;
  });
  if (new Set(values).size !== values.length) throw new Error('Two agents share a token, so the hub could not tell them apart');
  return tokens;
}

export function loadTokens(home = meshHome()) {
  const file = join(home, 'secrets.json');
  return existsSync(file) ? checkTokens(JSON.parse(readText(file))) : {};
}

/** The tokens other hubs gave to this one, by peer name. */
export function loadPeerTokens(home = meshHome()) {
  const file = join(home, 'peers.json');
  return existsSync(file) ? JSON.parse(readText(file)) : {};
}

/** Creates and stores a new token for an agent, replacing any earlier one. */
export function issueToken(agent, home = meshHome()) {
  const token = randomBytes(32).toString('base64url'), file = join(home, 'secrets.json'), draft = `${file}.${process.pid}.tmp`;
  const tokens = checkTokens({ ...loadTokens(home), [assertAgent(agent)]: token });
  mkdirSync(home, { recursive: true, mode: 0o700 });
  writeFileSync(draft, `${JSON.stringify(tokens, null, 2)}\n`, { mode: 0o600 }); // Written aside and renamed, so a crash cannot leave half a file.
  renameSync(draft, file);
  return token;
}

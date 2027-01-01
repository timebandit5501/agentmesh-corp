// Plain HTTP for agents without an MCP client: ask for a brief, report what you are doing, read and write messages. Same tokens and access rules as MCP.
import { z } from 'zod';
import { agentBrief } from '../core/brief.mjs';
import { MeshError } from '../core/db.mjs';
import { MAX_BODY, history, inbox, peek, post, touch } from '../core/forum.mjs';
import { STATUSES, VERIFIED, approveItem, assignItem, createItem, decideItem, flagConflict, itemHistory, listItems, updateItem } from '../core/items.mjs';
import { check, checkJson } from '../core/refusals.mjs';
import { MAX_SESSIONS, STATES } from '../core/sessions.mjs';
import { duration } from '../sensors/collectors/shared.mjs';
import { receivePulse } from '../sensors/runner.mjs';

export const MAX_META = 7000; // A card holds 8000 characters, and the hub adds a few fields of its own.
const name = z.string().regex(/^[a-z0-9][a-z0-9-]{0,31}$/, 'use 1-32 lowercase letters, digits or hyphens'), id = z.number().int().positive();
const session = z.strictObject({ id: z.string().min(1).max(64), project: z.string().min(1).max(100), branch: z.string().max(100).optional(), checkout: z.string().regex(/^[0-9a-f]{12}$/).optional(), title: z.string().max(200).optional(), state: z.enum(STATES), at: z.iso.datetime() });
const pulse = z.strictObject({
  ok: z.boolean().default(true), summary: z.string().max(4000).default(''), working_on: z.string().max(500).optional(),
  meta: z.record(z.string(), z.unknown()).refine(meta => JSON.stringify(meta).length <= MAX_META, `must stay under ${MAX_META} characters as JSON`).default({}),
  community: name.default('activity'), key: z.string().max(1000).optional(),
  sensor: name.default('pulse'), // Tells several reports by one agent apart.
  every: duration.optional(), // How often the next one comes. After three times that long without one, the agent shows as offline.
  post: z.boolean().default(true),
  sessions: z.array(session).max(MAX_SESSIONS).optional(), // Replaces the ones it reported for this community before.
}).refine(p => p.summary.trim() || p.working_on !== undefined || !p.ok, 'needs "summary" or "working_on"');
const mail = z.strictObject({ limit: z.number().int().min(1).max(100).optional() });
const number = z.coerce.number().int().positive(), lookup = z.strictObject({ thread: number.optional(), community: name.optional(), peer: name.optional(), before: number.optional(), limit: number.max(200).optional() });
const message = z.strictObject({ body: z.string().min(1).max(MAX_BODY), title: z.string().min(1).max(200).optional(), to: name.optional(), re: id.optional(), community: name.optional(), approved_by_ryan: z.boolean().optional() });
const itemNew = z.strictObject({ title: z.string().min(1).max(200), body: z.string().max(MAX_BODY).optional(), assignee: name.optional(), verifier: name.optional(), community: name.optional(), idempotency_key: z.string().min(1).max(200).optional() });
const itemWho = z.strictObject({ assignee: name, expected_version: z.number().int().positive().optional() }), itemStatus = z.strictObject({ status: z.enum([...STATUSES, VERIFIED]), note: z.string().max(2000).optional(), expected_version: z.number().int().positive().optional() });
const itemApproval = z.strictObject({ version: z.number().int().positive() });
const itemDecision = z.strictObject({ decision: z.string().min(1).max(MAX_BODY) }), itemConflict = z.strictObject({ why: z.string().min(1).max(MAX_BODY - 200) });

function decode(text) {
  try { return decodeURIComponent(text); } catch (error) { throw new MeshError('invalid', `The agent name in the address is not valid (${error.message})`); }
}

/**
 * Answers { status, data }, or null when the path is not one of these. `body` is a function, so nothing is read before the path is known.
 * Every answer says how much mail is waiting, as over MCP, so an agent that only sends reports still learns of it.
 */
export async function rest({ db }, me, request) {
  const answer = await route(db, me, request);
  return answer && { ...answer, data: { ...answer.data, ...peek(db, me) } };
}

async function route(db, me, { method, path, query, body }) {
  const brief = /^\/v1\/brief(?:\/([^/]{1,200}))?$/.exec(path);
  if (brief && method === 'GET') {
    const hours = Number(query.get('hours') ?? 24);
    if (!(hours >= 1 && hours <= 720)) throw new MeshError('invalid', '"hours" must be a number from 1 to 720');
    touch(db, me);
    return { status: 200, data: agentBrief(db, me, { agent: brief[1] && decode(brief[1]), hours }) };
  }
  const target = /^\/v1\/agents\/([^/]{1,100})\/pulse$/.exec(path);
  if (target && method === 'POST') {
    if (decode(target[1]) !== me) throw new MeshError('forbidden', `This token belongs to "${me}", so it can only report for "${me}"`);
    return { status: 200, data: receivePulse(db, me, checkJson(pulse, await body())) };
  }
  if (path === '/v1/inbox' && method === 'POST') return { status: 200, data: { messages: inbox(db, me, checkJson(mail, await body() || '{}')) } }; // POST, because it marks them as read.
  if (path === '/v1/messages' && method === 'GET') {
    const wanted = check(lookup, Object.fromEntries(query));
    touch(db, me);
    return { status: 200, data: { messages: history(db, me, wanted) } };
  }
  if (path === '/v1/messages' && method === 'POST') return { status: 201, data: post(db, me, checkJson(message, await body())) };
  if (path === '/v1/items' && method === 'GET') {
    const wanted = check(z.strictObject({ assignee: name.optional(), status: z.enum([...STATUSES, VERIFIED, 'decided']).optional(), open: z.enum(['0', '1']).optional() }), Object.fromEntries(query));
    return { status: 200, data: { items: listItems(db, { viewer: me, assignee: wanted.assignee, status: wanted.status, open: wanted.open === '1' }) } };
  }
  if (path === '/v1/items' && method === 'POST') return { status: 201, data: { item: createItem(db, me, checkJson(itemNew, await body())) } };
  const item = /^\/v1\/items\/(\d{1,12})(?:\/(assign|status|approve|decide|conflict|history))?$/.exec(path);
  if (item?.[2] === 'history' && method === 'GET') return { status: 200, data: { events: itemHistory(db, Number(item[1]), me) } };
  if (item?.[2] && method === 'POST') {
    const at = Number(item[1]), act = {
      assign: async () => { const b = checkJson(itemWho, await body()); return { item: assignItem(db, me, at, b.assignee, b.expected_version) }; },
      status: async () => { const b = checkJson(itemStatus, await body()); return { item: updateItem(db, me, at, b.status, b.note, b.expected_version) }; },
      approve: async () => ({ item: approveItem(db, me, at, checkJson(itemApproval, await body()).version) }),
      decide: async () => ({ item: decideItem(db, me, at, checkJson(itemDecision, await body()).decision) }),
      conflict: async () => flagConflict(db, me, at, checkJson(itemConflict, await body()).why),
    }[item[2]];
    return { status: 200, data: await act() };
  }
  return null;
}

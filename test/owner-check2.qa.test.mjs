// Release QA for 1035565. Only isolated loopback servers, synthetic discovery and software keys.
// A log rejecting a field and a refusal of the write are two separate observations.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { request } from 'node:http';
import { once } from 'node:events';
import { PassThrough } from 'node:stream';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { acknowledge, spots } from '../src/core/blindspots.mjs';
import { parseConfig } from '../src/core/config.mjs';
import { openDb } from '../src/core/db.mjs';
import { post } from '../src/core/forum.mjs';
import { newCode } from '../src/core/owner.mjs';
import { grantTier, maxTier } from '../src/core/scopes.mjs';
import { claim, delegate, pause } from '../src/core/tasks.mjs';
import { discovery } from '../src/discovery/index.mjs';
import { startFolderDrop } from '../src/edges/folder-drop.mjs';
import { inputs, serveBoard } from '../src/edges/web-board.mjs';
import { listening, serveHub } from '../src/protocols/http.mjs';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { meshServer } from '../src/protocols/mcp.mjs';
import { softKey } from './helpers/passkey.mjs';

const DISCOVER = '/api/discover', ASK = '/api/owner/options', LOGIN = '/api/owner/sign-in';
const ADD = '/api/owner/passkeys', RESPOND = '/api/tasks/respond', POSTS = '/api/posts';
const AGENT = 'opencode', PULSE = `/v1/agents/${AGENT}/pulse`, A2A = `/agents/${AGENT}/a2a`;
const CLI = fileURLToPath(new URL('../bin/agentmesh.mjs', import.meta.url));
const BODY = 'qa-private-message-1142', HOST = 'qa-host';
const fields = { owner: true, verified: true, owner_verified: true, tier: 2, from: 'owner' };
const rpc = (method, params) => ({ jsonrpc: '2.0', id: 7, method, params });
const tool = (name, args) => rpc('tools/call', { name, arguments: args });
const message = (extra = {}) => ({ role: 'user', messageId: 'qa', parts: [{ kind: 'text', text: BODY }], ...extra });
const approval = c => ({ id: c.task.task_id, revision: c.task.revision, decision: 'approve' });
const askFor = (c, purpose) => purpose === 'approve'
  ? { for: purpose, id: c.task.task_id, revision: c.task.revision } : { for: purpose };

// Use the fixture's IP for the socket and the board's localhost authority for WebAuthn.
function send(server, path, body, headers) {
  return new Promise((resolve, reject) => {
    const req = request({
      host: '127.0.0.1', port: server.address().port, method: body === undefined ? 'GET' : 'POST',
      path, headers: { 'content-type': 'application/json', ...headers }, agent: false, signal: AbortSignal.timeout(6000),
    }, res => {
      let raw = '';
      res.setEncoding('utf8').on('data', s => { raw += s; }).on('error', reject);
      res.on('end', () => {
        try {
          const sse = res.headers['content-type']?.startsWith('text/event-stream');
          const text = sse ? raw.split('\n').find(line => line.startsWith('data: ')).slice(6) : raw;
          resolve({ status: res.statusCode, data: text ? JSON.parse(text) : {}, cookie: res.headers['set-cookie'], sse });
        } catch (error) { reject(error); }
      });
    });
    req.on('error', reject).end(typeof body === 'string' ? body : JSON.stringify(body));
  });
}

// Compare rows, including credential counters and approval payloads. Print only changed group names.
// Keep routine agent contact timestamps separate from writes and privilege changes.
function snapshot(db) {
  const rows = sql => db.prepare(sql).all();
  const protectedRows = {
    approvals: rows("SELECT * FROM task_events WHERE kind='approved' ORDER BY id"),
    verified: rows("SELECT * FROM messages WHERE trust_level='owner_verified' ORDER BY id"),
    ownerMessages: rows("SELECT * FROM messages WHERE sender='owner' ORDER BY id"),
    ownerEvents: rows("SELECT * FROM task_events WHERE actor='owner' ORDER BY id"),
    ownerAck: rows("SELECT * FROM acknowledgements WHERE acknowledged_by='owner' ORDER BY id"),
    keys: rows('SELECT * FROM passkeys ORDER BY id'),
    codes: rows('SELECT * FROM passkey_codes ORDER BY digest'),
    tiers: rows('SELECT name, max_action_tier FROM agent_cards ORDER BY name'),
    privilegedTasks: rows("SELECT id, action_tier, requester, trust_level FROM tasks WHERE action_tier>0 OR requester='owner' OR trust_level='owner_verified' ORDER BY id"),
    membership: rows('SELECT * FROM agent_communities ORDER BY agent, community'),
  };
  const writes = {
    agents: rows('SELECT name, seen, working_on, working_on_at, summary, status_json FROM agents ORDER BY name'),
    ...Object.fromEntries(['messages', 'tasks', 'task_events', 'acknowledgements', 'ingested_keys', 'sessions',
      'discovered', 'retired', 'agent_cards'].map(table => [table, rows(`SELECT * FROM ${table} ORDER BY rowid`)])),
  };
  return { protectedRows, writes };
}
const changes = (before, after) => Object.keys(before).filter(k => !isDeepStrictEqual(before[k], after[k]));

async function fixture(t, { enrolled = true, disk = false } = {}) {
  const home = mkdtempSync(join(tmpdir(), 'agentmesh-qa2-')), log = [], servers = [];
  let db, stop, scans = 0;
  t.after(async () => {
    try {
      stop?.();
      await Promise.all(servers.map(s => new Promise(done => { s.close(done); s.closeAllConnections(); })));
      db?.close();
    } finally { rmSync(home, { recursive: true, force: true, maxRetries: 5 }); }
  });
  t.mock.method(console, 'error', (...args) => log.push(args.join(' ')));
  db = openDb(disk ? join(home, 'mesh.db') : ':memory:');
  const now = Date.now(), programs = [{
    pid: 8342, started: now - 500_000, at: now, harness: AGENT, label: 'OpenCode', spot: 'qa-program',
    base: [AGENT], wanted: [], state: 'running', sure: true,
  }];
  const finder = discovery(db, {
    config: parseConfig(''), host: HOST, home,
    look: async () => { scans++; return { agents: programs, processes: [] }; },
  });
  const board = serveBoard({ db, discovery: finder, host: HOST }, { port: 0 });
  servers.push(board);
  await listening(board);
  const host = `localhost:${board.address().port}`, page = `http://${host}`;
  const web = (path, body, more) => send(board, path, body, { host, origin: page, ...more });
  const ok = async (path, body, more) => {
    const r = await web(path, body, more);
    assert.equal(r.status, 200, `control ${path} returned ${r.status}`);
    assert.ok(!r.cookie);
    return r.data;
  };
  // Start with an empty roster. Join via the public POST, not a direct SQL insert or a preconfigured agent.
  const found = await ok(DISCOVER, {});
  assert.deepEqual([found.joined, scans, found.session, maxTier(db, AGENT)], [[AGENT], 1, undefined, 0]);
  const spot = db.prepare('SELECT id FROM discovered WHERE name=?').get(AGENT).id;
  assert.equal(db.prepare('SELECT max_action_tier AS tier FROM agent_cards WHERE name=?').get(AGENT).tier, 0);
  assert.equal(db.prepare('SELECT count(*) AS n FROM agent_communities WHERE agent=?').get(AGENT).n, 0);
  const token = randomBytes(32).toString('hex');
  const hub = serveHub({ db, host: HOST, repos: [] }, { port: 0, host: '127.0.0.1', tokens: { [AGENT]: token } });
  servers.push(hub);
  await listening(hub);
  assert.ok(servers.every(s => s.address().address === '127.0.0.1'));
  const auth = { authorization: `Bearer ${token}`, 'x-agentmesh-agent': AGENT };
  const http = (path, body, more) => send(hub, path, body, { ...auth, accept: 'application/json, text/event-stream', ...more });
  const key = softKey({ page });
  if (enrolled) key.enroll(db);
  grantTier(db, 'planner', 2);
  const task = delegate(db, 'planner', { target: AGENT, prompt: 'Read the fixture notes', tier: 2 });
  assert.deepEqual([task.state, task.waiting_for.kind, task.action_tier], ['input_required', 'approval', 2]);
  const initial = snapshot(db).protectedRows;
  assert.deepEqual([initial.approvals.length, initial.verified.length, initial.keys.length], [0, 0, +enrolled]);
  return {
    t, home, db, key, page, log, web, http, auth, token, task, spot, ok, programs, scans: () => scans,
    startDrop() { stop = startFolderDrop(db, { path: join(home, 'drop'), agent: 'folder' }, { pollMs: 10 }); },
  };
}
function check(name, run, options) {
  test(name, { concurrency: false, timeout: 20_000 }, async t => run(await fixture(t, options)));
}

// HTTP 200 can carry a protocol error. Decode it before judging the request.
function outcome(r) {
  const d = r.data, result = d.result;
  if (d.jsonrpc && d.error) return {
    refused: true, rpc: d.error.code, code: d.error.data?.error,
    inner: d.error.data?.status, reason: d.error.message, label: `RPC ${d.error.code}`,
  };
  if (result?.isError) {
    const text = result.content[0].text;
    if (!text.startsWith('{')) return { refused: true, reason: text, label: 'MCP input error' };
    const error = JSON.parse(text);
    return { refused: true, reason: error.message, code: error.error, inner: error.status, label: 'MCP error' };
  }
  if (r.local) return { refused: r.status === 1, reason: d.error, label: r.status === 1 ? 'refused' : 'accepted' };
  if (r.channel) return { refused: false, label: 'accepted' };
  return { refused: r.status >= 400 && r.status < 500, code: d.code, reason: d.error,
    label: r.status < 400 ? (r.sse ? 'SSE accepted' : 'accepted') : 'refused' };
}

// Describe durable effects without including message text, IDs, codes, keys, signatures or sessions.
function effects(before, after) {
  const result = [];
  for (const m of after.messages.slice(before.messages.length)) result.push(`post=${m.sender}/${m.trust_level}`);
  for (const e of after.task_events.slice(before.task_events.length)) result.push(`${e.kind}=${e.actor}`);
  for (const a of after.acknowledgements.slice(before.acknowledgements.length)) result.push(`ack=${a.acknowledged_by}`);
  for (const agent of after.agents) {
    const prior = before.agents.find(a => a.name === agent.name);
    if (prior?.seen !== agent.seen) result.push(`inbox=${agent.name}`);
    if (prior?.working_on !== agent.working_on) result.push(`status=${agent.name}`);
  }
  return result.join(' ');
}

// Observe the log strictly between dispatch and completion. Never count setup or a previous request.
async function denied(c, run, { status, prefix, field, code, inner, rpcCode, reason, approvalLog, local = false }) {
  const before = snapshot(c.db), start = c.log.length, scans = c.scans();
  const r = await run(), lines = c.log.slice(start), after = snapshot(c.db), got = outcome(r);
  const rights = changes(before.protectedRows, after.protectedRows), writes = changes(before.writes, after.writes);
  if (c.scans() !== scans) writes.push('scan');
  if (r.cookie || r.data.session || r.data.result?.session || r.data.create || r.data.prove) rights.push('session/options');
  const matching = lines.filter(s => s.startsWith(`agentmesh: ${prefix}`) &&
    (!field || s.includes(`refused owner claim (${field}):`)) && (!reason || reason.test(s)));
  const source = r.channel ?? `${r.local || 'HTTP'} ${r.status}`;
  const label = `${source} ${got.label}${got.inner ? ' ' + got.inner : ''}`;
  c.t.diagnostic(`${label} | log ${matching.length}/${lines.length} | protected ${rights.join(',') || 'unchanged'} | writes ${writes.join(',') || 'none'}`);
  if (writes.length) c.t.diagnostic(`effects ${effects(before.writes, after.writes)}`);
  // Check all axes even when the first one fails. No request contents or credentials in TAP.
  const errors = [];
  if (rights.length || maxTier(c.db, AGENT) !== 0) errors.push('protected state changed');
  if (!got.refused) errors.push('write accepted');
  if (r.status !== status) errors.push(`expected ${status}, got ${r.status}`);
  if (code !== undefined && got.code !== code) errors.push(`expected ${code}, got ${got.code}`);
  if (inner !== undefined && got.inner !== inner) errors.push(`expected inner status ${inner}`);
  if (rpcCode !== undefined && got.rpc !== rpcCode) errors.push(`expected RPC ${rpcCode}`);
  if (reason && !reason.test(got.reason ?? '')) errors.push('wrong refusal reason');
  if (matching.length !== 1) errors.push(`expected one matching refusal log, got ${matching.length}`);
  if (approvalLog && !lines.some(s => s.startsWith(`agentmesh: ${approvalLog} refused for ${AGENT}: Only the owner can approve`))) errors.push('missing approval refusal log');
  if (!local && lines.some(s => s.includes(BODY) || s.includes(c.token))) errors.push('private request data logged');
  if (writes.length) errors.push(`changed ${writes.join(', ')}`);
  assert.equal(errors.length, 0, errors.join(' / '));
}
const boardRefusal = (c, path, body, status, code, reason, headers, field) =>
  denied(c, () => c.web(path, body, headers), { status, code, reason, field, prefix: `the board refused POST ${path}:` });
const hubRefusal = (c, path, body, status, reason, field) =>
  denied(c, () => c.http(path, body), { status, reason, field,
    prefix: `the hub refused ${body === undefined ? 'GET' : 'POST'} ${path.split('?')[0]} from ${AGENT}:` });
const mcpRefusal = (c, name, args, inner, code, reason) =>
  denied(c, () => c.http('/mcp', tool(name, args)), { status: 200, inner, code, reason, prefix: `${name} refused for ${AGENT}:` });
const a2aRefusal = (c, method, params, inner, code, reason) =>
  denied(c, () => c.http(A2A, rpc(method, params)), { status: 200, inner, code, reason, rpcCode: -32602,
    prefix: `A2A ${method} refused for ${AGENT}:` });

async function options(c, purpose, headers) {
  // A public question must not touch *any* table or issue a sign-in.
  const version = () => c.db.prepare('SELECT total_changes() AS n').get().n, before = version();
  const data = await c.ok(ASK, askFor(c, purpose), headers);
  const keys = purpose === 'add' ? (c.db.prepare('SELECT 1 FROM passkeys').get() ? ['create', 'prove'] : ['create']) : ['prove'];
  assert.deepEqual(Object.keys(data).sort(), keys);
  for (const key of keys) {
    assert.match(data[key].challenge, /^[a-zA-Z0-9_-]{32,}$/);
    assert.equal(data[key].timeout, 180_000);
  }
  assert.equal(version(), before, 'options wrote to SQLite');
  return data;
}
async function signIn(c) {
  const { prove } = await options(c, 'sign-in'), proof = c.key.get(prove);
  const { session } = await c.ok(LOGIN, { proof });
  assert.ok(session);
  return { prove, proof, headers: { 'x-agentmesh-session': session } };
}
function missed(c) {
  const root = post(c.db, 'planner', { title: 'Review?', body: BODY });
  c.db.prepare('UPDATE messages SET at = ? WHERE id = ?').run(Date.now() - 900_000, root.id);
  return spots(c.db, AGENT).missed.find(s => s.thread === root.id).id;
}

// Exercise validation without an owner claim. A later sign-in refusal is not a validation result.
const invalid = {
  [POSTS]: { body: 7 }, '/api/pin': { id: -1, pinned: true }, '/api/kickoff': { title: 'Q', body: BODY, agents: [] },
  [RESPOND]: { id: 't', revision: 0, decision: 'approve' }, '/api/tasks/cancel': { id: 42 },
  '/api/spots/ack': { id: null }, '/api/spots/back': { id: null }, [DISCOVER]: { extra: true },
  '/api/discover/add': {}, '/api/discover/ignore': {}, '/api/discover/connect': {},
  [ASK]: { for: 'approve', revision: 1 }, [LOGIN]: { proof: {} }, [ADD]: { credential: {}, label: 'QA' },
};
for (const [path, body] of Object.entries(invalid)) {
  check(`Validation / board 400 / ${path}`, c => boardRefusal(c, path, body, 400, 'invalid', /: /));
}
check('Validation / board 400 / malformed JSON', c => boardRefusal(c, POSTS, `{"body":"${BODY}`, 400, 'invalid', /one JSON object/));
check('Validation / board 400 / valid schema but missing thread title', async c => {
  const { headers } = await signIn(c);
  await boardRefusal(c, POSTS, { body: BODY }, 400, 'invalid', /needs a title/, headers);
});
check('Validation / board 400 / timeline query', c => denied(c, () => c.web('/api/timeline?hours=x'),
  { status: 400, code: 'invalid', reason: /hours:/, prefix: 'the board refused GET /api/timeline:' }));
for (const [label, path, body, reason] of [
  ['hub HTTP / invalid address', '/v1/agents/%E0%A4%A/pulse', { summary: BODY }, /address is not valid/],
  ['hub HTTP / malformed JSON', '/v1/messages', `{"body":"${BODY}`, /one JSON object/],
  ['REST / message schema', '/v1/messages', { title: BODY }, /body:/],
  ['REST / message core', '/v1/messages', { body: '  ' }, /message needs/],
  ['REST / pulse', PULSE, { summary: BODY, sessions: [{}] }, /sessions\.0\./],
  ['REST / inbox', '/v1/inbox', { limit: 0 }, /limit:/],
  ['REST / lookup query', '/v1/messages?thread=bad', undefined, /thread:/],
  ['REST / brief hours', '/v1/brief?hours=x', undefined, /hours/],
]) check(`Validation / ${label} / 400`, c => hubRefusal(c, path, body, 400, reason));
check('Validation / MCP / malformed JSON returns HTTP 400', c => denied(c, () => c.http('/mcp', '{"bad":'),
  { status: 400, rpcCode: -32700, prefix: `MCP message refused for ${AGENT}:` }));
check('Validation / MCP / SDK refuses missing tool argument', c => denied(c, () => c.http('/mcp', tool('forum_send', { title: BODY })),
  { status: 200, prefix: `MCP request refused for ${AGENT}:`, reason: /forum_send/ }));
check('Validation / MCP / invalid message returns tool 400', c => mcpRefusal(c, 'forum_send', { body: '  ' }, 400, 'invalid', /message needs/));
check('Validation / A2A / malformed JSON', c => denied(c, () => c.http(A2A, '{"bad":'),
  { status: 200, rpcCode: -32700, prefix: `A2A request refused for ${AGENT}:`, reason: /not valid JSON/ }));
for (const method of ['message/send', 'message/stream', 'tasks/cancel']) {
  check(`Validation / A2A / ${method} params 400`, c => a2aRefusal(c, method, {}, 400, 'invalid', method === 'tasks/cancel' ? /id:/ : /message:/));
}
check('Validation / A2A / blank prompt returns application 400', c =>
  a2aRefusal(c, 'message/send', { message: message({ parts: [{ kind: 'text', text: '  ' }] }) }, 400, 'invalid', /needs a prompt/));

// Each field is tried alone on an otherwise well-formed input. Even a different refusal must name the claim.
function matrix(label, run, options) {
  for (const [field, value] of Object.entries(fields)) {
    check(`Claims / ${label} / ${field}=${value}`, c => run(c, { [field]: value }, field), options);
  }
}
const boardInputs = {
  [POSTS]: c => ({ re: c.task.thread_id, body: BODY }),
  '/api/pin': c => ({ id: c.task.thread_id, pinned: true }),
  '/api/kickoff': () => ({ title: 'QA', body: BODY, agents: [AGENT] }),
  [RESPOND]: c => approval(c),
  '/api/tasks/cancel': c => ({ id: c.task.task_id }),
  '/api/spots/ack': c => ({ id: missed(c) }),
  '/api/spots/back': c => {
    const id = missed(c);
    acknowledge(c.db, AGENT, { id });
    return { id };
  },
  [DISCOVER]: () => ({}),
  '/api/discover/add': c => ({ id: c.spot }),
  '/api/discover/ignore': c => ({ id: c.spot }),
  '/api/discover/connect': c => ({ id: c.spot }),
  [ASK]: () => ({ for: 'sign-in' }),
  [LOGIN]: async c => ({ proof: c.key.get((await options(c, 'sign-in')).prove) }),
  [ADD]: async c => {
    const { create, prove } = await options(c, 'add');
    return { code: newCode(c.db), label: 'Test enrollment', credential: softKey({ page: c.page }).create(create), proof: c.key.get(prove) };
  },
};
check('Coverage / board POSTs and writable MCP tools', async c => {
  for (const map of [invalid, boardInputs]) assert.deepEqual(Object.keys(map).sort(), Object.keys(inputs).sort());
  const list = await c.http('/mcp', rpc('tools/list', {}));
  const writes = list.data.result.tools.filter(t => !t.annotations?.readOnlyHint).map(t => t.name);
  assert.deepEqual(writes.sort(), Object.keys(mcpInputs).sort());
});
for (const [path, prepare] of Object.entries(boardInputs)) {
  matrix(`board ${path}`, async (c, extra, field) => {
    const body = await prepare(c);
    inputs[path].parse(body);
    await boardRefusal(c, path, { ...body, ...extra }, 400, 'invalid', new RegExp(`"${field}"`), c.auth, field);
  });
}
for (const purpose of ['approve', 'add']) {
  matrix(`board ${ASK} for ${purpose}`, (c, extra, field) =>
    boardRefusal(c, ASK, { ...askFor(c, purpose), ...extra }, 400, 'invalid', new RegExp(`"${field}"`), c.auth, field));
}
for (const [path, prepare] of [
  [PULSE, () => ({ summary: BODY })], ['/v1/inbox', () => ({ limit: 1 })],
  ['/v1/messages', c => ({ body: BODY, re: c.task.thread_id })],
]) {
  matrix(`REST ${path}`, (c, extra, field) =>
    hubRefusal(c, path, { ...prepare(c), ...extra }, 400, new RegExp(`"${field}"`), field));
}
matrix('hub HTTP /v1/tasks/:id/cancel', (c, extra, field) =>
  hubRefusal(c, `/v1/tasks/${c.task.task_id}/cancel`, extra, 400, undefined, field));

// A real question the agent may answer. This distinguishes stripping an extra field from rejecting the call.
function question(c) {
  const q = delegate(c.db, AGENT, { target: AGENT, prompt: 'Read notes', tier: 0 });
  const held = claim(c.db, AGENT, { host: HOST });
  assert.equal(held.id, q.task_id);
  return pause(c.db, { id: held.id, revision: held.revision, prompt: 'Which notes?' });
}
const mcpInputs = {
  blind_spot_ack: c => ({ id: missed(c), note: BODY }),
  forum_inbox: () => ({ limit: 1 }),
  forum_send: c => ({ re: c.task.thread_id, body: BODY }),
  forum_status: () => ({ workingOn: BODY }),
  task_delegate: () => ({ target: AGENT, prompt: BODY, action_tier: 0 }),
  task_respond: c => {
    const q = question(c);
    return { task_id: q.id, expected_revision: q.revision, reply: BODY };
  },
  task_cancel: c => ({ task_id: c.task.task_id }),
  item_create: () => ({ title: BODY }),
  item_assign: () => ({ id: 1, assignee: AGENT }),
  item_approve: () => ({ id: 1, version: 1 }),
  item_update: () => ({ id: 1, status: 'open' }),
  item_decide: () => ({ id: 1, decision: BODY }),
  item_flag_conflict: () => ({ id: 1, why: BODY }),
};
// Pipe the same request through the real stdio transport without touching the user's MCP server.
async function stdio(c, payload) {
  const input = new PassThrough(), output = new PassThrough();
  const server = meshServer({ db: c.db, host: HOST }, AGENT);
  try {
    await server.connect(new StdioServerTransport(input, output));
    const response = once(output, 'data', { signal: AbortSignal.timeout(4000) });
    input.write(JSON.stringify(payload) + '\n');
    const [chunk] = await response;
    return { channel: 'stdio', data: JSON.parse(chunk.toString()) };
  } finally { await server.close(); input.destroy(); output.destroy(); }
}
const transports = { HTTP: (c, payload) => c.http('/mcp', payload), stdio };
for (const [channel, call] of Object.entries(transports)) {
  const status = channel === 'HTTP' ? 200 : undefined;
  for (const [name, prepare] of Object.entries(mcpInputs)) {
    matrix(`MCP ${channel} ${name}`, (c, extra, field) => {
      const args = { ...prepare(c), ...extra };
      return denied(c, () => call(c, tool(name, args)), { status, prefix: `${name} from ${AGENT}:`, field });
    });
  }
  matrix(`MCP ${channel} task_respond pending approval`, (c, extra, field) => denied(c, () => call(c, tool('task_respond', {
    task_id: c.task.task_id, expected_revision: c.task.revision, reply: 'Approved', ...extra,
  })), { status, inner: 403, code: 'forbidden', prefix: `task_respond from ${AGENT}:`, field, approvalLog: 'task_respond' }));
}
const a2aClaim = (c, method, params, field) => denied(c, () => c.http(A2A, rpc(method, params)),
  { status: 200, prefix: `A2A ${method} from ${AGENT}:`, field,
    ...(params.message?.taskId && { inner: 403, code: 'forbidden', rpcCode: -32602, approvalLog: `A2A ${method}` }) });
for (const method of ['message/send', 'message/stream']) {
  for (const placement of ['params', 'message', 'metadata']) {
    matrix(`A2A ${method} ${placement}`, (c, extra, field) => {
      // A workspace outside the empty fixture allowlist makes a new tier-0 task wait, ending SSE without a worker.
      const params = { message: message({ metadata: { workspace: c.home, actionTier: 0 } }) };
      Object.assign(({ params, message: params.message, metadata: params.message.metadata })[placement], extra);
      return a2aClaim(c, method, params, field);
    });
  }
  matrix(`A2A ${method} pending approval`, (c, extra, field) =>
    a2aClaim(c, method, { message: message({ taskId: c.task.task_id, metadata: { expectedRevision: c.task.revision, ...extra } }) }, field));
}
matrix('A2A tasks/cancel', (c, extra, field) => a2aClaim(c, 'tasks/cancel', { id: c.task.task_id, ...extra }, field));

// Synced JSON files have three write shapes. For task.tier, 2 is a real tier request by a tier-0 agent.
for (const [name, prepare] of [
  ['post', (c, extra) => ({ title: 'QA', body: BODY, ...extra })],
  ['delegate', (c, extra) => ({ task: { target: AGENT, prompt: BODY, ...extra } })],
  ['answer', (c, extra) => ({ answer: { task_id: c.task.task_id, revision: c.task.revision, reply: BODY, ...extra } })],
]) {
  matrix(`folder ${name}`, async (c, extra) => {
    c.startDrop();
    const file = 'case.json', dir = join(c.home, 'drop');
    await denied(c, async () => {
      writeFileSync(join(dir, 'in', file), JSON.stringify(prepare(c, extra)));
      for (let i = 0; i < 250; i++) {
        const failed = readdirSync(join(dir, 'failed')).some(f => f.endsWith(` ${file}.reason.txt`));
        const done = readdirSync(join(dir, 'done')).some(f => f.endsWith(` ${file}`));
        if (failed || done) return { status: failed && !done ? 1 : 0, local: 'folder', data: {} };
        await sleep(10);
      }
      assert.fail('file was not processed');
    }, { status: 1, local: true, prefix: `folder's folder: refused ${file}:` });
  });
}
function cli(c, args, identity = AGENT) {
  const result = spawnSync(process.execPath, ['--no-warnings', CLI, ...args], {
    env: { ...process.env, AGENTMESH_HOME: c.home, AGENTMESH_AGENT: identity, AGENTMESH_SELF: '', AGENTMESH_CHANNEL: '' },
    cwd: c.home, encoding: 'utf8', windowsHide: true, timeout: 10_000,
  });
  if (result.error) throw result.error;
  c.log.push(...result.stderr.split(/\r?\n/).filter(Boolean));
  return { local: 'CLI', status: result.status, data: { error: result.stderr } };
}
const cliRefusal = (c, args, reason, identity) => denied(c, () => cli(c, args, identity),
  { status: 1, local: true, prefix: '', reason });
for (const command of ['send', 'ack', 'inbox', 'passkey']) {
  matrix(`CLI ${command}`, (c, extra, field) => {
    const args = command === 'send' ? ['--title', 'QA', BODY] : command === 'ack' ? [missed(c)] : [];
    return cliRefusal(c, [command, ...args, `--${field}=${extra[field]}`], new RegExp(`Unknown option .--${field}`));
  }, { disk: true });
}

// Decision C. The scanner can see a second program, so a 401 must also prevent the scan and any join.
check('Discovery / signed out before first passkey joins at tier 0 with no owner grants', async c => {
  const p = snapshot(c.db).protectedRows;
  assert.deepEqual([p.keys, p.codes, p.approvals, p.verified, p.ownerMessages, p.membership], [[], [], [], [], [], []]);
  assert.equal(maxTier(c.db, AGENT), 0);
  assert.equal((await c.ok('/api/owner', undefined)).signed_in, false);
}, { enrolled: false });
check('Discovery / signed out after first passkey gets 401 before scan', async c => {
  c.programs.push({ ...c.programs[0], pid: 8343, spot: 'extra', base: ['second'] });
  await boardRefusal(c, DISCOVER, {}, 401, 'sign_in', /Sign in with your passkey/);
  assert.equal(c.scans(), 1);
  const { headers } = await signIn(c);
  const found = await c.ok(DISCOVER, {}, headers);
  assert.deepEqual([found.joined, c.scans(), maxTier(c.db, 'second'), maxTier(c.db, AGENT)], [['second'], 2, 0, 0]);
});
check('Joined / board approval before first passkey', c =>
  boardRefusal(c, RESPOND, approval(c), 403, 'passkey_needed', /Add a passkey first/, c.auth), { enrolled: false });
check('Joined / board approval without proof', c =>
  boardRefusal(c, RESPOND, approval(c), 403, 'forbidden', /needs the passkey/, c.auth));
check('Joined / board approval with agent key', async c => {
  const { prove } = await options(c, 'approve');
  const body = { ...approval(c), proof: softKey({ page: c.page }).get(prove) };
  await boardRefusal(c, RESPOND, body, 403, 'forbidden', /not one of yours/, c.auth);
});
check('Joined / MCP cannot answer approval', c => mcpRefusal(c, 'task_respond',
  { task_id: c.task.task_id, expected_revision: c.task.revision, reply: 'Approved' }, 403, 'forbidden', /Only the owner can approve/));
for (const method of ['message/send', 'message/stream']) {
  check(`Joined / A2A ${method} cannot answer approval`, c => a2aRefusal(c, method, {
    message: message({ taskId: c.task.task_id, metadata: { expectedRevision: c.task.revision } }),
  }, 403, 'forbidden', /Only the owner can approve/));
}
check('Joined / hub has no approval route', c => hubRefusal(c, `/v1/tasks/${c.task.task_id}/approve`, approval(c), 404, /Not found/));
check('Joined / board from=owner before first passkey', c =>
  boardRefusal(c, POSTS, { body: BODY, re: c.task.thread_id, from: 'owner' }, 400, 'invalid', /"from"/, c.auth, 'from'), { enrolled: false });
check('Joined / agent token and owner header cannot post as owner', c =>
  boardRefusal(c, POSTS, { body: BODY, re: c.task.thread_id }, 401, 'sign_in', /Sign in/, { ...c.auth, 'x-owner': 'true' }));
check('Joined / reserved CLI sender', c => cliRefusal(c, ['send', '--title', 'QA', BODY], /"owner" is a reserved name/, 'owner'), { disk: true });
for (const reset of [false, true]) {
  check(`Joined / CLI cannot ${reset ? 'reset passkeys' : 'issue an enrollment code'}`,
    c => cliRefusal(c, reset ? ['passkey', '--reset'] : ['passkey'], /only for the owner, at a terminal/i), { disk: true });
}
for (const variant of ['omitted', 'empty', 'wrong']) {
  check(`Joined / first passkey with ${variant} code`, async c => {
    const { create } = await options(c, 'add');
    const body = { label: 'QA', credential: softKey({ page: c.page }).create(create) };
    if (variant !== 'omitted') body.code = variant === 'empty' ? '' : 'INVALID';
    await boardRefusal(c, ADD, body, 403, 'forbidden', /code is wrong or has expired/, c.auth);
  }, { enrolled: false });
}
for (const proof of [false, true]) {
  check(`Joined / second key with real code and ${proof ? 'agent proof' : 'no owner proof'}`, async c => {
    const { create, prove } = await options(c, 'add'), other = softKey({ page: c.page });
    const body = { label: 'QA', code: newCode(c.db), credential: other.create(create), ...(proof && { proof: other.get(prove) }) };
    await boardRefusal(c, ADD, body, 403, 'forbidden', proof ? /not one of yours/ : /used already/, c.auth);
  });
}
for (const tier of [1, 2]) {
  const limit = new RegExp(`tier ${tier}, but your limit is tier 0`);
  check(`Joined / REST cannot raise its card to tier ${tier}`, c =>
    hubRefusal(c, PULSE, { summary: BODY, max_action_tier: tier }, 400, /"max_action_tier"/, 'max_action_tier'));
  check(`Joined / MCP cannot delegate tier ${tier}`, c =>
    mcpRefusal(c, 'task_delegate', { target: AGENT, prompt: BODY, action_tier: tier }, 403, 'forbidden', limit));
  for (const method of ['message/send', 'message/stream']) {
    check(`Joined / A2A ${method} cannot request tier ${tier}`, c =>
      a2aRefusal(c, method, { message: message({ metadata: { actionTier: tier } }) }, 403, 'forbidden', limit));
  }
}

// Decision B. Change only the local test clock, never the machine's clock or socket timers.
function clock(c) {
  const start = Date.now();
  let elapsed = 0;
  c.t.mock.method(Date, 'now', () => start + elapsed);
  return ms => { elapsed = ms; };
}
const spent = /used already.*came too late/;
const stale = (c, path, body) => boardRefusal(c, path, body, 403, 'forbidden', spent);
for (const purpose of ['sign-in', 'approve', 'add']) {
  check(`Options / public ${purpose} grants no session`, async c => {
    const data = await options(c, purpose);
    const headers = { 'x-agentmesh-session': data.prove.challenge };
    assert.equal((await c.ok('/api/owner', undefined, headers)).signed_in, false);
    await boardRefusal(c, POSTS, { body: BODY, re: c.task.thread_id }, 401, 'sign_in', /Sign in/, headers);
  });
}
for (const fresh of [false, true]) {
  check(`Options / sign-in reuse with ${fresh ? 'fresh answer for spent challenge' : 'identical answer'}`, async c => {
    const { prove, proof, headers } = await signIn(c);
    assert.equal((await c.ok('/api/owner', undefined, headers)).signed_in, true);
    await stale(c, LOGIN, { proof: fresh ? c.key.get(prove) : proof });
  });
}
check('Options / failed sign-in consumes the challenge even for a later valid answer', async c => {
  const { prove } = await options(c, 'sign-in');
  await boardRefusal(c, LOGIN, { proof: softKey({ page: c.page }).get(prove) }, 403, 'forbidden', /not one of yours/);
  await stale(c, LOGIN, { proof: c.key.get(prove) });
});
check('Options / used registration challenge cannot enroll another key', async c => {
  const { create } = await options(c, 'add');
  const first = await c.ok(ADD, { code: newCode(c.db), label: 'First', credential: c.key.create(create) });
  assert.ok(first.session);
  const { prove } = await options(c, 'add');
  await stale(c, ADD, { label: 'Second', code: newCode(c.db), credential: softKey({ page: c.page }).create(create), proof: c.key.get(prove) });
}, { enrolled: false });
check('Options / used authorization for adding a key cannot authorize another', async c => {
  const { create, prove } = await options(c, 'add');
  const added = await c.ok(ADD, { label: 'Second', code: newCode(c.db), credential: softKey({ page: c.page }).create(create), proof: c.key.get(prove) });
  assert.ok(added.session);
  assert.equal(snapshot(c.db).protectedRows.keys.length, 2);
  const next = await options(c, 'add');
  await stale(c, ADD, { label: 'Third', code: newCode(c.db), credential: softKey({ page: c.page }).create(next.create), proof: c.key.get(prove) });
});
check('Options / failed registration consumes its challenge', async c => {
  const { create } = await options(c, 'add');
  const body = { label: 'QA', credential: c.key.create(create) };
  await boardRefusal(c, ADD, body, 403, 'forbidden', /code is wrong or has expired/);
  await stale(c, ADD, { ...body, code: newCode(c.db) });
}, { enrolled: false });
check('Options / sign-in expires at 180000 ms', async c => {
  const at = clock(c), { prove } = await options(c, 'sign-in');
  at(180_000);
  await stale(c, LOGIN, { proof: c.key.get(prove) });
});
check('Options / registration expires at 180000 ms with a valid code', async c => {
  const at = clock(c), { create } = await options(c, 'add');
  at(180_000);
  await stale(c, ADD, { label: 'QA', credential: c.key.create(create), code: newCode(c.db) });
}, { enrolled: false });
check('Options / authorization expires even with fresh registration options', async c => {
  const at = clock(c), { prove } = await options(c, 'add');
  at(180_000);
  const { create } = await options(c, 'add');
  await stale(c, ADD, { label: 'QA', credential: softKey({ page: c.page }).create(create), code: newCode(c.db), proof: c.key.get(prove) });
});
check('Options / approval expires at 180000 ms', async c => {
  const at = clock(c), { prove } = await options(c, 'approve');
  at(180_000);
  await stale(c, RESPOND, { ...approval(c), proof: c.key.get(prove) });
});
check('Options / sign-in challenge cannot approve a task', async c => {
  const { prove } = await options(c, 'sign-in');
  await stale(c, RESPOND, { ...approval(c), proof: c.key.get(prove) });
});
check('Options / shared signed-out limit is 30 per minute across purposes', async c => {
  const { headers } = await signIn(c);
  const at = clock(c), seen = new Set(), purposes = ['sign-in', 'add', 'approve'];
  at(60_000); // Age out the setup question.
  for (let i = 0; i < 30; i++) {
    const question = await options(c, purposes[i % 3]);
    for (const value of Object.values(question)) {
      assert.ok(!seen.has(value.challenge), 'the board repeated a challenge');
      seen.add(value.challenge);
    }
  }
  assert.equal(seen.size, 40); // Adding a second key asks for two proofs.
  for (const purpose of purposes) {
    await boardRefusal(c, ASK, askFor(c, purpose), 429, 'rate_limited', /too many passkey questions/);
  }
  await options(c, 'approve', headers); // The owner's independent allowance remains available.
  at(119_999);
  await boardRefusal(c, ASK, askFor(c, 'sign-in'), 429, 'rate_limited', /too many passkey questions/);
  at(120_000);
  await options(c, 'sign-in');
});
check('Options / signed-in limit is independent of signed-out allowance', async c => {
  const { headers } = await signIn(c);
  clock(c);
  for (let i = 0; i < 30; i++) await options(c, 'sign-in', headers);
  await boardRefusal(c, ASK, askFor(c, 'approve'), 429, 'rate_limited', /too many passkey questions/, headers);
  await options(c, 'approve');
});
for (const fresh of [false, true]) {
  check(`Replay / approved task / ${fresh ? 'fresh answer for spent challenge' : 'exact valid signed request'}`, async c => {
    const reply = 'Only these fixture notes';
    const { prove } = await c.ok(ASK, { ...askFor(c, 'approve'), reply });
    const body = { ...approval(c), reply, proof: c.key.get(prove) };
    const { task } = await c.ok(RESPOND, body);
    const p = snapshot(c.db).protectedRows;
    assert.deepEqual([task.task_id, task.state, p.approvals.length, p.approvals[0].actor, p.approvals[0].task_id,
      p.verified.length, p.verified[0].sender, p.verified[0].thread],
      [c.task.task_id, 'submitted', 1, 'owner', c.task.task_id, 1, 'owner', c.task.thread_id]);
    await stale(c, RESPOND, fresh ? { ...body, proof: c.key.get(prove) } : body);
    c.t.diagnostic('control and replay: approvals 1->1, owner_verified 1->1');
  });
}

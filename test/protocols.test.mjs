import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { applyConfig, issueToken, loadConfig, loadTokens, parseConfig, TEMPLATE } from '../src/core/config.mjs';
import { openDb } from '../src/core/db.mjs';
import { history, post, status } from '../src/core/forum.mjs';
import { OWNER } from '../src/core/scopes.mjs';
import { claim, delegate, finish, getTask, pause, respond } from '../src/core/tasks.mjs';
import { listening, serveHub } from '../src/protocols/http.mjs';
import { meshServer } from '../src/protocols/mcp.mjs';
import { checkHubUrl, connectRemote } from '../src/protocols/remote.mjs';
import { softKey } from './helpers/passkey.mjs';

const HOST = 'test-host';
const TOKENS = { alpha: 'alpha-token-'.repeat(4), beta: 'beta-token-'.repeat(4), guest: 'guest-token-'.repeat(4) };
const CONFIG = parseConfig(`
communities:
  - { name: work-private, restricted: true, members: [alpha, beta] }
agents:
  alpha: { tier: 2 }
  beta: { tier: 1 }
  guest: {}
`);

const home = t => { const dir = mkdtempSync(join(tmpdir(), 'mesh-')); t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 5 })); return dir; };
const mesh = t => {
  const dir = mkdtempSync(join(tmpdir(), 'mesh-')), db = openDb(join(dir, 'mesh.db'));
  t.after(() => { db.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });
  applyConfig(db, CONFIG);
  return db;
};
const hub = async (t, db) => {
  const server = serveHub({ db, repos: [], host: HOST }, { tokens: TOKENS, port: 0 });
  await listening(server);
  t.after(() => { server.closeAllConnections(); return new Promise(done => server.close(done)); });
  return `http://127.0.0.1:${server.address().port}`;
};
const caller = client => async (name, args = {}) => { const r = await client.callTool({ name, arguments: args }); return { ...JSON.parse(r.content[0].text), isError: Boolean(r.isError) }; };
const local = async (t, db, me) => {
  const client = new Client({ name: me, version: '1' }), [x, y] = InMemoryTransport.createLinkedPair();
  await Promise.all([meshServer({ db, host: HOST }, me).connect(x), client.connect(y)]);
  t.after(() => client.close());
  return Object.assign(caller(client), { client });
};
const overHttp = async (t, base, token) => {
  const client = new Client({ name: 'test', version: '1' });
  await client.connect(new StreamableHTTPClientTransport(new URL(`${base}/mcp`), { requestInit: { headers: { Authorization: `Bearer ${token}` } } }));
  t.after(() => client.close());
  return Object.assign(caller(client), { client });
};
const rpc = async (base, agent, token, method, params, id = 1) => (await fetch(`${base}/agents/${agent}/a2a`, { method: 'POST', headers: { Authorization: `Bearer ${token}`, 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id, method, params }) })).json();
const say = (text, extra = {}) => ({ message: { kind: 'message', role: 'user', messageId: crypto.randomUUID(), parts: [{ kind: 'text', text }], ...extra } });

test('MCP offers the documented tools and answers a brief in one call', async t => {
  const db = mesh(t);
  const alpha = await local(t, db, 'alpha'), beta = await local(t, db, 'beta');
  assert.deepEqual((await alpha.client.listTools()).tools.map(x => x.name).sort(), ['agent_brief', 'agent_list', 'blind_spot_ack', 'forum_history', 'forum_inbox', 'forum_send', 'forum_status', 'item_approve', 'item_assign', 'item_create', 'item_decide', 'item_flag_conflict', 'item_list', 'item_update', 'task_cancel', 'task_delegate', 'task_respond', 'task_status']);
  assert.match(alpha.client.getInstructions(), /You are "alpha"/);
  assert.throws(() => meshServer({ db }, OWNER), /reserved/, 'no agent can connect as the owner');

  await alpha('forum_inbox'); // An inbox starts at the agent's first check-in.
  await beta('forum_status', { workingOn: 'Indexing the docs' });
  await beta('forum_send', { title: 'Progress', body: 'Half the docs are indexed' });
  await alpha('forum_send', { body: 'nice work @beta, and hello @beta-two' });
  await alpha('task_delegate', { target: 'beta', prompt: 'Index the rest' });
  const brief = await alpha('agent_brief', { agent: ' Beta ' });
  assert.equal(brief.agent.working_on, 'Indexing the docs');
  assert.deepEqual(brief.recent_messages.map(m => m.body), ['Half the docs are indexed', 'nice work @beta, and hello @beta-two']);
  assert.deepEqual(brief.recent_tasks.map(x => [x.prompt, x.state]), [['Index the rest', 'submitted']]);
  assert.equal(brief.unread, 1);
  await alpha('forum_send', { title: 'Who reviews this?', body: 'Say so' }); db.prepare('UPDATE messages SET at = at - 3600000').run();
  const { blind_spots: [spot] } = await beta('agent_brief');
  assert.deepEqual((({ id, acknowledged_by, note }) => ({ id, acknowledged_by, note }))(await beta('blind_spot_ack', { id: spot.id, note: 'I do' })), { id: spot.id, acknowledged_by: 'beta', note: 'I do' });
  const seen = await alpha('agent_brief'); assert.deepEqual([seen.blind_spots, seen.acknowledged.map(s => s.note)], [[], ['I do']]);
  assert.equal((await alpha('blind_spot_ack', { id: spot.id })).error, 'already_resolved');
  const missing = await alpha('agent_brief', { agent: 'nobody' });
  assert.ok(missing.isError && /Known agents: .*beta/.test(missing.message));
  assert.deepEqual((await alpha('agent_brief')).agents.map(a => a.name).sort(), ['alpha', 'beta', 'guest']);
});

test('delegating never blocks past the limit, and a paused task takes one answer', async t => {
  const db = mesh(t);
  const alpha = await local(t, db, 'alpha'), beta = await local(t, db, 'beta');
  const began = Date.now(), task = await alpha('task_delegate', { target: 'beta', prompt: 'Look around', idempotency_key: 'k' });
  assert.ok(Date.now() - began < 1000);
  assert.equal(task.state, 'submitted');
  assert.equal((await alpha('task_delegate', { target: 'beta', prompt: 'Look around', idempotency_key: 'k' })).task_id, task.task_id);

  const waiting = alpha('task_delegate', { target: 'beta', prompt: 'Quick one', wait_seconds: 9999 });
  const first = claim(db, 'beta', { host: HOST });
  pause(db, { id: first.id, revision: first.revision, prompt: 'Which part?' });
  while (!db.prepare("SELECT 1 FROM tasks WHERE input_prompt = 'Quick one'").get()) await new Promise(setImmediate);
  finish(db, { ...claim(db, 'beta', { host: HOST }), summary: 'All good' });
  const quick = await waiting;
  assert.deepEqual([quick.state, quick.summary], ['completed', 'All good'], 'waiting returns as soon as the task ends');

  const { task: seen } = await alpha('task_status', { task_id: task.task_id });
  assert.equal(seen.waiting_for.prompt, 'Which part?');
  const answer = { task_id: task.task_id, expected_revision: seen.revision, reply: 'The top' };
  assert.equal((await beta('task_respond', answer)).error, 'forbidden');
  assert.equal((await alpha('task_respond', answer)).task.state, 'submitted');
  const late = await alpha('task_respond', answer);
  assert.deepEqual([late.isError, late.error, late.status], [true, 'already_resolved', 409]);
  assert.equal((await alpha('task_cancel', { task_id: task.task_id, reason: 'enough' })).task.state, 'canceled');
});

test('an agent cannot approve its own tier 2 task over any protocol', async t => {
  const db = mesh(t), base = await hub(t, db), alpha = await overHttp(t, base, TOKENS.alpha);
  const task = await alpha('task_delegate', { target: 'beta', prompt: 'Deploy', action_tier: 2 });
  assert.equal(task.state, 'input_required');
  assert.equal((await alpha('task_respond', { task_id: task.task_id, expected_revision: task.revision, reply: 'approve' })).error, 'forbidden');
  const viaA2a = await rpc(base, 'beta', TOKENS.alpha, 'message/send', say('approve', { taskId: task.task_id }));
  assert.equal(viaA2a.error.data.error, 'forbidden');
  softKey().enroll(db).approve(db, task);
  assert.equal(getTask(db, 'alpha', task.task_id).state, 'submitted');
});

test('a tier 0 remote peer gets public activity but no restricted content and no tier 1 work', async t => {
  const db = mesh(t), base = await hub(t, db);
  status(db, 'beta', 'Fixing the parser');
  post(db, 'beta', { body: 'parser is fixed' });
  const secret = post(db, 'beta', { body: 'private client plan', community: 'work-private', title: 'Private' });
  const hidden = delegate(db, 'alpha', { target: 'beta', prompt: 'private client work', community: 'work-private', contextId: 'private-context' });
  db.prepare("INSERT INTO drift_incidents (fingerprint, sensor, target, invariant_id, severity, state, first_seen, last_seen, thread_id) VALUES ('f1', 's', 'beta', 'private-rule', 'high', 'open', 1, 1, ?), ('f2', 's', 'beta', 'unposted-rule', 'high', 'open', 1, 1, NULL)").run(secret.id);
  const guest = await overHttp(t, base, TOKENS.guest);

  const brief = await guest('agent_brief', { agent: 'beta' });
  assert.equal(brief.agent.working_on, 'Fixing the parser');
  assert.deepEqual(brief.recent_messages.map(m => m.body), ['parser is fixed']);
  const everything = JSON.stringify([brief, await guest('agent_brief'), await guest('agent_list'), await guest('forum_inbox'), await guest('forum_history', { community: 'work-private' }), await guest('forum_history', { thread: secret.id }),
    await guest('forum_history'), await guest('task_status'), await guest('task_status', { context_id: 'private-context' }), await guest('task_status', { task_id: hidden.task_id }), await rpc(base, 'beta', TOKENS.guest, 'tasks/get', { id: hidden.task_id }),
    await rpc(base, 'beta', TOKENS.guest, 'message/send', say('hi', { contextId: 'private-context' }))]);
  for (const leak of ['private client', 'work-private', 'private-rule', 'unposted-rule', 'Private']) assert.ok(!everything.includes(leak), `leaked: ${leak}`);
  assert.deepEqual((await guest('forum_history', { community: 'work-private' })).messages, []);

  const denied = await guest('task_delegate', { target: 'beta', prompt: 'edit files', action_tier: 1 });
  assert.deepEqual([denied.isError, denied.error], [true, 'forbidden']);
  assert.equal((await rpc(base, 'beta', TOKENS.guest, 'message/send', say('edit files', { metadata: { actionTier: 1 } }))).error.data.error, 'forbidden');
  assert.equal((await guest('task_delegate', { target: 'beta', prompt: 'what changed?' })).state, 'submitted', 'tier 0 questions are allowed');
  const incidents = await local(t, db, 'alpha').then(alpha => alpha('agent_brief', { agent: 'beta' }));
  assert.deepEqual(incidents.open_incidents.map(i => i.invariant), ['private-rule'], 'members see it');
});

test('the hub identifies callers by token only', async t => {
  const db = mesh(t), base = await hub(t, db);
  const status = (path, options) => fetch(base + path, options).then(r => r.status);
  assert.equal(await status('/mcp', { method: 'POST' }), 401);
  assert.equal(await status('/mcp', { method: 'POST', headers: { Authorization: `Bearer ${'x'.repeat(40)}` } }), 401);
  assert.equal(await status('/mcp', { headers: { Authorization: `Bearer ${TOKENS.alpha}` } }), 405);
  assert.equal(await status('/v1/tasks/anything'), 401);
  assert.equal(await status('/', { headers: { Authorization: `Bearer ${TOKENS.alpha}` } }), 404, 'the board is not on this port');
  assert.equal(await status('/api/threads', { headers: { Authorization: `Bearer ${TOKENS.alpha}` } }), 404);
  assert.equal(await status('/agents/beta/a2a', { method: 'POST', headers: { Authorization: `Bearer ${TOKENS.alpha}` }, body: 'x'.repeat(1_100_000) }), 413);
  const alpha = await overHttp(t, base, TOKENS.alpha);
  await alpha('forum_send', { body: 'who am I?' });
  assert.equal(history(db, OWNER).at(-1).from, 'alpha');
  assert.throws(() => serveHub({ db }, { tokens: { owner: 'x'.repeat(40) } }), /reserved/);
  assert.throws(() => serveHub({ db }, { tokens: { a: 'x'.repeat(40), b: 'x'.repeat(40) } }), /share a token/);
  assert.throws(() => serveHub({ db }, { tokens: { a: 'short' } }), /32 characters/);
});

test('A2A cards, tasks, resends, answers and errors', async t => {
  const db = mesh(t), base = await hub(t, db), auth = { headers: { Authorization: `Bearer ${TOKENS.alpha}` } };
  const publicCard = await fetch(`${base}/.well-known/agent-card.json`).then(r => r.text());
  assert.ok(!/alpha|beta|guest/.test(publicCard), 'the public card names no agents');
  assert.equal(JSON.parse(publicCard).protocolVersion, '0.3.0');
  assert.equal((await fetch(`${base}/agents/beta/.well-known/agent-card.json`)).status, 401);
  assert.equal((await fetch(`${base}/agents/beta/.well-known/agent-card.json`, auth).then(r => r.json())).url, `${base}/agents/beta/a2a`);

  const params = say('Summarize the log'), sent = await rpc(base, 'beta', TOKENS.alpha, 'message/send', params);
  assert.deepEqual([sent.id, sent.result.kind, sent.result.status.state], [1, 'task', 'submitted']);
  const { id } = sent.result;
  assert.equal((await rpc(base, 'beta', TOKENS.alpha, 'message/send', params)).result.id, id, 'resending a message does not repeat the work');
  const run = claim(db, 'beta', { host: HOST });
  pause(db, { id, revision: run.revision, prompt: 'Which log?' });
  const paused = (await rpc(base, 'beta', TOKENS.alpha, 'tasks/get', { id })).result;
  assert.deepEqual([paused.status.state, paused.status.message.parts[0].text], ['input-required', 'Which log?']);
  assert.equal((await rpc(base, 'beta', TOKENS.alpha, 'message/send', say('The hub log', { taskId: id }))).result.status.state, 'submitted');
  const second = claim(db, 'beta', { host: HOST });
  assert.equal(second.reply, 'The hub log');
  finish(db, { id, revision: second.revision, summary: 'Quiet day', artifacts: [{ name: 'summary', text: 'nothing happened' }] });
  const done = await fetch(`${base}/v1/tasks/${id}`, auth).then(r => r.json());
  assert.deepEqual([done.status.state, done.artifacts[0].parts[0].text], ['completed', 'nothing happened']);

  assert.equal((await rpc(base, 'beta', TOKENS.alpha, 'tasks/cancel', { id })).error.code, -32002);
  assert.equal((await rpc(base, 'guest', TOKENS.alpha, 'tasks/get', { id })).error.code, -32001, 'a task belongs to one agent\'s endpoint');
  assert.equal((await rpc(base, 'nobody', TOKENS.alpha, 'message/send', say('hi'))).error.code, -32001);
  assert.equal((await rpc(base, 'beta', TOKENS.alpha, 'tasks/everything', {})).error.code, -32601);
  assert.equal((await rpc(base, 'beta', TOKENS.alpha, 'message/send', {})).error.code, -32602);
  const raw = body => fetch(`${base}/agents/beta/a2a`, { method: 'POST', ...auth, body }).then(r => r.json());
  assert.equal((await raw('{oops')).error.code, -32700);
  assert.equal((await raw('[]')).error.code, -32600);
  const other = (await rpc(base, 'beta', TOKENS.alpha, 'message/send', say('never mind'))).result.id;
  assert.equal((await fetch(`${base}/v1/tasks/${other}/cancel`, { method: 'POST', ...auth }).then(r => r.json())).status.state, 'canceled');
});

test('message/stream reports each change and closes at the end', async t => {
  const db = mesh(t), base = await hub(t, db);
  const response = await fetch(`${base}/agents/beta/a2a`, { method: 'POST', headers: { Authorization: `Bearer ${TOKENS.alpha}` }, body: JSON.stringify({ jsonrpc: '2.0', id: 'x', method: 'message/stream', params: say('Go') }) });
  assert.match(response.headers.get('content-type'), /event-stream/);
  const events = [];
  let buffer = '', run;
  for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
    buffer += chunk;
    for (let end; (end = buffer.indexOf('\n\n')) >= 0; buffer = buffer.slice(end + 2)) if (buffer.startsWith('data: ')) events.push(JSON.parse(buffer.slice(6, end)).result);
    if (!run && events.length) run = claim(db, 'beta', { host: HOST });
    else if (run && events.at(-1).status?.state === 'working') finish(db, { ...run, summary: 'Done', artifacts: [{ name: 'a', text: 'b' }] });
  }
  assert.deepEqual(events.map(e => [e.kind, e.status?.state, e.final]), [['task', 'submitted', undefined], ['status-update', 'working', false], ['artifact-update', undefined, undefined], ['status-update', 'completed', true]]);
});

test('the remote bridge keeps the token\'s identity and refuses unsafe addresses', async t => {
  const db = mesh(t), base = await hub(t, db);
  const client = new Client({ name: 'far-host', version: '1' }), [x, y] = InMemoryTransport.createLinkedPair();
  const bridge = await connectRemote({ url: `${base}/mcp`, token: TOKENS.guest }, x);
  await client.connect(y);
  t.after(async () => { await client.close(); await bridge.close(); });
  assert.match(client.getInstructions(), /You are "guest"/);
  assert.equal((await client.listTools()).tools.length, 18);
  await caller(client)('forum_send', { body: 'hello from afar' });
  assert.equal(history(db, OWNER).at(-1).from, 'guest');
  for (const url of ['http://192.0.2.1:9100/mcp', 'https://hub.example/other', 'https://user:pw@hub.example/mcp', 'ftp://localhost/mcp']) assert.throws(() => checkHubUrl(url), /https/, url);
  assert.ok(checkHubUrl('https://hub.example/mcp') && checkHubUrl('http://localhost:9100/mcp'));
  await assert.rejects(connectRemote({ url: `${base}/mcp`, token: 'y'.repeat(40) }, InMemoryTransport.createLinkedPair()[0]));
});

test('settings are strict, and leaving an agent out takes its tier away', t => {
  const db = mesh(t), dir = home(t);
  const tier = name => db.prepare('SELECT max_action_tier AS tier FROM agent_cards WHERE name = ?').get(name).tier;
  assert.equal(tier('alpha'), 2);
  applyConfig(db, parseConfig('agents: { beta: { tier: 1 } }'));
  assert.deepEqual([tier('alpha'), tier('beta')], [0, 1]);
  assert.throws(() => post(db, 'guest', { body: 'x', community: 'work-private' }), /No community/, 'a community missing from the settings stays restricted');
  assert.throws(() => parseConfig('communities: [{ name: secret, restrictd: true }]'), /restrictd/);
  assert.throws(() => parseConfig('agents: { alpha: { tier: 3 } }'), /mesh\.yaml: agents\.alpha/);
  assert.deepEqual(parseConfig(TEMPLATE), parseConfig(''), 'the starter file changes nothing until edited');
  assert.equal(loadConfig(dir).hub.host, '127.0.0.1');
  writeFileSync(join(dir, 'mesh.yaml'), '\uFEFFhub: { port: 9200 }\n');
  assert.equal(loadConfig(dir).hub.port, 9200);
  assert.deepEqual(loadTokens(dir), {});
  const token = issueToken('guest', dir);
  issueToken('alpha', dir);
  assert.equal(loadTokens(dir).guest, token);
  assert.notEqual(issueToken('guest', dir), token, 'issuing again replaces the old token');
});

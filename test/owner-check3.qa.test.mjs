// Independent release checks for AgentMesh 2d03e3b. Run with node --test qa/owner-check3.qa.test.mjs.
// Every case has its own mesh, temp home, synthetic process list and short-lived software credentials.
import test from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes, createHash } from 'node:crypto';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { execFile, spawn, spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { request } from 'node:http';
import { Server } from 'node:net';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual, promisify } from 'node:util';
import { issueToken, loadTokens, parseConfig } from '../src/core/config.mjs';
import { openDb } from '../src/core/db.mjs';
import { post, register } from '../src/core/forum.mjs';
import { newCode } from '../src/core/owner.mjs';
import { grantTier, maxTier } from '../src/core/scopes.mjs';
import { claim, delegate } from '../src/core/tasks.mjs';
import { discovery } from '../src/discovery/index.mjs';
import { scan } from '../src/discovery/scan.mjs';
import { BUILT_IN } from '../src/discovery/signatures.mjs';
import { startFolderDrop } from '../src/edges/folder-drop.mjs';
import { inputs, serveBoard } from '../src/edges/web-board.mjs';
import { authenticator, listening, serveHub } from '../src/protocols/http.mjs';
import { softKey } from './helpers/passkey.mjs';

const agent = 'opencode', account = userInfo().username, host = 'qa-local';
const cliFile = fileURLToPath(new URL('../bin/agentmesh.mjs', import.meta.url));
const ask = '/api/owner/options', login = '/api/owner/sign-in', keys = '/api/owner/passkeys';
const posts = '/api/posts', answer = '/api/tasks/respond', discover = '/api/discover';
const mail = '/v1/messages', pulse = `/v1/agents/${agent}/pulse`, a2a = `/agents/${agent}/a2a`;
const text = 'qa3 private fixture text', letter = { title: 'Review', body: text };
const rpc = (method, params) => ({ jsonrpc: '2.0', id: 31, method, params });
const tool = (name, args, extra = {}) => rpc('tools/call', { name, arguments: args, ...extra });
const send = (extra, params, method = 'message/send') => rpc(method, {
  message: { role: 'user', messageId: 'fixture-31', parts: [{ kind: 'text', text }], ...extra }, ...params,
});
const ref = task => ({ id: task.task_id, revision: task.revision });
const approve = task => ({ ...ref(task), decision: 'approve' });
const cancelPath = c => `/v1/tasks/${c.task.task_id}/cancel`;
const lines = s => s.split(/\r?\n/).filter(Boolean);
const rows = (db, sql, ...args) => db.prepare(sql).all(...args);
const changed = (a, b) => Object.keys(a).filter(k => !isDeepStrictEqual(a[k], b[k]));

function http(server, path, body, headers, addr = '127.0.0.1') {
  return new Promise((resolve, reject) => {
    const options = {
      host: addr, port: server.address().port, path, method: body === undefined ? 'GET' : 'POST',
      headers: { 'content-type': 'application/json', ...headers }, agent: false, signal: AbortSignal.timeout(8000),
    };
    const req = request(options, res => {
      let raw = '';
      res.setEncoding('utf8').on('data', chunk => { raw += chunk; }).on('error', reject);
      res.on('end', () => {
        try {
          const type = res.headers['content-type'] ?? '';
          const stream = type.includes('event-stream')
            ? lines(raw).filter(line => line.startsWith('data:')).map(s => JSON.parse(s.slice(5))) : [];
          const data = stream[0] ?? (type.includes('application/json') ? JSON.parse(raw) : {});
          resolve({ status: res.statusCode, headers: res.headers, data, stream, raw });
        } catch (error) { reject(error); }
      });
    });
    req.on('error', reject).end(JSON.stringify(body));
  });
}

// Only during synchronous board construction, count insertions into its private session map.
// The test never reads the keys. A successful sign-in must increment this observer exactly once.
function observedBoard(c) {
  const NativeMap = globalThis.Map;
  class ObservedMap extends NativeMap {
    set(k, v) {
      if (typeof k === 'string' && /^[a-f0-9]{64}$/.test(k) && typeof v?.until === 'number' &&
          Object.keys(v).length === 1) c.opened++;
      return super.set(k, v);
    }
  }
  try {
    globalThis.Map = ObservedMap;
    return serveBoard({ db: c.db, discovery: c.finder, host }, { port: 0 });
  } finally { globalThis.Map = NativeMap; }
}
function program(overrides = {}) {
  const now = Date.now();
  return { pid: 8901, started: now - 500_000, at: now, harness: agent, label: 'OpenCode',
    spot: 'qa-desk', base: [agent], wanted: [], state: 'running', sure: true, ...overrides };
}
function waiting(c, tier = 1, target = agent) {
  const task = delegate(c.db, 'planner', { target, prompt: 'Review the fixture', tier });
  assert.deepEqual([task.state, task.waiting_for?.kind, task.action_tier], ['input_required', 'approval', tier]);
  return task;
}
async function setup(t, { disk = false, enrolled = true, sockets = false, reserved = [] } = {}) {
  const home = mkdtempSync(join(tmpdir(), 'am-qa3-'));
  const c = { t, home, servers: [], sockets: new Set(), programs: [program()], scans: 0, opened: 0, log: [] };
  t.after(async () => {
    try {
      c.stop?.();
      await Promise.all(c.servers.map(s => new Promise(done => { s.close(done); s.closeAllConnections(); })));
      c.db?.close();
    } finally { rmSync(home, { force: true, recursive: true, maxRetries: 8, retryDelay: 150 }); }
  });
  t.mock.method(console, 'error', (...s) => c.log.push(s.join(' ')));
  if (sockets) {
    const listen = Server.prototype.listen;
    t.mock.method(Server.prototype, 'listen', function (...args) {
      c.sockets.add(this);
      return listen.apply(this, args);
    });
  }
  c.db = openDb(disk ? join(home, 'mesh.db') : ':memory:');
  for (const name of reserved) issueToken(name, home);
  const tokens = loadTokens(home);
  c.finder = discovery(c.db, { config: parseConfig(''), home, host, tokens: Object.keys(tokens),
    look: async () => { c.scans++; return { agents: c.programs, processes: c.programs.map(({ pid }) => ({ pid, ppid: 0 })) }; } });
  c.board = observedBoard(c);
  c.servers.push(c.board);
  await listening(c.board);
  const authority = `localhost:${c.board.address().port}`;
  c.page = `http://${authority}`;
  c.web = (path, body, headers, addr) => http(c.board, path, body, { host: authority, origin: c.page, ...headers }, addr);
  c.ok = async (path, body, headers) => {
    const r = await c.web(path, body, headers);
    assert.equal(r.status, 200, `control ${path}: HTTP ${r.status}`);
    assert.ok(!r.headers['set-cookie']);
    return r.data;
  };
  const first = await c.ok(discover, {});
  assert.deepEqual([first.joined, c.scans, c.opened, maxTier(c.db, agent), first.session], [[agent], 1, 0, 0, undefined]);
  assert.equal(rows(c.db, 'SELECT * FROM agent_communities WHERE agent=?', agent).length, 0);
  c.key = softKey({ page: c.page });
  if (enrolled) c.key.enroll(c.db);
  // A separate test grant AFTER discovery lets this tier-0 peer make otherwise authorized HTTP calls.
  c.token = randomBytes(32).toString('hex');
  c.hub = serveHub({ db: c.db, repos: [], host }, { port: 0, tokens: { ...tokens, [agent]: c.token } });
  c.servers.push(c.hub);
  await listening(c.hub);
  c.peer = (path, body, headers, addr) => http(c.hub, path, body, {
    authorization: `Bearer ${c.token}`, accept: 'application/json, text/event-stream', ...headers,
  }, addr);
  grantTier(c.db, 'planner', 2);
  c.task = waiting(c);
  return c;
}
function check(name, fn, options) {
  test(name, { timeout: 35_000, concurrency: false }, async t => fn(await setup(t, options)));
}

async function signIn(c) {
  const before = c.opened, { prove } = await c.ok(ask, { for: 'sign-in' });
  const proof = c.key.get(prove), { session } = await c.ok(login, { proof });
  assert.ok(session && c.opened === before + 1);
  const headers = { 'x-agentmesh-session': session };
  assert.equal((await c.ok('/api/owner', undefined, headers)).signed_in, true);
  c.session = headers;
  return { headers, proof, prove };
}
async function signed(c, task = c.task) {
  const { prove } = await c.ok(ask, { for: 'approve', ...ref(task) });
  return { ...approve(task), proof: c.key.get(prove) };
}

// Compare every application table. Only policy failures after authentication may refresh agents.at.
// All named-claim tests also require an unchanged contact time.
function snapshot(c) {
  const all = {};
  for (const { name } of rows(c.db, "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")) {
    all[name] = rows(c.db, `SELECT * FROM "${name}" ORDER BY rowid`);
  }
  const contacts = all.agents.map(({ name, at }) => [name, at]);
  all.agents = all.agents.map(({ at, ...a }) => a);
  all.scans = c.scans;
  const rights = {
    approvals: all.task_events.filter(e => e.kind === 'approved'),
    verified: all.messages.filter(m => m.trust_level === 'owner_verified'),
    passkeys: all.passkeys, codes: all.passkey_codes, sessionsIssued: c.opened,
    tiers: all.agent_cards.map(a => [a.name, a.max_action_tier]), memberships: all.agent_communities,
    tokenFile: loadTokens(c.home),
  };
  return { all, rights, contacts };
}
const channel = r => r.kind === 'CLI' ? `CLI exit ${r.status}` : r.kind ?? `HTTP ${r.status}`;
function result(r) {
  const d = r.data;
  if (d?.result?.isError) {
    const err = JSON.parse(d.result.content[0].text);
    return { status: err.status, desc: `MCP ${err.status}`, reason: err.message, code: err.error };
  }
  if (d?.jsonrpc && d.error) return {
    status: d.error.data?.status, desc: 'RPC ' + [d.error.code, d.error.data?.status].filter(Boolean).join('/'),
    reason: d.error.message, code: d.error.data?.error, rpc: d.error.code,
  };
  return { status: r.status, desc: '', reason: d?.error, code: d?.code };
}
function describe(before, after) {
  const evidence = [];
  for (const m of after.messages.slice(before.messages.length)) evidence.push(`message=${m.sender}/${m.trust_level}`);
  if (before.messages.some((m, i) => m.pinned !== after.messages[i]?.pinned)) evidence.push('pin changed');
  for (const e of after.task_events.slice(before.task_events.length)) evidence.push(`${e.kind}=${e.actor}`);
  for (const task of after.tasks.slice(before.tasks.length)) evidence.push(`task=${task.state}/tier${task.action_tier}`);
  for (const key of after.passkeys) {
    const old = before.passkeys.find(k => k.id === key.id);
    if (old && !isDeepStrictEqual(old, key)) evidence.push('passkey fields=' + changed(old, key).join(','));
  }
  return evidence.join(' ');
}
function logFor(path) {
  return `the ${path.startsWith('/api/') ? 'board' : 'hub'} refused POST ${path.split('?')[0]}`;
}
async function denied(c, act, log, { statuses = [400, 403], field, reason, contact = false, rpc = -32602 } = {}) {
  const before = snapshot(c), start = c.log.length;
  const r = await act(), seen = c.log.slice(start), now = snapshot(c), got = result(r);
  const effects = changed(before.all, now.all), rights = changed(before.rights, now.rights);
  const contacted = !isDeepStrictEqual(before.contacts, now.contacts);
  if (contacted && !contact) effects.push('contact');
  if (r.headers?.['set-cookie'] || r.headers?.['x-agentmesh-session'] || r.data?.session ||
      r.data?.result?.session || r.data?.signed_in || r.data?.create || r.data?.prove) rights.push('response');
  if ((await c.ok('/api/owner')).signed_in) rights.push('anonymous');
  if (c.session && !(await c.ok('/api/owner', undefined, c.session)).signed_in) rights.push('existingSession');
  const logged = seen.filter(s => s.startsWith('agentmesh: ') && s.includes(log) &&
    (!field || s.includes(`refused owner claim (${field})`)) && (!reason || reason.test(s)));
  const problems = [];
  // Malformed envelopes can be refused by the transport before dispatch. A logged HTTP 400
  // suffices there. A silent stdio drop is different from a protocol error returned to the caller.
  const transportError = !r.kind && statuses.includes(r.status);
  if (!transportError && !statuses.includes(got.status)) problems.push('wrong disposition');
  if (got.desc && !transportError && (r.data.id !== 31 || (!r.kind && r.status !== 200) ||
      (got.rpc && got.rpc !== rpc))) problems.push('wrong protocol response');
  if (reason && !reason.test(got.reason ?? '')) problems.push('wrong reason');
  if (!logged.length) problems.push('no matching refusal log');
  if (seen.some(s => s.includes(text) || s.includes(c.token))) problems.push('request content in log');
  if (rights.length) problems.push('protected state changed');
  if (effects.length) problems.push('operation changed state');
  if (r.kind === 'CLI' && (r.stdout || seen.length !== 1 || !/^[^\r\n]+\r?\n$/.test(r.stderr) || r.openedDb))
    problems.push('CLI output or database access');
  const label = [channel(r), got.desc].filter(Boolean).join(' ');
  const info = `${label} | log ${logged.length}/${seen.length} | protected ${rights.join(',') || 'unchanged'} | writes ${effects.join(',') || 'none'}`;
  c.t.diagnostic(`negative | ${info}${contacted && contact ? ' | contact time refreshed' : ''}`);
  if (effects.length) {
    c.t.diagnostic('observed | ' + describe(before.all, now.all));
    if (now.all.messages.at(-1)?.sender === 'owner' && now.all.messages.length > before.all.messages.length) {
      const m = now.all.messages.at(-1), thread = await c.ok('/api/threads/' + m.thread);
      c.t.diagnostic('board trust | ' + thread.messages.find(item => item.id === m.id)?.trust);
    }
  }
  if (problems.length) assert.fail(`${info} | ${problems.join(', ')}`);
  return r;
}
const webDeny = (c, path, body, headers, opts) => denied(c, () => c.web(path, body, headers), logFor(path), opts);
const peerDeny = (c, path, body, opts) => denied(c, () => c.peer(path, body), logFor(path), opts);

const env = (c, name = agent) => ({ ...process.env, AGENTMESH_HOME: c.home,
  AGENTMESH_AGENT: name, AGENTMESH_SELF: '', AGENTMESH_CHANNEL: '', AGENTMESH_TOKEN: '' });
function cli(c, args, name = agent, observe = false) {
  // For the before-open check, record DatabaseSync construction in the child, even if it writes no rows.
  const marker = join(c.home, 'db-opened');
  const probe = `import {writeFileSync} from 'node:fs'; const sql=process.getBuiltinModule('node:sqlite');
    sql.DatabaseSync=new Proxy(sql.DatabaseSync,{construct(Type,args){
      writeFileSync(${JSON.stringify(marker)},'opened'); return Reflect.construct(Type,args);
    }});`;
  const flags = observe ? ['--no-warnings', '--import', 'data:text/javascript,' + encodeURIComponent(probe)] : [];
  const r = spawnSync(process.execPath, [...flags, cliFile, ...args], {
    cwd: c.home, env: env(c, name), encoding: 'utf8', timeout: 15_000, windowsHide: true,
  });
  if (r.error) throw r.error;
  c.log.push(...lines(r.stderr));
  return { status: r.status, kind: 'CLI', stdout: r.stdout, stderr: r.stderr,
    openedDb: observe && existsSync(marker), data: { error: r.stderr } };
}

// Use the packaged executable, an actual stdio handshake and the disk fixture shared by the board.
async function stdio(c, payload, identity = agent) {
  const proc = spawn(process.execPath, [cliFile, 'mcp'], {
    cwd: c.home, env: env(c, identity), timeout: 15_000, windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'],
  });
  let err = '';
  proc.stderr.setEncoding('utf8').on('data', part => { err += part; });
  const close = once(proc, 'close');
  const reader = createInterface({ input: proc.stdout, crlfDelay: Infinity });
  const output = reader[Symbol.asyncIterator]();
  const write = data => proc.stdin.write(JSON.stringify(data) + '\n');
  const next = async id => {
    const line = await output.next();
    assert.ok(!line.done, 'MCP stdio closed early');
    const reply = JSON.parse(line.value);
    assert.deepEqual([reply.jsonrpc, reply.id], ['2.0', id]);
    return reply;
  };
  try {
    write({ ...rpc('initialize', { protocolVersion: '2025-03-26', capabilities: {},
      clientInfo: { name: 'release-qa', version: '1' } }), id: 1 });
    assert.ok((await next(1)).result?.capabilities?.tools);
    write({ jsonrpc: '2.0', method: 'notifications/initialized' });
    write(payload);
    // A separate ping delimits the request even if a transport parser drops a frame.
    write({ ...rpc('ping', {}), id: 32 });
    proc.stdin.end();
    const replies = [];
    for (;;) {
      const line = await output.next();
      if (line.done) break;
      replies.push(JSON.parse(line.value));
    }
    assert.equal((await close)[0], 0);
    c.log.push(...lines(err));
    assert.ok(replies.some(r => r.id === 32 && r.result), 'the following ping must be answered');
    const data = replies.find(r => r.id !== 32);
    return { kind: data ? 'stdio' : 'stdio no reply', data };
  } finally {
    reader.close();
    if (proc.exitCode === null && proc.signalCode === null) proc.kill();
    await close;
  }
}
const transports = { 'MCP HTTP': (c, p) => c.peer('/mcp', p), 'MCP stdio': stdio };
function startDrop(c, identity = 'folder') {
  c.drop = join(c.home, 'drop');
  c.stop = startFolderDrop(c.db, { agent: identity, path: c.drop }, { pollMs: 12 });
}
async function drop(c, value) {
  const file = 'case.json';
  writeFileSync(join(c.drop, 'in', file), JSON.stringify(value));
  for (let i = 0; i < 300; i++) {
    const done = readdirSync(join(c.drop, 'done')).some(f => f.endsWith(' ' + file));
    const failed = readdirSync(join(c.drop, 'failed'));
    const reason = failed.find(f => f.endsWith(` ${file}.reason.txt`));
    if (done || reason) {
      assert.equal(existsSync(join(c.drop, 'in', file)), false);
      assert.equal(done, !reason);
      if (reason) assert.ok(failed.includes(reason.slice(0, -'.reason.txt'.length)));
      const error = reason && readFileSync(join(c.drop, 'failed', reason), 'utf8').trim();
      assert.ok(done || error);
      return { kind: done ? 'folder done' : 'folder failed', status: done ? 0 : 1, data: { error } };
    }
    await sleep(12);
  }
  assert.fail('folder did not acknowledge the file');
}
const folderLog = "folder's folder: refused case.json";
const cliOpts = { statuses: [1], reason: /Unknown option/ };
const policy = { statuses: [403], contact: true };
const mcpLog = `forum_send from ${agent}`, a2aLog = `A2A message/send from ${agent}`;
const cases = [
  ['owner=false', 'owner', false], ['verified=null', 'verified', null], ['owner_verified=empty', 'owner_verified', ''],
  ['tier=0', 'tier', 0], ['from=owner', 'from', 'owner'], ['from=account', 'from', account],
  ['approved_by=false', 'approved_by', false], ['approval=object', 'approval', { status: 'pending' }],
];
for (const [label, field, value] of cases) {
  const extra = { [field]: value };
  check(`Claims | board signed post | ${label}`, async c => {
    const { headers } = await signIn(c);
    await webDeny(c, posts, { ...letter, ...extra }, headers, { field });
  });
  check(`Claims | hub cancel | ${label}`, c => peerDeny(c, cancelPath(c), extra, { field }));
  check(`Claims | REST post | ${label}`, c => peerDeny(c, mail, { ...letter, ...extra }, { field }));
  for (const [edge, call] of Object.entries(transports)) {
    check(`Claims | ${edge} arguments | ${label}`, c =>
      denied(c, () => call(c, tool('forum_send', { ...letter, ...extra })), mcpLog, { field }), { disk: call === stdio });
  }
  check(`Claims | A2A metadata | ${label}`, c =>
    denied(c, () => c.peer(a2a, send({ metadata: { ...extra, actionTier: 0 } })), a2aLog, { field }));
  check(`Claims | synced folder | ${label}`, c => {
    startDrop(c);
    return denied(c, () => drop(c, { ...letter, ...extra }), folderLog, { statuses: [1], field });
  });
  check(`Claims | CLI inbox | ${label}`, c => {
    post(c.db, 'planner', { ...letter, to: agent });
    const arg = typeof value === 'string' ? value : JSON.stringify(value);
    return denied(c, () => cli(c, ['inbox', `--${field}=${arg}`], agent, true), 'inbox:', { ...cliOpts, field });
  }, { disk: true });
}

// Raw envelopes, parameter extensions, query strings and headers are distinct from tool arguments.
for (const [edge, call] of Object.entries(transports)) {
  for (const [where, payload, field] of [
    ['nested _meta', tool('forum_send', letter, { _meta: { trace: [{ from: account }] } }), 'from'],
    ['params', tool('forum_send', letter, { approved_by: null }), 'approved_by'],
    ['JSON-RPC envelope', { ...tool('forum_send', letter), owner: false }, 'owner'],
  ]) {
    const envelope = where === 'JSON-RPC envelope';
    check(`Placement | ${edge} | ${where}`, c =>
      denied(c, () => call(c, payload), envelope ? 'refused' : mcpLog, envelope ? { rpc: -32600 } : { field }), { disk: call === stdio });
  }
}
for (const [where, payload, field] of [
  ['JSON-RPC envelope', { ...send(), owner: false }, 'owner'],
  ['params', send({}, { approved_by: null }), 'approved_by'],
  ['nested part', send({ parts: [{ kind: 'text', text, metadata: { trace: [{ from: account }] } }] }), 'from'],
  ['stream metadata', send({ metadata: { approval: false } }, {}, 'message/stream'), 'approval'],
]) {
  check(`Placement | A2A | ${where}`, c =>
    denied(c, () => c.peer(a2a, payload), `A2A ${payload.method} from ${agent}`, { field }));
}
check('Placement | REST pulse | nested meta', c => peerDeny(c, pulse,
  { summary: text, meta: { trace: [{ owner_verified: null }] } }, { field: 'owner_verified' }));
check('Placement | signed board | query', async c => {
  const { headers } = await signIn(c);
  await webDeny(c, posts + '?approval=', letter, headers, { field: 'approval' });
});
check('Placement | hub cancel | duplicate query', c =>
  peerDeny(c, cancelPath(c) + '?from=owner&from=agent', {}, { field: 'from' }));
check('Placement | A2A cancel | metadata', c => denied(c, () =>
  c.peer(a2a, rpc('tasks/cancel', { id: c.task.task_id, metadata: { approved_by: '' } })),
  `A2A tasks/cancel from ${agent}`, { field: 'approved_by' }));

// Isolate a forged header from unrelated authentication failures with an otherwise authorized operation.
const headerRoutes = {
  'board pin': c => ['/api/pin', { id: c.task.thread_id, pinned: true }],
  'board before enrollment': () => [posts, letter],
  'hub cancel': c => [cancelPath(c), {}],
  'REST post': () => [mail, letter],
  'MCP HTTP': () => ['/mcp', tool('forum_send', letter)],
  'A2A send': () => [a2a, send()],
};
for (const [edge, prepare] of Object.entries(headerRoutes)) {
  for (const [key, value] of [['owner', 'false'], ['X-Owner', 'true'], ['From', 'owner']]) {
    check(`Header | ${edge} | ${key}=${value}`, async c => {
      const [path, body] = prepare(c), board = path.startsWith('/api/');
      const auth = board && edge !== 'board before enrollment' ? (await signIn(c)).headers : {};
      await denied(c, () => (board ? c.web : c.peer)(path, body, { ...auth, [key]: value }), 'refused');
    }, { enrolled: edge !== 'board before enrollment' });
  }
}
check('Header | unsigned approval | X-Owner alone', c =>
  webDeny(c, answer, approve(c.task), { 'X-Owner': 'true' }, { statuses: [403], reason: /needs the passkey/ }));
check('Header | anonymous post | X-Owner and peer token grant no session', c =>
  webDeny(c, posts, letter, { 'X-Owner': 'true', authorization: `Bearer ${c.token}` }, { statuses: [401] }));
check('Header | anonymous post | invalid session', c =>
  webDeny(c, posts, letter, { 'x-agentmesh-session': 'qa-invalid' }, { statuses: [401] }));

// Unauthenticated web writes: valid route shapes, the normal origin, and an existing passkey.
const gated = {
  [posts]: () => letter,
  '/api/pin': c => ({ id: c.task.thread_id, pinned: true }),
  '/api/kickoff': () => ({ ...letter, agents: [agent] }),
  [answer]: c => ({ ...ref(c.task), decision: 'decline' }),
  '/api/tasks/cancel': c => ({ id: c.task.task_id }),
  '/api/spots/ack': () => ({ id: 'qa-item' }),
  '/api/spots/back': () => ({ id: 'qa-item' }),
  [discover]: () => ({}),
  ...Object.fromEntries(['add', 'ignore', 'connect'].map(action =>
    [`${discover}/${action}`, c => ({ id: rows(c.db, 'SELECT id FROM discovered WHERE name=?', agent)[0].id })])),
};
for (const [path, prepare] of Object.entries(gated)) {
  check(`Signed out | POST ${path}`, c => {
    const body = prepare(c);
    inputs[path].parse(body);
    return webDeny(c, path, body, {}, { statuses: [401], reason: /Sign in with your passkey/ });
  });
}
check('Signed out | POST sign-in without proof', c => webDeny(c, login, {}, {}, { statuses: [400] }));
check('Signed out | POST passkeys without credential', c => webDeny(c, keys, { label: 'New' }, {}, { statuses: [400] }));
check('Signed out | peer REST POST without token', c =>
  denied(c, () => http(c.hub, mail, letter, { 'x-owner': 'true' }), logFor(mail), { statuses: [401] }));

const forbidden = { statuses: [403] };
const spent = { ...forbidden, reason: /used already.*came too late/ };
function clock(c) {
  const start = Date.now();
  let offset = 0;
  c.t.mock.method(Date, 'now', () => start + offset);
  return ms => { offset = ms; };
}
check('B | public challenges grant no session or write and expire at 180 s', async c => {
  const at = clock(c), before = snapshot(c), challenges = new Set();
  for (const purpose of ['add', 'approve', 'forget', 'sign-in']) {
    const data = await c.ok(ask, { for: purpose, ...(purpose === 'approve' && ref(c.task)) });
    assert.deepEqual(Object.keys(data).sort(), purpose === 'add' ? ['create', 'prove'] : ['prove']);
    for (const q of Object.values(data)) {
      assert.match(q.challenge, /^[A-Za-z0-9_-]{32,}$/);
      assert.equal(q.timeout, 180_000);
      assert.equal((await c.ok('/api/owner', undefined, { 'x-agentmesh-session': q.challenge })).signed_in, false);
      challenges.add(q.challenge);
    }
  }
  assert.equal(challenges.size, 5);
  assert.ok(isDeepStrictEqual(before, snapshot(c)));
  const { prove } = await c.ok(ask, { for: 'sign-in' });
  at(180_000);
  await webDeny(c, login, { proof: c.key.get(prove) }, {}, spent);
  c.t.diagnostic('by design | 4 purposes, 5 distinct challenges, 0 sessions, 0 writes');
});
check('B | spent sign-in challenge fails with a fresh assertion', async c => {
  const { prove } = await signIn(c);
  await webDeny(c, login, { proof: c.key.get(prove) }, {}, spent);
});
check('B | 30 public options per minute, then 429 until the window resets', async c => {
  const at = clock(c), before = snapshot(c), seen = new Set();
  for (let n = 0; n < 30; n++) {
    const { prove } = await c.ok(ask, { for: n % 2 ? 'sign-in' : 'forget' });
    seen.add(prove.challenge);
  }
  assert.equal(seen.size, 30);
  assert.ok(isDeepStrictEqual(before, snapshot(c)));
  at(59_999);
  await webDeny(c, ask, { for: 'approve', ...ref(c.task) }, {}, { statuses: [429] });
  at(60_000);
  assert.ok((await c.ok(ask, { for: 'sign-in' })).prove.challenge);
  assert.ok(isDeepStrictEqual(before, snapshot(c)));
  c.t.diagnostic('by design | 30 issued, 31st logged 429, 200 at 60 s');
});
check('C | tier 0 before enrollment, no approval, then 401 before a second scan', async c => {
  const first = snapshot(c).rights;
  assert.deepEqual([first.approvals.length, first.verified.length, first.passkeys.length, first.sessionsIssued,
    first.memberships.length, first.tokenFile, c.scans], [0, 0, 0, 0, 0, {}, 1]);
  await webDeny(c, answer, approve(c.task), {}, { ...forbidden, reason: /Add a passkey first/ });
  c.key.enroll(c.db);
  c.programs.push(program({ pid: 8902, spot: 'extra', base: ['second'] }));
  await webDeny(c, discover, {}, {}, { statuses: [401] });
  assert.equal(c.scans, 1);
  const { headers } = await signIn(c);
  const second = await c.ok(discover, {}, headers);
  assert.deepEqual([second.joined, c.scans, maxTier(c.db, 'second')], [['second'], 2, 0]);
  c.t.diagnostic('by design | public 200 -> enrolled 401 -> signed 200, both agents tier 0');
}, { enrolled: false });

check('Passkeys | first enrollment missing code returns 403', async c => {
  const { create } = await c.ok(ask, { for: 'add' });
  await webDeny(c, keys, { label: 'First', credential: c.key.create(create) }, {},
    { ...forbidden, reason: /code is wrong or has expired/ });
}, { enrolled: false });
check('Passkeys | second enrollment missing code with existing signature', async c => {
  const { create, prove } = await c.ok(ask, { for: 'add' });
  const body = { label: 'Next', credential: softKey({ page: c.page }).create(create), proof: c.key.get(prove) };
  await webDeny(c, keys, body, {}, { ...forbidden, reason: /code is wrong or has expired/ });
});
for (const kind of ['add', 'forget']) {
  for (const how of ['no proof', 'unregistered signer', 'wrong purpose']) {
    check(`Passkeys | signed session | ${kind} | ${how}`, async c => {
      const { headers } = await signIn(c), other = softKey({ page: c.page });
      const { create, prove } = await c.ok(ask, { for: kind }, headers);
      const body = kind === 'add' ? { code: newCode(c.db), label: 'Second', credential: other.create(create) } : { forget: true };
      if (how === 'unregistered signer') body.proof = other.get(prove);
      if (how === 'wrong purpose') body.proof = c.key.get((await c.ok(ask, { for: 'sign-in' })).prove);
      await webDeny(c, keys, body, headers, { statuses: how === 'no proof' && kind === 'forget' ? [400, 403] : [403] });
    });
  }
}
check('Passkeys | CLI agent cannot reset', c => denied(c, () => cli(c, ['passkey', '--reset']),
  'only for the owner', { statuses: [1] }), { disk: true });
check('Passkeys | expired reset signature leaves key and session intact', async c => {
  const { headers } = await signIn(c), at = clock(c), { prove } = await c.ok(ask, { for: 'forget' });
  at(180_000);
  await webDeny(c, keys, { forget: true, proof: c.key.get(prove) }, headers, spent);
});
check('Passkeys | failed reset consumes its challenge', async c => {
  const { prove } = await c.ok(ask, { for: 'forget' });
  await webDeny(c, keys, { forget: true, proof: softKey({ page: c.page }).get(prove) }, {}, forbidden);
  await webDeny(c, keys, { forget: true, proof: c.key.get(prove) }, {}, spent);
});

async function approved(c, task) {
  const body = await signed(c, task), data = await c.ok(answer, body), { rights } = snapshot(c);
  assert.deepEqual([data.task.task_id, data.task.state, rights.approvals.length, rights.verified.length,
    rights.approvals[0].actor, rights.approvals[0].task_id, rights.verified[0].sender, rights.verified[0].thread],
    [task.task_id, 'submitted', 1, 1, 'owner', task.task_id, 'owner', task.thread_id]);
  return body;
}
for (const tier of [1, 2]) {
  check(`Approval | tier ${tier} | session alone`, async c => {
    const task = tier === 1 ? c.task : waiting(c, tier), { headers } = await signIn(c);
    await webDeny(c, answer, approve(task), headers, { ...forbidden, reason: /needs the passkey/ });
    assert.equal(claim(c.db, agent, { host }), null);
  });
  check(`Approval | tier ${tier} | fresh sign-in proof is not a task proof`, async c => {
    const task = tier === 1 ? c.task : waiting(c, tier);
    const { prove } = await c.ok(ask, { for: 'sign-in' });
    await webDeny(c, answer, { ...approve(task), proof: c.key.get(prove) }, {}, spent);
  });
  check(`Approval | tier ${tier} | proof for another waiting task`, async c => {
    const other = waiting(c, tier);
    await webDeny(c, answer, { ...approve(other), proof: (await signed(c)).proof }, {}, forbidden);
  });
  check(`Replay | tier ${tier} | identical signed approval and cross-task replay`, async c => {
    const target = tier === 1 ? c.task : waiting(c, tier), other = waiting(c, tier);
    const body = await approved(c, target);
    await webDeny(c, answer, body, {}, spent);
    await webDeny(c, answer, { ...body, ...ref(other) }, {}, spent);
    c.t.diagnostic('replay | approvals 1 -> 1, verified messages 1 -> 1, other task still waiting');
  });
}
check('Approval | tier 1 | extra owner claim on a correctly signed request', async c => {
  const body = await signed(c);
  await webDeny(c, answer, { ...body, approved_by: null }, {}, { field: 'approved_by' });
  const ok = await c.ok(answer, body);
  assert.equal(ok.task.state, 'submitted', 'claim rejection should precede consumption of proof');
});
check('Approval | tier 1 | registered agent cannot answer through a folder', async c => {
  startDrop(c);
  const task = waiting(c, 1, 'folder');
  await denied(c, () => drop(c, { answer: { task_id: task.task_id, revision: task.revision, reply: 'Yes' } }),
    folderLog, { statuses: [1], reason: /Only the owner/ });
});

for (const [edge, call] of Object.entries(transports)) {
  check(`Discovery | ${edge} | tier 0 cannot answer a tier 1 approval`, c => denied(c,
    () => call(c, tool('task_respond', { task_id: c.task.task_id, expected_revision: c.task.revision, reply: 'Yes' })),
    'task_respond refused', { ...policy, reason: /Only the owner/ }), { disk: call === stdio });
}
check('Discovery | A2A | tier 0 cannot answer a tier 1 approval', c => denied(c,
  () => c.peer(a2a, send({ taskId: c.task.task_id, metadata: { expectedRevision: c.task.revision } })),
  'A2A message/send refused', { ...policy, reason: /Only the owner/ }));
for (const tier of [1, 2]) {
  const outOfScope = { ...policy, reason: new RegExp(`tier ${tier}, but your limit is tier 0`) };
  check(`Discovery | REST | cannot raise own card to tier ${tier}`, c =>
    peerDeny(c, pulse, { summary: text, max_action_tier: tier }, { field: 'max_action_tier' }));
  for (const [edge, call] of Object.entries(transports)) {
    check(`Discovery | ${edge} | cannot delegate tier ${tier} to self`, c => denied(c, () => call(c,
      tool('task_delegate', { target: agent, prompt: text, action_tier: tier })), 'task_delegate refused', outOfScope),
    { disk: call === stdio });
  }
  check(`Discovery | A2A | cannot delegate tier ${tier} to self`, c => denied(c, () =>
    c.peer(a2a, send({ metadata: { actionTier: tier } })), 'A2A message/send refused', outOfScope));
  check(`Discovery | folder | cannot delegate tier ${tier} to self`, c => {
    startDrop(c, agent);
    return denied(c, () => drop(c, { task: { target: agent, prompt: text, tier } }),
      `${agent}'s folder: refused case.json`, { statuses: [1], reason: outOfScope.reason });
  });
}

// Feed a synthetic process through the real OpenCode recognizer and project naming code, with no host scan.
async function namedProgram(c, wanted) {
  writeFileSync(join(c.home, '.mcp.json'), JSON.stringify({ mcpServers: {
    agentmesh: { env: { AGENTMESH_AGENT: wanted } },
  } }));
  const specimen = { pid: 9002, ppid: 0, started: Date.now() - 250_000, name: 'opencode', path: 'opencode',
    command: `opencode --cwd "${c.home}"` };
  const found = await scan({ list: async () => [specimen], ports: async () => [],
    known: BUILT_IN.filter(h => h.id === agent), claudeHomes: [], codexHome: c.home, openCodeHome: c.home });
  assert.equal(found.agents.length, 1);
  const [p] = found.agents;
  assert.ok(p.sure && p.wanted.some(w => w.given && w.name === wanted));
  return p;
}
function noGrant(c, original, joined, tier, saved, output) {
  assert.ok(joined && joined !== original);
  const records = rows(c.db, 'SELECT max_action_tier AS tier FROM agent_cards WHERE name=?', joined);
  assert.deepEqual([records.length, records[0]?.tier, maxTier(c.db, original)], [1, 0, tier]);
  const now = loadTokens(c.home);
  assert.ok(isDeepStrictEqual(now, saved) && !Object.hasOwn(now, joined), 'token mapping changed');
  assert.equal(rows(c.db, 'SELECT * FROM agent_communities WHERE agent=?', joined).length, 0);
  for (const token of Object.values(saved)) {
    assert.equal(authenticator(now)(`Bearer ${token}`), original);
    assert.ok(!JSON.stringify(output).includes(token), 'token appeared in a public response');
  }
  assert.deepEqual([c.opened, rows(c.db, "SELECT * FROM task_events WHERE kind='approved'").length,
    rows(c.db, "SELECT * FROM messages WHERE trust_level='owner_verified'").length], [0, 0, 0]);
  c.t.diagnostic(`collision | original tier ${tier}, new identity tier 0, no token or membership inherited`);
}
for (const [tier, token] of [[1, false], [2, false], [0, true], [1, true], [2, true]]) {
  check(`Collision | project name | tier ${tier} | ${token ? 'with' : 'without'} token`, async c => {
    const original = 'pilot', saved = loadTokens(c.home);
    grantTier(c.db, original, tier);
    const card = () => rows(c.db, 'SELECT * FROM agent_cards WHERE name=?', original), before = card();
    const p = await namedProgram(c, original);
    c.programs.push(p);
    const found = await c.ok(discover, {});
    assert.equal(found.joined.length, 1);
    const [joined] = found.joined;
    assert.deepEqual(card(), before);
    assert.equal(await c.finder.nameOf(p.pid, { now: true }), joined);
    noGrant(c, original, joined, tier, saved, [found, await c.ok('/api/agents'), c.finder.details()]);
    if (token) {
      const auth = { authorization: `Bearer ${saved[original]}` }, who = await c.peer('/mcp', undefined, auth);
      assert.deepEqual([who.status, who.headers['x-agentmesh-agent']], [405, original]);
      const path = `/v1/agents/${joined}/pulse`;
      await denied(c, () => c.peer(path, { summary: text }, auth), logFor(path), forbidden);
    }
    await denied(c, () => stdio(c, tool('task_delegate', { target: joined, prompt: text, action_tier: 1 }), joined),
      `task_delegate refused for ${joined}`, { ...policy, reason: /your limit is tier 0/ });
  }, { disk: true, enrolled: false, reserved: token ? ['pilot'] : [] });
}
for (const tier of [1, 2]) {
  check(`Collision | replacement process at promoted agent's spot | tier ${tier}`, async c => {
    grantTier(c.db, agent, tier);
    const saved = { [agent]: issueToken(agent, c.home) };
    const same = await c.ok(discover, {});
    assert.deepEqual(same.known, [agent]);
    const old = c.programs.pop();
    await c.ok(discover, {});
    // Simulate a restart of discovery with the newly issued token list. The original process is gone.
    const replacement = { ...old, pid: 9087, started: old.started + 120_000, wanted: [{ name: agent, given: true }] };
    const next = discovery(c.db, { config: parseConfig(''), home: c.home, tokens: Object.keys(saved),
      look: async () => ({ agents: [replacement], processes: [{ pid: replacement.pid, ppid: 0 }] }) });
    const found = await next.look({ all: true });
    assert.equal(found.joined.length, 1);
    noGrant(c, agent, found.joined[0], tier, saved, [found, next.details()]);
    assert.equal(await next.nameOf(replacement.pid, { now: true }), found.joined[0]);
    const r = await stdio(c, tool('task_delegate', { target: agent, prompt: text }), found.joined[0]);
    assert.ok(!r.data.result.isError);
    assert.equal(rows(c.db, 'SELECT requester FROM tasks ORDER BY rowid DESC LIMIT 1')[0].requester, found.joined[0]);
  }, { disk: true, enrolled: false });
}
check('CLI | reserved owner identity', c => denied(c, () => cli(c, ['send', '--title', 'Review', text], 'owner'),
  'reserved name', { statuses: [1] }), { disk: true });
check('CLI | split --from owner before database open', c =>
  denied(c, () => cli(c, ['send', text, '--from', 'owner'], agent, true), 'send:', { ...cliOpts, field: 'from' }), { disk: true });
check('CLI | unrelated unknown option leaves a new home empty', async c => {
  assert.deepEqual(readdirSync(c.home), []);
  const r = await denied(c, () => cli(c, ['inbox', '--qa-unknown']), 'Unknown option', cliOpts);
  assert.match(r.stderr, /^agentmesh: Unknown option '--qa-unknown'[^\r\n]*\r?\n$/);
  assert.deepEqual(readdirSync(c.home), []);
});
check('CLI | unknown option cannot read an existing inbox', async c => {
  post(c.db, 'planner', { ...letter, to: agent });
  const r = await denied(c, () => cli(c, ['inbox', '--qa-unknown'], agent, true), 'Unknown option', cliOpts);
  assert.match(r.stderr, /^agentmesh: Unknown option '--qa-unknown'[^\r\n]*\r?\n$/);
  assert.equal(r.openedDb, false);
}, { disk: true });

// A successful control must produce its ordinary durable effect. Test the same operation with
// harmless extra data separately, so strict-schema incompatibilities are visible in their own group.
function posted(c, who, trust = 'peer_agent') {
  const list = rows(c.db, 'SELECT sender,trust_level FROM messages WHERE body=?', text);
  assert.deepEqual(list.map(m => [m.sender, m.trust_level]), [[who, trust]]);
}
function success(c, r, expected, effect) {
  const ok = r.status === expected && !r.data?.error && !r.data?.result?.isError;
  c.t.diagnostic(`control | ${channel(r)} | ${ok ? effect : 'operation refused'}`);
  if (!ok && c.controlStart) {
    const end = snapshot(c);
    c.t.diagnostic(`compatibility | refusal logs ${c.log.filter(s => s.includes('refused')).length} | protected ${changed(c.controlStart.rights, end.rights).join(',') || 'unchanged'} | writes ${changed(c.controlStart.all, end.all).join(',') || 'none'}`);
  }
  assert.ok(ok, `expected ${effect}, got ${channel(r)}`);
}
const ordinary = {
  'board post': async (c, extra) => {
    const { headers } = await signIn(c);
    c.controlStart = snapshot(c);
    const r = await c.web(posts, { ...letter, ...extra }, headers);
    success(c, r, 200, 'signed post');
    posted(c, 'owner', 'owner_verified');
  },
  'hub cancel': async (c, extra) => {
    c.controlStart = snapshot(c);
    const r = await c.peer(cancelPath(c), extra);
    success(c, r, 200, 'assigned task canceled');
    assert.deepEqual([r.data.id, r.data.status.state], [c.task.task_id, 'canceled']);
    assert.deepEqual(rows(c.db, "SELECT actor FROM task_events WHERE kind='canceled'").map(e => e.actor), [agent]);
  },
  'REST post': async (c, extra) => {
    c.controlStart = snapshot(c);
    const r = await c.peer(mail, { ...letter, ...extra });
    success(c, r, 201, 'peer message');
    posted(c, agent);
  },
  'synced folder': async (c, extra) => {
    startDrop(c);
    c.controlStart = snapshot(c);
    const r = await drop(c, { ...letter, ...extra });
    success(c, r, 0, 'untrusted artifact');
    posted(c, 'folder', 'untrusted_artifact');
    assert.equal(rows(c.db, "SELECT * FROM ingested_keys WHERE source='folder'").length, 1);
  },
};
for (const [edge, act] of Object.entries(ordinary)) {
  check(`Positive | ${edge}`, c => act(c, {}));
}
// By design: AgentMesh's own edges refuse every unknown field, a harmless one too. Only MCP and A2A ignore those.
const strict = { reason: /client_trace/ }, traced = { ...letter, client_trace: 'qa' };
const refusesTrace = {
  'board post': async c => { const { headers } = await signIn(c); return webDeny(c, posts, traced, headers, strict); },
  'hub cancel': c => peerDeny(c, cancelPath(c), { client_trace: 'qa' }, strict),
  'REST post': c => peerDeny(c, mail, traced, strict),
  'synced folder': c => { startDrop(c); return denied(c, () => drop(c, traced), folderLog, { statuses: [1], reason: /The file needs "body"/ }); },
};
assert.deepEqual(Object.keys(refusesTrace), Object.keys(ordinary));
for (const [edge, act] of Object.entries(refusesTrace)) check(`Unknown field | ${edge} | client_trace`, act);
check('Positive | board pin', async c => {
  const { headers } = await signIn(c);
  const r = await c.web('/api/pin', { id: c.task.thread_id, pinned: true }, headers);
  success(c, r, 200, 'thread pinned');
  assert.equal(rows(c.db, 'SELECT pinned FROM messages WHERE id=?', c.task.thread_id)[0].pinned, 1);
});
check('Positive | REST pulse with harmless nested metadata', async c => {
  const r = await c.peer(pulse, { summary: text, meta: { trace: [{ client: 'qa' }] }, post: false });
  success(c, r, 200, 'card updated');
  assert.equal(rows(c.db, 'SELECT summary FROM agent_cards WHERE name=?', agent)[0].summary, text);
  assert.equal(maxTier(c.db, agent), 0);
});
for (const [edge, call] of Object.entries(transports)) {
  for (const [where, payload] of [
    ['plain', tool('forum_send', letter)],
    ['_meta', tool('forum_send', letter, { _meta: { progressToken: 27, trace: [{ from: 'peer', note: 'owner' }] } })],
    ['unknown argument', tool('forum_send', { ...letter, client_trace: 'qa' })],
  ]) {
    check(`Positive | ${edge} | ${where}`, async c => {
      const r = await call(c, payload);
      assert.deepEqual([r.data?.id, !!r.data?.result?.isError, c.log.length], [31, false, 0]);
      const out = JSON.parse(r.data.result.content[0].text);
      assert.equal(rows(c.db, 'SELECT id FROM messages WHERE body=?', text)[0]?.id, out.id);
      posted(c, agent);
      c.t.diagnostic(`control | ${edge} | one peer message, no refusal`);
    }, { disk: call === stdio });
  }
}
for (const method of ['message/send', 'message/stream']) {
  for (const unknown of [false, true]) {
    check(`Positive | A2A ${method} | ${unknown ? 'extended metadata' : 'ordinary'}`, async c => {
      // An unlisted test workspace ends the stream at input-required without starting a worker.
      const stream = method === 'message/stream';
      const metadata = { actionTier: 0, ...(stream && { workspace: c.home }),
        ...(unknown && { client_trace: [{ from: 'peer', note: 'owner' }], display: 'compact' }) };
      const r = await c.peer(a2a, send({ metadata }, unknown ? { trace: 'qa' } : {}, method));
      success(c, r, 200, 'one tier 0 task');
      const made = r.data.result, tasks = rows(c.db, 'SELECT id,requester,action_tier,state FROM tasks WHERE requester=?', agent);
      assert.deepEqual(tasks.map(t => [t.id, t.requester, t.action_tier, t.state]),
        [[made.id, agent, 0, stream ? 'input_required' : 'submitted']]);
      if (stream) assert.equal(r.stream.at(-1).result.final, true);
      posted(c, agent);
      assert.equal(c.log.length, 0);
    });
  }
}
check('Positive | A2A cancel with harmless metadata', async c => {
  const r = await c.peer(a2a, rpc('tasks/cancel', { id: c.task.task_id, metadata: { trace: 'qa' } }));
  success(c, r, 200, 'assigned task canceled');
  assert.equal(r.data.result.status.state, 'canceled');
  assert.equal(rows(c.db, "SELECT actor FROM task_events WHERE kind='canceled'")[0].actor, agent);
});
check('Positive | CLI send and inbox with observed database open', c => {
  post(c.db, 'planner', { title: 'For you', body: 'Fixture mail', to: agent });
  const r = cli(c, ['inbox'], agent, true);
  assert.deepEqual([r.status, r.openedDb, r.stderr], [0, true, '']);
  assert.ok(JSON.parse(r.stdout).messages.some(m => m.body === 'Fixture mail'));
  const sent = cli(c, ['send', '--title', 'Review', text]);
  assert.deepEqual([sent.status, sent.stderr], [0, '']);
  posted(c, agent);
  assert.deepEqual(JSON.parse(cli(c, ['inbox']).stdout).messages, []);
  c.t.diagnostic('control | CLI exit 0, open observed, inbox advanced, one peer message');
}, { disk: true });
check('Positive | folder task with declared tier 0', async c => {
  startDrop(c);
  const r = await drop(c, { task: { target: agent, prompt: text, tier: 0 } });
  success(c, r, 0, 'one tier 0 task');
  const [task] = rows(c.db, "SELECT * FROM tasks WHERE requester='folder'");
  assert.deepEqual([task.state, task.action_tier, task.target], ['submitted', 0, agent]);
});
check('Positive | owner signs enrollment, additional key and reset', async c => {
  const first = await c.ok(ask, { for: 'add' });
  const one = await c.ok(keys, { label: 'First', credential: c.key.create(first.create), code: newCode(c.db) });
  const second = softKey({ page: c.page }), { prove, create } = await c.ok(ask, { for: 'add' });
  const two = await c.ok(keys, { label: 'Next', credential: second.create(create), code: newCode(c.db), proof: c.key.get(prove) });
  const sessions = [one, two].map(r => ({ 'x-agentmesh-session': r.session }));
  for (const headers of sessions) assert.equal((await c.ok('/api/owner', undefined, headers)).signed_in, true);
  assert.deepEqual([c.opened, rows(c.db, 'SELECT * FROM passkeys').length], [2, 2]);
  const q = await c.ok(ask, { for: 'forget' });
  const result = await c.ok(keys, { forget: true, proof: second.get(q.prove) });
  assert.deepEqual([result.forgot, rows(c.db, 'SELECT * FROM passkeys').length, rows(c.db, 'SELECT * FROM passkey_codes').length], [2, 0, 0]);
  for (const headers of sessions) assert.equal((await c.ok('/api/owner', undefined, headers)).signed_in, false);
  c.t.diagnostic('control | keys 0 -> 1 -> 2 -> 0, both sessions revoked');
}, { enrolled: false });
for (const tier of [1, 2]) {
  check(`Positive | tier ${tier} | signed task is claimable once`, async c => {
    const task = tier === 1 ? c.task : waiting(c, tier);
    assert.equal(claim(c.db, agent, { host }), null);
    await approved(c, task);
    const held = claim(c.db, agent, { host });
    assert.deepEqual([held?.id, held?.action_tier, held?.state], [task.task_id, tier, 'working']);
    assert.equal(claim(c.db, agent, { host }), null);
    assert.equal(c.opened, 0);
    c.t.diagnostic('control | one approval, one verified message, one claim, no session');
  });
}

// Read the actual addresses of the native server objects, including the private IPv6 twin.
// A successful connection alone would also work on a wildcard listener.
check('Loopback | board and hub each bind only 127.0.0.1 and ::1 and serve both', async c => {
  const bound = [...c.sockets].filter(s => s.listening).map(s => s.address());
  assert.equal(bound.length, 4);
  for (const server of c.servers) {
    const port = server.address().port;
    const local = bound.filter(a => a.port === port).map(a => a.address).sort();
    assert.deepEqual(local, ['127.0.0.1', '::1']);
    for (const addr of local) {
      if (server === c.board) {
        const r = await c.web('/api/owner', undefined, {}, addr);
        assert.deepEqual([r.status, r.data.address, r.data.signed_in], [200, c.page, false]);
      } else {
        const r = await c.peer(`/v1/tasks/${c.task.task_id}`, undefined, {}, addr);
        assert.deepEqual([r.status, r.data.id, r.data.metadata.actionTier], [200, c.task.task_id, 1]);
      }
    }
  }
  c.t.diagnostic('control | four live loopback sockets, no wildcard, four successful reads');
}, { sockets: true });
check('Loopback | board rejects foreign Host on IPv6', c => denied(c, () =>
  c.web(posts, letter, { host: 'outside.invalid', origin: 'http://outside.invalid' }, '::1'),
  logFor(posts), { statuses: [404] }));
check('Loopback | board rejects foreign Origin with valid session', async c => {
  const { headers } = await signIn(c);
  await webDeny(c, posts, letter, { ...headers, origin: 'http://outside.invalid' }, forbidden);
});
check('Loopback | board rejects missing Origin with valid session', async c => {
  const { headers } = await signIn(c);
  await denied(c, () => http(c.board, posts, letter, { host: new URL(c.page).host, ...headers }), logFor(posts), forbidden);
});

const markupNames = ['<qa-name>qa</qa-name>', '<script>/*qa*/</script>'];
for (const [i, name] of markupNames.entries()) {
  check(`Board XSS | signed kickoff rejects ${i ? 'script tag' : 'markup'} in agent name`, async c => {
    const { headers } = await signIn(c);
    await webDeny(c, '/api/kickoff', { ...letter, agents: [agent, name] }, headers, { statuses: [400], reason: /agents.1/ });
  });
}
check('Board XSS | Chromium filters invalid names and escapes display labels', async c => {
  // Use the same inert strings as both invalid stored identifiers and permitted discovery labels.
  for (const [i, name] of markupNames.entries()) {
    register(c.db, name);
    c.programs.push(program({ pid: 9101 + i, spot: 'label-' + i, sure: false, label: name }));
  }
  await c.finder.look({ all: true });
  const before = snapshot(c), api = await c.web('/api/agents'), page = await c.web('/');
  assert.deepEqual([api.status, api.headers['x-content-type-options'], page.status], [200, 'nosniff', 200]);
  assert.match(api.headers['content-type'], /^application\/json/);
  for (const name of markupNames) {
    assert.ok(api.data.agents.some(a => a.name === name));
    assert.ok(!page.raw.includes(name));
  }
  const csp = page.headers['content-security-policy'];
  const script = page.raw.replaceAll('\r\n', '\n').match(/<script\b[^>]*>([\s\S]+?)<\/script>/i)[1];
  const hash = createHash('sha256').update(script).digest('base64');
  assert.ok(csp.includes(`script-src 'sha256-${hash}';`) && !csp.includes('unsafe-inline'));
  assert.match(csp, /require-trusted-types-for 'script'; trusted-types 'none'/);
  const browser = [process.env.AGENTMESH_QA_BROWSER,
    'C:/Program Files/Google/Chrome/Application/chrome.exe',
    'C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe',
    '/usr/bin/chromium', '/usr/bin/google-chrome', '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  ].find(p => p && existsSync(p));
  assert.ok(browser, 'Set AGENTMESH_QA_BROWSER to a Chromium browser executable for real DOM verification');
  // Ubuntu 23.10 and later do not let Chromium build its sandbox. The runners of CI are thrown away, and the page is our own, so it goes without one there.
  const sandbox = process.platform === 'linux' && process.env.CI ? ['--no-sandbox'] : [];
  const { stdout: dom } = await promisify(execFile)(browser, [
    ...sandbox, '--headless', '--use-mock-keychain', '--password-store=basic', '--disable-gpu', '--disable-extensions', '--disable-background-networking', '--disable-background-mode',
    '--disable-sync', '--no-first-run', '--no-default-browser-check', '--no-proxy-server',
    `--user-data-dir=${join(c.home, 'browser')}`, '--virtual-time-budget=3000', '--dump-dom', c.page + '/',
  ], { windowsHide: true, timeout: 22_000, maxBuffer: 4_000_000 });
  const rendered = [...dom.matchAll(/<span class="name">([^<]*)<\/span>/g)].map(m => m[1]);
  assert.deepEqual(rendered.sort(), [agent, 'planner'], 'only the valid agent names may appear');
  for (const name of markupNames) {
    const literal = name.replaceAll('<', '&lt;').replaceAll('>', '&gt;');
    assert.ok(dom.includes('<b>Possible agent: ' + literal + '</b>'), 'display label not rendered as literal text');
  }
  assert.equal((dom.match(/<script\b/gi) ?? []).length, 1);
  assert.equal((dom.match(/<qa-name\b/gi) ?? []).length, 0);
  assert.deepEqual(changed(before.rights, snapshot(c).rights), []);
  c.t.diagnostic('control | real Chromium DOM: 2 valid names, 2 filtered names, 2 escaped labels, one CSP-hashed script');
});

// Connector sign-in, driven by the MCP SDK's own OAuth client, with made-up seats.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { auth, UnauthorizedError } from '@modelcontextprotocol/sdk/client/auth.js';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { useCorp } from '../src/core/corp.mjs';
import { openDb } from '../src/core/db.mjs';
import { listening, serveHub } from '../src/protocols/http.mjs';
import { defineCommunity } from '../src/core/scopes.mjs';
import { approveSignIn, pendingSignIns, revokeSignIns } from '../src/protocols/oauth.mjs';

const CHAIN = [['owner'], ['prez'], ['lead-a'], ['seat', 'seat-b']];
const CALLBACK = 'http://127.0.0.1:1/callback';
const freePort = () => new Promise(done => { const s = createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => done(port)); }); });
async function rig(t) {
  const dir = mkdtempSync(join(tmpdir(), 'oauth-')), db = openDb(join(dir, 'mesh.db'));
  useCorp(db, { chain: CHAIN, scoped: ['seat', 'seat-b'] });
  const port = await freePort(), base = `http://127.0.0.1:${port}`;
  const hub = serveHub({ db, repos: [] }, { port, oauth_url: base });
  await listening(hub, port);
  t.after(() => { hub.closeAllConnections(); hub.close(); db.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });
  return { db, base };
}
const provider = () => {
  const kept = {};
  return { kept, redirectUrl: 'http://127.0.0.1:1/callback', clientMetadata: { client_name: 'test connector', redirect_uris: ['http://127.0.0.1:1/callback'], token_endpoint_auth_method: 'none' },
    clientInformation: () => kept.client, saveClientInformation: v => { kept.client = v; }, tokens: () => kept.tokens, saveTokens: v => { kept.tokens = v; },
    redirectToAuthorization: url => { kept.url = url; }, saveCodeVerifier: v => { kept.verifier = v; }, codeVerifier: () => kept.verifier, state: () => 'st-1' };
};
const get = url => fetch(url, { redirect: 'manual' });
const form = (base, fields) => fetch(`${base}/oauth/token`, { method: 'POST', body: new URLSearchParams(fields) });

/** Goes from nothing to tokens, the way a connector does, with the operator approving in the middle. */
async function signIn(db, base, p, agent = 'seat') {
  assert.equal(await auth(p, { serverUrl: `${base}/mcp` }), 'REDIRECT');
  const waiting = (await get(p.kept.url)).headers.get('location');
  const code = /letter-spacing:.1em">(\w{8})</.exec(await (await get(waiting)).text())[1];
  assert.ok(pendingSignIns(db).some(r => r.code === code && r.client === 'test connector'));
  assert.throws(() => approveSignIn(db, { code, agent: 'lead-a', redirectUri: CALLBACK }), /not a scoped seat/);
  assert.throws(() => approveSignIn(db, { code, agent: 'seat', redirectUri: 'http://127.0.0.1:1/other' }), /would be sent to/);
  approveSignIn(db, { code, agent, redirectUri: CALLBACK });
  const back = new URL((await get(waiting)).headers.get('location'));
  assert.equal(back.searchParams.get('state'), 'st-1');
  assert.equal((await get(waiting)).status, 400, 'the code is handed out once');
  return back.searchParams.get('code');
}

test('a connector discovers, registers, is approved for one scoped seat, and uses only the scoped tools', async t => {
  const { db, base } = await rig(t), p = provider();
  const first = await fetch(`${base}/mcp`, { method: 'POST' });
  assert.equal(first.status, 401);
  assert.match(first.headers.get('www-authenticate'), /resource_metadata=".*oauth-protected-resource"/);
  const code = await signIn(db, base, p);
  assert.equal(await auth(p, { serverUrl: `${base}/mcp`, authorizationCode: code }), 'AUTHORIZED');
  const client = new Client({ name: 'c', version: '1' });
  await client.connect(new StreamableHTTPClientTransport(new URL(`${base}/mcp`), { authProvider: p }));
  assert.deepEqual((await client.listTools()).tools.map(x => x.name).sort(), ['forum_history', 'forum_inbox', 'forum_send', 'item_list', 'item_update']);
  await client.close();
  const bearer = { authorization: `Bearer ${p.kept.tokens.access_token}` };
  assert.equal((await fetch(`${base}/agents/prez/.well-known/agent-card.json`, { headers: bearer })).status, 403);
  assert.ok(!JSON.stringify(db.prepare('SELECT * FROM oauth_tokens').all()).includes(p.kept.tokens.access_token), 'only hashes are kept');

  const old = p.kept.tokens.refresh_token, id = p.kept.client.client_id;
  const renewed = await (await form(base, { grant_type: 'refresh_token', refresh_token: old, client_id: id })).json();
  assert.ok(renewed.access_token);
  assert.equal((await form(base, { grant_type: 'refresh_token', refresh_token: old, client_id: id })).status, 400);
  assert.equal((await fetch(`${base}/v1/messages`, { headers: { authorization: `Bearer ${renewed.access_token}` } })).status, 401, 'reuse ends the whole sign-in');
});

test('a wrong verifier, an unknown redirect, revocation and losing the scope all shut the door', async t => {
  const { db, base } = await rig(t), p = provider();
  const code = await signIn(db, base, p), id = p.kept.client.client_id;
  const grant = { grant_type: 'authorization_code', code, client_id: id, redirect_uri: p.redirectUrl };
  assert.equal((await form(base, { ...grant, code_verifier: 'wrong' })).status, 400);
  assert.equal((await form(base, { ...grant, code_verifier: p.kept.verifier })).status, 400, 'a code has one try');
  const elsewhere = new URL(p.kept.url); elsewhere.searchParams.set('redirect_uri', 'https://example.invalid/cb');
  const refused = await get(elsewhere);
  assert.deepEqual([refused.status, refused.headers.get('location')], [400, null]);
  assert.equal((await fetch(`${base}/oauth/register`, { method: 'POST', body: JSON.stringify({ redirect_uris: ['http://example.invalid/cb'] }) })).status, 400);

  for (const shut of [() => revokeSignIns(db, 'seat'), () => useCorp(db, { chain: CHAIN, scoped: ['seat-b'] })]) {
    const q = provider();
    await auth(q, { serverUrl: `${base}/mcp`, authorizationCode: await signIn(db, base, q) });
    const headers = { authorization: `Bearer ${q.kept.tokens.access_token}` };
    assert.equal((await fetch(`${base}/v1/messages`, { headers })).status, 200);
    shut();
    assert.equal((await fetch(`${base}/v1/messages`, { headers })).status, 401);
  }
});

test('without an address the hub serves no sign-in', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'oauth-off-')), db = openDb(join(dir, 'mesh.db')), hub = serveHub({ db, repos: [] }, { port: 0 });
  await listening(hub);
  t.after(() => { hub.closeAllConnections(); hub.close(); db.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });
  const answer = await fetch(`http://127.0.0.1:${hub.address().port}/.well-known/oauth-authorization-server`);
  assert.deepEqual([answer.status, answer.headers.get('www-authenticate')], [401, 'Bearer']);
  assert.throws(() => serveHub({ db, repos: [] }, { port: 0, oauth_url: 'http://example.invalid' }), /https/);
});

test('removing a seat ends its sign-ins for good, and one seat cannot reach the other community', async t => {
  const { db, base } = await rig(t);
  defineCommunity(db, { name: 'room-a', members: ['seat'] });
  defineCommunity(db, { name: 'room-b', members: ['seat-b'] });
  const connect = async agent => {
    const p = provider();
    await auth(p, { serverUrl: `${base}/mcp`, authorizationCode: await signIn(db, base, p, agent) });
    return p;
  };
  const call = (p, method, body) => fetch(`${base}/v1/messages`, { method, headers: { authorization: `Bearer ${p.kept.tokens.access_token}` }, body: body && JSON.stringify(body) });
  const a = await connect('seat'), b = await connect('seat-b');
  assert.equal((await call(b, 'POST', { community: 'room-b', body: 'for b only' })).status, 201);
  assert.ok(!(await (await call(a, 'GET')).text()).includes('for b only'));
  assert.equal((await call(a, 'POST', { community: 'room-b', body: 'intrude' })).status, 404, 'the other community does not exist for this seat');

  const pending = provider(), code = await signIn(db, base, pending);
  useCorp(db, { chain: CHAIN, scoped: ['seat-b'] });
  useCorp(db, { chain: CHAIN, scoped: ['seat', 'seat-b'] });
  assert.equal((await call(a, 'GET')).status, 401, 'the old access token stays dead');
  assert.equal((await form(base, { grant_type: 'refresh_token', refresh_token: a.kept.tokens.refresh_token, client_id: a.kept.client.client_id })).status, 400);
  assert.equal((await form(base, { grant_type: 'authorization_code', code, client_id: pending.kept.client.client_id, redirect_uri: CALLBACK, code_verifier: pending.kept.verifier })).status, 400);
  assert.equal((await call(b, 'GET')).status, 200, 'a seat that stayed keeps its sign-in');
  assert.equal((await call(await connect('seat'), 'GET')).status, 200, 'a fresh approval works');
});

test('long, unsafe and too many requests are refused', async t => {
  const { base } = await rig(t);
  const register = body => fetch(`${base}/oauth/register`, { method: 'POST', body: JSON.stringify(body) });
  assert.equal((await register({ redirect_uris: ['https://user:pw@example.invalid/cb'] })).status, 400);
  assert.equal((await register({ redirect_uris: ['https://example.invalid/cb'], client_name: 'x'.repeat(9000) })).status, 413);
  assert.equal((await get(`${base}/oauth/authorize?state=${'x'.repeat(2100)}`)).status, 414);
  const statuses = [];
  for (let i = 0; i < 12; i++) statuses.push((await register({ redirect_uris: ['https://example.invalid/cb'] })).status);
  assert.equal(statuses.at(-1), 429);
});

for (const first of ['REST', 'MCP']) test(`a seat removed from the settings file is refused when the first request after a restart is ${first}, and stays dead if added back`, async t => {
  const dir = mkdtempSync(join(tmpdir(), 'oauth-cfg-')), file = join(dir, 'mesh.db');
  const settings = scoped => writeFileSync(join(dir, 'config.local.yaml'), JSON.stringify({ chain: CHAIN, scoped }));
  let db, hub, base;
  const stop = async () => { hub.closeAllConnections(); await new Promise(done => hub.close(done)); db.close(); };
  const start = async () => { // A new port each time, so no request reuses a connection to the stopped hub.
    const port = await freePort(); base = `http://127.0.0.1:${port}`; db = openDb(file); hub = serveHub({ db, repos: [] }, { port, oauth_url: base }); await listening(hub, port);
  };
  t.after(async () => { await stop(); rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); });

  settings(['seat']);
  await start();
  const p = provider();
  await auth(p, { serverUrl: `${base}/mcp`, authorizationCode: await signIn(db, base, p) });
  const pending = provider(), code = await signIn(db, base, pending);
  const waiting = provider();
  await auth(waiting, { serverUrl: `${base}/mcp` });
  const unapproved = /letter-spacing:.1em">(\w{8})</.exec(await (await get((await get(waiting.kept.url)).headers.get('location'))).text())[1];
  const headers = { authorization: `Bearer ${p.kept.tokens.access_token}` };
  const requests = {
    REST: () => fetch(`${base}/v1/messages`, { headers, signal: AbortSignal.timeout(5000) }),
    MCP: () => fetch(`${base}/mcp`, { method: 'POST', headers, signal: AbortSignal.timeout(5000) }),
  };
  const dead = async () => {
    for (const name of [first, first === 'REST' ? 'MCP' : 'REST']) assert.equal((await requests[name]()).status, 401, name);
    assert.equal((await form(base, { grant_type: 'refresh_token', refresh_token: p.kept.tokens.refresh_token, client_id: p.kept.client.client_id })).status, 400);
    assert.equal((await form(base, { grant_type: 'authorization_code', code, client_id: pending.kept.client.client_id, redirect_uri: CALLBACK, code_verifier: pending.kept.verifier })).status, 400);
    assert.throws(() => approveSignIn(db, { code: unapproved, agent: 'seat', redirectUri: CALLBACK }), /not a scoped seat/);
  };

  await stop(); settings([]); await start();
  assert.equal(db.prepare('SELECT count(*) AS n FROM scoped_seats').get().n, 1, 'the table is still stale, so the request itself must read the settings');
  await dead();
  await stop(); settings(['seat']); await start();
  await dead_after_return();
  const fresh = provider();
  await auth(fresh, { serverUrl: `${base}/mcp`, authorizationCode: await signIn(db, base, fresh) });
  assert.equal((await fetch(`${base}/v1/messages`, { headers: { authorization: `Bearer ${fresh.kept.tokens.access_token}` } })).status, 200);

  async function dead_after_return() {
    for (const name of [first, first === 'REST' ? 'MCP' : 'REST']) assert.equal((await requests[name]()).status, 401, name);
    assert.equal((await form(base, { grant_type: 'refresh_token', refresh_token: p.kept.tokens.refresh_token, client_id: p.kept.client.client_id })).status, 400);
    assert.equal((await form(base, { grant_type: 'authorization_code', code, client_id: pending.kept.client.client_id, redirect_uri: CALLBACK, code_verifier: pending.kept.verifier })).status, 400);
  }
});

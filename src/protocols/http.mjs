// The hub's network port: /mcp, A2A and plain REST, for agents that hold a token. The web board is on a separate port and never served here.
import { createHash, timingSafeEqual } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { createServer as createSocketServer } from 'node:net';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { z } from 'zod';
import { checkTokens } from '../core/config.mjs';
import { MeshError } from '../core/db.mjs';
import { checkHeaders, checkJson, checkQuery, headerClaims, ownerClaims, refused } from '../core/refusals.mjs';
import { agentCard, cancelTask, handleRpc, hubCard, readTask } from './a2a.mjs';
import { meshServer } from './mcp.mjs';
import { oauthAgent, oauthRoutes } from './oauth.mjs';
import { rest } from './rest.mjs';
import { corpOf } from '../core/corp.mjs';

const MAX_REQUEST = 1_048_576;
const digest = value => createHash('sha256').update(value).digest();

/** Returns a function that turns an Authorization header into an agent name. Tokens are compared as hashes, in constant time. */
export function authenticator(tokens) {
  const known = Object.entries(checkTokens(tokens)).map(([name, token]) => [name, digest(token)]);
  return header => {
    const presented = digest(/^Bearer\s+(\S+)$/i.exec(header ?? '')?.[1] ?? '');
    let found; // Checks every token, so timing does not show which one matched.
    for (const [name, expected] of known) if (timingSafeEqual(expected, presented)) found = name;
    return found;
  };
}

/** Reads a request body. Over the limit it keeps draining without storing, so the sender gets a clean 413. */
export const readBody = (req, limit = MAX_REQUEST) => new Promise((done, fail) => {
  const chunks = [];
  let size = 0;
  req.on('data', chunk => { size += chunk.length; if (size <= limit) chunks.push(chunk); })
    .on('end', () => size > limit ? fail(new MeshError('too_large', 'Request too large')) : done(Buffer.concat(chunks).toString('utf8')))
    .on('error', fail);
});

const nothing = z.strictObject({});
/** For a request that nobody reads the body of. One that has a body all the same is refused, instead of doing the rest of what it says. */
export async function checkNoBody(req) { if (Number(req.headers['content-length']) || req.headers['transfer-encoding']) checkJson(nothing, await readBody(req)); }

export const sendJson = (res, status, data) => res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', 'x-content-type-options': 'nosniff' }).end(JSON.stringify(data));

// No browser and no fetch() opens these ports (https://fetch.spec.whatwg.org/#port-blocking). Windows can give one away, because its range of free ports may begin at 1024.
const CLOSED = new Set([1719, 1720, 1723, 2049, 3659, 4045, 4190, 5060, 5061, 6000, 6566, 6665, 6666, 6667, 6668, 6669, 6679, 6697, 10080]);
export const HERE = ['127.0.0.1', '::1', 'localhost'];
const NO_ADDRESS = ['EADDRNOTAVAIL', 'EAFNOSUPPORT']; // This computer does not have ::1. Any other error means that ::1 is there and somebody else may answer at it.
const twins = new WeakMap(); // For a server on this computer only: the promise that ::1 is taken too.
/** Listens at 127.0.0.1 and at ::1. "localhost" means either one, so on one alone another program could take the other and pass for this server. When ::1 cannot be had, 127.0.0.1 is given back. Wait for listening() before you tell anybody the address. */
export function listenHere(server, port) {
  const twin = createSocketServer({ allowHalfOpen: true, noDelay: true }, socket => server.emit('connection', socket)), close = server.close.bind(server); // One server with two doors, so everything else about it is the same for both.
  let on = false;
  const open = async at => {
    try { twin.listen({ port: at, host: '::1', ipv6Only: true, exclusive: true }); await once(twin, 'listening'); if (!on) twin.close(); } catch (error) { // It may have been closed in the meantime.
      if (NO_ADDRESS.includes(error.code)) return console.error(`agentmesh: this computer has no ::1 (${error.code}), so port ${at} is open at 127.0.0.1 only`);
      await new Promise(done => { server.close(done); server.closeAllConnections(); }); // Never half open, whoever started it.
      throw error;
    }
  };
  server.on('listening', () => { on = true; const { port: at } = server.address(), ready = open(at); twins.set(server, ready); ready.catch(error => console.error(`agentmesh: port ${at} is not free at ::1: ${error.message}`)); });
  server.close = done => { on = false; twin.close(); return close(done); };
  return server.listen({ port, host: '127.0.0.1', exclusive: true });
}
/** Waits until a server listens. asked: the port from the settings. For 0 the system chooses one, and this moves on when it is one that nobody can open, or that another program has at ::1. */
export async function listening(server, asked = 0, tries = 20) {
  if (!server.listening && !twins.has(server)) await once(server, 'listening');
  let at = server.address();
  try { await twins.get(server); } catch (error) { if (asked || error.code !== 'EADDRINUSE' || !tries) throw error; at = null; } // It is closed already.
  if (at && (asked || !CLOSED.has(at.port))) return;
  if (at) await new Promise(done => server.close(done));
  twins.delete(server);
  return listening(server.listen({ port: 0, host: at?.address ?? '127.0.0.1', exclusive: true }), 0, tries - 1);
}

const SCOPED_ROUTES = [['POST', /^\/v1\/inbox$/], ['GET', /^\/v1\/messages$/], ['POST', /^\/v1\/messages$/], ['GET', /^\/v1\/items$/], ['GET', /^\/v1\/items\/\d+\/history$/], ['POST', /^\/v1\/items\/\d+\/status$/]];

/** ctx: { db, repos, host? }. publicUrl is what other machines use to reach this hub, for the agent cards. */
export function serveHub(ctx, { tokens = {}, host = '127.0.0.1', port = 9100, publicUrl, oauth_url: oauthUrl } = {}) {
  const identify = authenticator(tokens), oauth = oauthUrl ? oauthRoutes(ctx.db, oauthUrl) : null;
  const route = async (req, res, path, query, me) => {
    if (path === '/mcp') {
      if (req.method !== 'POST') return res.writeHead(405, { Allow: 'POST', 'x-agentmesh-agent': me }).end(); // Stateless: every request stands alone. "agentmesh join" reads whose token it has from this. Every MCP client tries it once, so it is not in the log.
      const server = meshServer(ctx, me), transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
      res.on('close', () => { void transport.close(); void server.close(); });
      await server.connect(transport);
      return transport.handleRequest(req, res);
    }
    // A scoped seat has these routes and no others: no agent cards, A2A, tasks, briefs or pulses.
    if (corpOf(ctx.db)?.isScoped(me) && !SCOPED_ROUTES.some(([method, pattern]) => method === req.method && pattern.test(path))) throw new MeshError('forbidden', `"${me}" is a scoped seat and cannot use this route`);
    const base = publicUrl ?? `http://${req.headers.host}`;
    const agent = /^\/agents\/([a-z0-9][a-z0-9-]{0,31})(\/a2a|\/\.well-known\/agent-card\.json)$/.exec(path);
    if (agent?.[2] === '/a2a' && req.method === 'POST') return handleRpc(ctx, me, agent[1], await readBody(req), res);
    if (agent && agent[2] !== '/a2a' && req.method === 'GET') return sendJson(res, 200, agentCard(ctx.db, base, agent[1]));
    const task = /^\/v1\/tasks\/([\w-]{1,64})(\/cancel)?$/.exec(path);
    if (task && !task[2] && req.method === 'GET') return sendJson(res, 200, readTask(ctx, me, null, task[1]));
    if (task?.[2] && req.method === 'POST') { checkJson(nothing, await readBody(req) || '{}'); return sendJson(res, 200, await cancelTask(ctx, me, null, task[1])); }
    const answer = await rest(ctx, me, { method: req.method, path, query, body: () => readBody(req) });
    if (!answer) throw new MeshError('not_found', 'Not found');
    return sendJson(res, answer.status, answer.data);
  };
  const server = createServer(async (req, res) => {
    const path = req.url.split('?')[0], query = new URLSearchParams(req.url.slice(path.length)); // Apart, because the query can hold anything and stays out of the log.
    let me;
    const refuse = (reason, claims) => refused(`the hub refused ${req.method} ${path.slice(0, 200)}${me ? ` from ${me}` : ''}`, reason, claims);
    try { // Nothing a request does may reject unhandled: that would stop the hub for every agent.
      if (oauth && await oauth.handle(req, res, path, query)) return; // Sign-in routes need no token, and check what they are sent themselves.
      const open = path === '/.well-known/agent-card.json' && req.method === 'GET';
      me = open ? undefined : identify(req.headers.authorization) ?? (oauth ? oauthAgent(ctx.db, req.headers.authorization) : undefined);
      if (!me && !open) { refuse('It has no valid token', [...headerClaims(req), ...[...query].flatMap(([key, value]) => ownerClaims({ [key]: value }))]); return res.writeHead(401, { 'WWW-Authenticate': oauth?.challenge ?? 'Bearer' }).end(); }
      checkHeaders(req);
      checkQuery(query);
      if (req.method !== 'POST') await checkNoBody(req);
      if (open) return sendJson(res, 200, hubCard(publicUrl ?? `http://${req.headers.host}`));
      await route(req, res, path, query, me);
    } catch (error) {
      const known = error instanceof MeshError;
      if (known) refuse(error.message, error.claims); else console.error(`agentmesh: request${me ? ` from ${me}` : ''} failed:`, error);
      if (res.headersSent) return res.end();
      sendJson(res, known ? error.status : 500, { error: known ? error.message : 'Internal error' });
    }
  });
  return HERE.includes(host) ? listenHere(server, port) : server.listen(port, host);
}

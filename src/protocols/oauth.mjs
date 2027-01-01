// Sign-in for MCP connectors that can only use OAuth: metadata, client registration, authorization code with PKCE, and refresh.
// Nobody types or sees a token or password. The sign-in page shows a short code, and a person with the hub's database approves that
// code for one scoped seat (scripts/oauth-seats.mjs). On only when the hub is configured with its public address (hub.oauth_url).
import { createHash, randomBytes, randomInt } from 'node:crypto';
import { corpOf } from '../core/corp.mjs';
import { MeshError, tx } from '../core/db.mjs';

const MINUTE = 60_000, ACCESS = 60 * MINUTE, REFRESH = 30 * 24 * 60 * MINUTE, PENDING = 10 * MINUTE, CODE = MINUTE;
const MAX_CLIENTS = 100, MAX_PENDING = 20, MAX_BODY = 8192;
const LOOPBACK = ['127.0.0.1', 'localhost', '[::1]'];
const LIMITS = { register: 10, authorize: 20, token: 60 }; // Per minute, for everybody together: behind a proxy all callers look alike.
const ALPHABET = 'BCDFGHJKLMNPQRSTVWXZ23456789'; // No vowels, and nothing that reads like something else.

const hash = value => createHash('sha256').update(value).digest('hex');
const secret = prefix => `${prefix}${randomBytes(32).toString('base64url')}`;
const escape = value => String(value).replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);
const secure = url => url.protocol === 'https:' || (url.protocol === 'http:' && LOOPBACK.includes(url.hostname));

/** The scoped seat an access token signs in, or undefined. A seat that is no longer scoped loses access at once. */
export function oauthAgent(db, header) {
  const token = /^Bearer\s+(amo_[\w-]{43})$/i.exec(header ?? '')?.[1];
  if (!token) return undefined;
  corpOf(db); // The current settings first: a seat taken out of them is gone before it is looked up.
  return db.prepare(`SELECT t.agent FROM oauth_tokens t JOIN scoped_seats s ON s.agent = t.agent
    WHERE t.hash = ? AND t.kind = 'access' AND t.expires_at > ?`).get(hash(token), Date.now())?.agent;
}

export const pendingSignIns = db => db.prepare(`SELECT r.user_code AS code, c.name AS client, r.client_id, r.redirect_uri, r.expires_at FROM oauth_requests r
  JOIN oauth_clients c ON c.id = r.client_id WHERE r.status = 'pending' AND r.expires_at > ? ORDER BY r.expires_at`).all(Date.now()).map(r => ({ ...r }));

/** The operator's yes. They name the seat and the exact callback address of the provider they trust. The client's name is whatever it called itself. */
export function approveSignIn(db, { code, agent, redirectUri }) {
  corpOf(db);
  return tx(db, () => {
    const request = db.prepare("SELECT * FROM oauth_requests WHERE user_code = ? AND status = 'pending' AND expires_at > ?").get(String(code).toUpperCase(), Date.now());
    if (!request) throw new MeshError('not_found', 'No sign-in is waiting with that code; it may have expired');
    if (!db.prepare('SELECT 1 FROM scoped_seats WHERE agent = ?').get(agent)) throw new MeshError('forbidden', `"${agent}" is not a scoped seat`);
    if (request.redirect_uri !== redirectUri) throw new MeshError('forbidden', `This sign-in would be sent to ${request.redirect_uri}, not ${redirectUri}`);
    db.prepare("UPDATE oauth_requests SET status = 'approved', agent = ? WHERE id_hash = ?").run(agent, request.id_hash);
    return { agent, redirectUri };
  });
}

/** Ends every sign-in of a seat. */
export const revokeSignIns = (db, agent) => tx(db, () => {
  db.prepare('DELETE FROM oauth_requests WHERE agent = ?').run(agent);
  return Number(db.prepare('DELETE FROM oauth_tokens WHERE agent = ?').run(agent).changes);
});

/** The request body, or null when it is too long. */
const read = req => new Promise((done, fail) => {
  const chunks = [];
  let size = 0;
  req.on('data', chunk => { size += chunk.length; if (size <= MAX_BODY) chunks.push(chunk); })
    .on('end', () => done(size > MAX_BODY ? null : Buffer.concat(chunks).toString('utf8')))
    .on('error', fail);
});
const HEADERS = { 'cache-control': 'no-store', 'x-content-type-options': 'nosniff', 'referrer-policy': 'no-referrer' };
const json = (res, status, data) => res.writeHead(status, { ...HEADERS, 'content-type': 'application/json; charset=utf-8' }).end(JSON.stringify(data));
const error = (res, code, why, status = 400) => json(res, status, { error: code, error_description: why });
const page = (res, status, title, body, head = '') => res.writeHead(status, { ...HEADERS, 'content-type': 'text/html; charset=utf-8', 'x-frame-options': 'DENY',
  'content-security-policy': "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'" })
  .end(`<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width">${head}<title>${title}</title><body style="font:18px system-ui;max-width:30em;margin:3em auto;padding:0 1em"><h1>${title}</h1>${body}`);

/** Returns a handler for the sign-in routes; it answers false for any other path. */
export function oauthRoutes(db, publicUrl) {
  const url = new URL(publicUrl);
  if (!secure(url) || url.pathname !== '/' || url.search || url.hash) throw new Error('hub.oauth_url must be an https address without a path (http only on this machine)');
  const issuer = url.origin;
  const resourceMetadata = { resource: `${issuer}/mcp`, authorization_servers: [issuer], bearer_methods_supported: ['header'] };
  const serverMetadata = { issuer, authorization_endpoint: `${issuer}/oauth/authorize`, token_endpoint: `${issuer}/oauth/token`, registration_endpoint: `${issuer}/oauth/register`,
    response_types_supported: ['code'], grant_types_supported: ['authorization_code', 'refresh_token'], code_challenge_methods_supported: ['S256'], token_endpoint_auth_methods_supported: ['none'] };
  const sweep = () => { const now = Date.now(); db.prepare('DELETE FROM oauth_requests WHERE expires_at <= ?').run(now); db.prepare('DELETE FROM oauth_tokens WHERE expires_at <= ?').run(now); };

  const register = async (req, res) => {
    const raw = await read(req);
    if (raw === null) return error(res, 'invalid_client_metadata', 'The body is too long', 413);
    let body;
    try { body = JSON.parse(raw); } catch { return error(res, 'invalid_client_metadata', 'The body is not JSON'); }
    const uris = body?.redirect_uris;
    const fine = uri => { try { const u = new URL(uri); return secure(u) && !u.hash && !u.username && !u.password; } catch { return false; } };
    if (!Array.isArray(uris) || !uris.length || uris.length > 5 || !uris.every(u => typeof u === 'string' && u.length <= 500 && fine(u))) return error(res, 'invalid_redirect_uri', 'Give one to five https redirect addresses');
    const id = secret('amc_'), name = String(body.client_name ?? 'unnamed').replace(/[^\x20-\x7e]/g, '?').slice(0, 60);
    const added = tx(db, () => {
      // When full, the oldest client that nobody signed in with makes room.
      if (db.prepare('SELECT count(*) AS n FROM oauth_clients').get().n >= MAX_CLIENTS) db.prepare(`DELETE FROM oauth_clients WHERE id = (SELECT id FROM oauth_clients
        WHERE id NOT IN (SELECT client_id FROM oauth_tokens) AND id NOT IN (SELECT client_id FROM oauth_requests) ORDER BY created_at LIMIT 1)`).run();
      if (db.prepare('SELECT count(*) AS n FROM oauth_clients').get().n >= MAX_CLIENTS) return false;
      db.prepare('INSERT INTO oauth_clients (id, name, redirect_uris, created_at) VALUES (?, ?, ?, ?)').run(id, name, JSON.stringify(uris), Date.now());
      return true;
    });
    if (!added) return error(res, 'temporarily_unavailable', 'Too many clients', 503);
    return json(res, 201, { client_id: id, client_name: name, redirect_uris: uris, token_endpoint_auth_method: 'none', grant_types: ['authorization_code', 'refresh_token'], response_types: ['code'] });
  };

  const authorize = (res, query) => {
    const client = db.prepare('SELECT * FROM oauth_clients WHERE id = ?').get(query.get('client_id') ?? '');
    const redirect = query.get('redirect_uri');
    // An unknown client or address is told here and never redirected to.
    if (!client || !JSON.parse(client.redirect_uris).includes(redirect)) return page(res, 400, 'Sign-in refused', '<p>Unknown client or redirect address.</p>');
    const challenge = query.get('code_challenge'), state = query.get('state') ?? '', resource = query.get('resource');
    if (query.get('response_type') !== 'code' || query.get('code_challenge_method') !== 'S256' || !/^[\w-]{43}$/.test(challenge ?? '') || state.length > 500
      || (resource && resource !== `${issuer}/mcp` && resource !== issuer && resource !== `${issuer}/`)) return page(res, 400, 'Sign-in refused', '<p>The request is not one this hub accepts.</p>');
    const id = secret(''), code = Array.from({ length: 8 }, () => ALPHABET[randomInt(ALPHABET.length)]).join('');
    const added = tx(db, () => {
      sweep();
      if (db.prepare("SELECT count(*) AS n FROM oauth_requests WHERE status = 'pending'").get().n >= MAX_PENDING) return false;
      db.prepare("INSERT INTO oauth_requests (id_hash, user_code, client_id, redirect_uri, challenge, state, expires_at, status) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending')")
        .run(hash(id), code, client.id, redirect, challenge, state, Date.now() + PENDING);
      return true;
    });
    if (!added) return page(res, 503, 'Try again later', '<p>Too many sign-ins are waiting.</p>');
    return res.writeHead(302, { ...HEADERS, location: `${issuer}/oauth/wait?id=${id}` }).end();
  };

  const wait = (res, query) => {
    const id = query.get('id') ?? '';
    const request = db.prepare('SELECT * FROM oauth_requests WHERE id_hash = ? AND expires_at > ?').get(hash(id), Date.now());
    if (!request || request.status === 'issued') return page(res, 400, 'Sign-in ended', '<p>Start again from the connector.</p>');
    if (request.status === 'pending') return page(res, 200, 'Waiting for approval', `<p>Code: <strong style="font-size:2em;letter-spacing:.1em">${escape(request.user_code)}</strong></p><p>The person who runs this hub approves this code for one agent. This page continues by itself.</p>`, '<meta http-equiv="refresh" content="3">');
    const code = secret('');
    db.prepare("UPDATE oauth_requests SET status = 'issued', code_hash = ?, expires_at = ? WHERE id_hash = ?").run(hash(code), Date.now() + CODE, request.id_hash);
    const target = new URL(request.redirect_uri);
    target.searchParams.set('code', code);
    if (request.state) target.searchParams.set('state', request.state);
    return res.writeHead(302, { ...HEADERS, location: target.href }).end();
  };

  const issue = (res, agent, client, grant) => {
    const access = secret('amo_'), refresh = secret('amr_');
    const add = db.prepare('INSERT INTO oauth_tokens (hash, kind, grant_id, agent, client_id, expires_at) VALUES (?, ?, ?, ?, ?, ?)');
    add.run(hash(access), 'access', grant, agent, client, Date.now() + ACCESS);
    add.run(hash(refresh), 'refresh', grant, agent, client, Date.now() + REFRESH);
    return [200, { access_token: access, token_type: 'Bearer', expires_in: ACCESS / 1000, refresh_token: refresh }];
  };
  const token = async (req, res) => {
    const raw = await read(req);
    if (raw === null) return error(res, 'invalid_request', 'The body is too long', 413);
    const form = new URLSearchParams(raw), type = form.get('grant_type'), client = form.get('client_id') ?? '';
    const refused = why => [400, { error: 'invalid_grant', error_description: why }];
    const [status, data] = tx(db, () => {
      sweep();
      if (type === 'authorization_code') {
        const request = db.prepare("SELECT * FROM oauth_requests WHERE code_hash = ? AND status = 'issued'").get(hash(form.get('code') ?? ''));
        if (!request) return refused('Unknown, used or expired code');
        db.prepare('DELETE FROM oauth_requests WHERE id_hash = ?').run(request.id_hash); // One try, right or wrong.
        if (!db.prepare('SELECT 1 FROM scoped_seats WHERE agent = ?').get(request.agent)) return refused('The seat is no longer scoped');
        const verifier = form.get('code_verifier') ?? '';
        const proof = /^[A-Za-z0-9._~-]{43,128}$/.test(verifier) && createHash('sha256').update(verifier).digest('base64url');
        if (request.client_id !== client || request.redirect_uri !== form.get('redirect_uri') || request.challenge !== proof) return refused('The code does not belong to this request');
        return issue(res, request.agent, client, secret(''));
      }
      if (type === 'refresh_token') {
        const row = db.prepare("SELECT * FROM oauth_tokens WHERE hash = ? AND kind = 'refresh' AND client_id = ?").get(hash(form.get('refresh_token') ?? ''), client);
        if (!row) return refused('Unknown or expired refresh token');
        if (row.used) { db.prepare('DELETE FROM oauth_tokens WHERE grant_id = ?').run(row.grant_id); return refused('A refresh token was used twice, so this sign-in is ended'); }
        if (!db.prepare('SELECT 1 FROM scoped_seats WHERE agent = ?').get(row.agent)) return refused('The seat is no longer scoped');
        db.prepare('UPDATE oauth_tokens SET used = 1 WHERE hash = ?').run(row.hash);
        return issue(res, row.agent, client, row.grant_id);
      }
      return [400, { error: 'unsupported_grant_type' }];
    });
    return json(res, status, data);
  };

  const windows = new Map();
  const tooMany = kind => {
    const now = Date.now(), at = windows.get(kind);
    if (!at || now - at.since >= MINUTE) { windows.set(kind, { since: now, n: 1 }); return false; }
    return ++at.n > LIMITS[kind];
  };

  return {
    challenge: `Bearer resource_metadata="${issuer}/.well-known/oauth-protected-resource"`,
    async handle(req, res, path, query) {
      if (path.startsWith('/oauth/')) corpOf(db);
      const kind = /^\/oauth\/(register|authorize|token)$/.exec(path)?.[1];
      if (kind && tooMany(kind)) { error(res, 'temporarily_unavailable', 'Too many requests; wait a minute', 429); return true; }
      if (kind === 'authorize' && String(query).length > 2000) { error(res, 'invalid_request', 'The request is too long', 414); return true; }
      if (req.method === 'GET' && (path === '/.well-known/oauth-protected-resource' || path === '/.well-known/oauth-protected-resource/mcp')) json(res, 200, resourceMetadata);
      else if (req.method === 'GET' && path === '/.well-known/oauth-authorization-server') json(res, 200, serverMetadata);
      else if (req.method === 'POST' && path === '/oauth/register') await register(req, res);
      else if (req.method === 'GET' && path === '/oauth/authorize') authorize(res, query);
      else if (req.method === 'GET' && path === '/oauth/wait') wait(res, query);
      else if (req.method === 'POST' && path === '/oauth/token') await token(req, res);
      else return false;
      return true;
    },
  };
}

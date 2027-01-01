#!/usr/bin/env node
// Run on the hub's machine. Approves, lists and ends connector sign-ins for scoped seats.
//   node scripts/oauth-seats.mjs list --db <mesh.db>
//   node scripts/oauth-seats.mjs approve <code> --agent <seat> --redirect-uri <address> --db <mesh.db>
//   node scripts/oauth-seats.mjs revoke --agent <seat> --db <mesh.db>
// Approve only a code that you can see on the screen of a sign-in you know about.
import { existsSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { corpOf } from '../src/core/corp.mjs';
import { openDb } from '../src/core/db.mjs';
import { approveSignIn, pendingSignIns, revokeSignIns } from '../src/protocols/oauth.mjs';

const { values, positionals: [command, code] } = parseArgs({ allowPositionals: true, options: { db: { type: 'string' }, agent: { type: 'string' }, 'redirect-uri': { type: 'string' } } });
const ready = values.db && existsSync(values.db) && (command === 'list' || (command === 'revoke' && values.agent) || (command === 'approve' && code && values.agent && values['redirect-uri']));
if (!ready) {
  console.error('Usage: oauth-seats.mjs list | approve <code> --agent <seat> --redirect-uri <address> | revoke --agent <seat>, each with --db <existing mesh.db>');
  process.exit(2);
}
const db = openDb(values.db);
try {
  corpOf(db); // The settings beside the database, as they are now.
  if (command === 'list') {
    for (const r of pendingSignIns(db)) console.log(`${r.code}  from "${r.client}"  client ${r.client_id}  sends to ${r.redirect_uri}  until ${new Date(r.expires_at).toISOString()}`);
  } else if (command === 'approve') {
    const done = approveSignIn(db, { code, agent: values.agent, redirectUri: values['redirect-uri'] });
    console.log(`Approved: "${done.agent}", sent to ${done.redirectUri}`);
  } else console.log(`Ended ${revokeSignIns(db, values.agent)} token(s) of "${values.agent}"`);
} catch (error) { console.error(error.message); process.exitCode = 1; } finally { db.close(); }

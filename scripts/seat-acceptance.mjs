#!/usr/bin/env node
// Every-seat acceptance: is each seat's wake push delivered, and does that seat then read and answer? One checker seat asks each to repeat a nonce.
// A seat passes only when the hub recorded its push for that very message as delivered (queued is not enough) and the seat itself replied in the
// thread with exactly the nonce. It runs on the hub's machine, because the delivery record is read from the database file, read only.
// This does not prove that the delivered push, and not a poll, is what made the seat read. For real seats, attach each seat's own run record.
//
//   MESH_CHECKER_TOKEN=... node scripts/seat-acceptance.mjs --url http://127.0.0.1:9100 --db <mesh.db> --seats a,b,c [--community name] [--wait 120]
//
// The token is read from the environment only. Output is seat names, results, ids and times: no message text, no token.
import { randomUUID } from 'node:crypto';
import { parseArgs } from 'node:util';
import { pathToFileURL } from 'node:url';
import { DatabaseSync } from '../src/core/sqlite.mjs';

export async function checkSeats({ url, token, dbFile, seats, community, waitMs = 120_000, pollMs = 1000 }) {
  const call = async (method, path, body) => {
    const response = await fetch(new URL(path, url), { method, signal: AbortSignal.timeout(30_000), headers: { authorization: `Bearer ${token}`, ...(body && { 'content-type': 'application/json' }) }, body: body && JSON.stringify(body) });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw Object.assign(new Error(`HTTP ${response.status}`), { status: response.status });
    return data;
  };
  const record = new DatabaseSync(dbFile, { readOnly: true });
  const push = record.prepare('SELECT state, attempts, done_at FROM wake_deliveries WHERE message_id = ? AND agent = ?');
  const results = await Promise.all(seats.map(async seat => {
    const started = Date.now(), nonce = `accept-${randomUUID()}`, result = (pass, detail) => ({ seat, pass, detail, ms: Date.now() - started });
    try {
      const sent = await call('POST', '/v1/messages', { to: seat, ...(community && { community }), title: 'Acceptance check', body: `Acceptance check. Reply in this thread with exactly: ${nonce}` });
      for (;;) {
        const { messages } = await call('GET', `/v1/messages?thread=${sent.thread}`);
        const reply = messages.find(m => m.from === seat && m.body.trim() === nonce);
        const wake = push.get(sent.id, seat), over = Date.now() - started >= waitMs;
        const done = (pass, detail) => ({ ...result(pass, detail), message: sent.id, ...(reply && { reply: reply.id }), ...(wake?.state === 'delivered' && { delivered: new Date(wake.done_at).toISOString(), attempts: wake.attempts }) });
        if (!wake) return done(false, 'no wake queued');
        if (wake.state === 'failed') return done(false, 'wake push failed');
        if (wake.state === 'delivered' && reply) return done(true, 'wake delivered, seat replied');
        if (over) return done(false, wake.state === 'delivered' ? 'wake delivered, no reply in time' : 'wake not delivered in time');
        await new Promise(next => setTimeout(next, pollMs));
      }
    } catch (error) { return result(false, error.status ? error.message : 'request failed'); }
  }));
  record.close();
  return results;
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const { values } = parseArgs({ options: { url: { type: 'string' }, db: { type: 'string' }, seats: { type: 'string' }, community: { type: 'string' }, wait: { type: 'string', default: '120' } } });
  const token = process.env.MESH_CHECKER_TOKEN, seats = values.seats?.split(',').map(s => s.trim()).filter(Boolean);
  if (!values.url || !values.db || !seats?.length || !token || !(Number(values.wait) > 0)) {
    console.error('Usage: MESH_CHECKER_TOKEN=... node scripts/seat-acceptance.mjs --url <hub> --db <mesh.db> --seats a,b,c [--community name] [--wait seconds]');
    process.exit(2);
  }
  const results = await checkSeats({ url: values.url, token, dbFile: values.db, seats, community: values.community, waitMs: Number(values.wait) * 1000 });
  for (const r of results) console.log(`${r.pass ? 'PASS' : 'FAIL'}  ${r.seat}  ${r.detail}  (${(r.ms / 1000).toFixed(1)}s, message ${r.message ?? '-'}, reply ${r.reply ?? '-'}, delivered ${r.delivered ?? '-'})`);
  const passed = results.filter(r => r.pass).length;
  console.log(`${passed}/${results.length} seats passed`);
  process.exit(passed === results.length ? 0 : 1);
}

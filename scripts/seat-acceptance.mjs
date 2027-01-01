#!/usr/bin/env node
// Every-seat acceptance: can each seat be woken, read a message and post? One checker seat asks each seat to repeat a nonce.
// A seat passes only when a reply from that seat carrying the nonce appears in the thread; nobody answers for it.
//
//   MESH_CHECKER_TOKEN=... node scripts/seat-acceptance.mjs --url http://127.0.0.1:9100 --seats a,b,c [--community name] [--wait 120]
//
// The token is read from the environment only. Output is seat names, results and times: no message text, no token.
import { randomUUID } from 'node:crypto';
import { parseArgs } from 'node:util';
import { pathToFileURL } from 'node:url';

export async function checkSeats({ url, token, seats, community, waitMs = 120_000, pollMs = 1000 }) {
  const call = async (method, path, body) => {
    const response = await fetch(new URL(path, url), { method, signal: AbortSignal.timeout(30_000), headers: { authorization: `Bearer ${token}`, ...(body && { 'content-type': 'application/json' }) }, body: body && JSON.stringify(body) });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw Object.assign(new Error(`HTTP ${response.status}`), { status: response.status });
    return data;
  };
  return Promise.all(seats.map(async seat => {
    const started = Date.now(), nonce = `accept-${randomUUID()}`, result = (pass, detail) => ({ seat, pass, detail, ms: Date.now() - started });
    try {
      const sent = await call('POST', '/v1/messages', { to: seat, ...(community && { community }), title: 'Acceptance check', body: `Acceptance check. Reply in this thread with exactly: ${nonce}` });
      const woken = Boolean(sent.wakes_queued?.includes(seat));
      for (;;) {
        const { messages } = await call('GET', `/v1/messages?thread=${sent.thread}`);
        if (messages.some(m => m.from === seat && m.body.includes(nonce))) return woken ? result(true, 'woken, read and replied') : result(false, 'replied, but no wake was queued for it');
        if (Date.now() - started >= waitMs) return result(false, woken ? 'wake queued, no reply in time' : 'no wake queued, no reply in time');
        await new Promise(done => setTimeout(done, pollMs));
      }
    } catch (error) { return result(false, error.status ? error.message : 'request failed'); }
  }));
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const { values } = parseArgs({ options: { url: { type: 'string' }, seats: { type: 'string' }, community: { type: 'string' }, wait: { type: 'string', default: '120' } } });
  const token = process.env.MESH_CHECKER_TOKEN, seats = values.seats?.split(',').map(s => s.trim()).filter(Boolean);
  if (!values.url || !seats?.length || !token || !(Number(values.wait) > 0)) {
    console.error('Usage: MESH_CHECKER_TOKEN=... node scripts/seat-acceptance.mjs --url <hub> --seats a,b,c [--community name] [--wait seconds]');
    process.exit(2);
  }
  const results = await checkSeats({ url: values.url, token, seats, community: values.community, waitMs: Number(values.wait) * 1000 });
  for (const r of results) console.log(`${r.pass ? 'PASS' : 'FAIL'}  ${r.seat}  ${r.detail}  (${(r.ms / 1000).toFixed(1)}s)`);
  const passed = results.filter(r => r.pass).length;
  console.log(`${passed}/${results.length} seats passed`);
  process.exit(passed === results.length ? 0 : 1);
}

// Wakes an agent by HTTP push whenever a message is addressed to it or @tags it. No magic keyword, no model-side switch.
// The push carries ids only, never the text: the agent reads the message with its own token (forum_inbox), so access rules still apply.
// Every push is a row in wake_deliveries, so a failed one is retried and never lost silently.
import { corpOf } from './corp.mjs';

const MAX_ATTEMPTS = 3, STALE_MS = 60_000, HOUR = 3_600_000;
const MENTION = /(?<![a-z0-9@-])@([a-z0-9][a-z0-9-]{0,31})(?![a-z0-9-])/g;

/** The names an @tag in a message points at. */
export const mentionsIn = body => [...new Set([...String(body).matchAll(MENTION)].map(m => m[1]))];

/** Queues a push for each target that has a wake URL. Call inside the transaction that wrote the message. Returns the agents queued. */
export function queueWakes(db, message, targets) {
  const corp = corpOf(db), queued = [];
  if (!corp) return queued;
  for (const agent of new Set(targets)) {
    if (agent === message.sender || !corp.wake.has(agent)) continue;
    if (db.prepare('INSERT OR IGNORE INTO wake_deliveries (message_id, agent, created_at) VALUES (?, ?, ?)').run(message.id, agent, Date.now()).changes) queued.push(agent);
  }
  if (queued.length) setImmediate(() => flushWakes(db).catch(error => console.error('agentmesh: wake delivery failed:', error.message)));
  return queued;
}

const payload = (db, row) => {
  const m = db.prepare('SELECT id, thread, sender, recipient, community, title, hops, approved_by_ryan FROM messages WHERE id = ?').get(row.message_id);
  return { event: 'mention', agent: row.agent, message_id: m.id, thread: m.thread, from: m.sender, ...(m.recipient && { to: m.recipient }), community: m.community, ...(m.title && { title: m.title }),
    approved_by_ryan: Boolean(m.approved_by_ryan), hint: 'Read it with forum_inbox (MCP) or POST /v1/inbox (HTTP) using your own token.' };
};

/** Sends every push that is waiting. Safe to call from several processes: a row is claimed before it is sent. */
export async function flushWakes(db, { fetchImpl = fetch } = {}) {
  const corp = corpOf(db);
  if (!corp) return 0;
  const now = Date.now();
  db.prepare("UPDATE wake_deliveries SET state = 'pending' WHERE state = 'sending' AND claimed_at < ?").run(now - STALE_MS);
  let sent = 0;
  for (const row of db.prepare("SELECT * FROM wake_deliveries WHERE state = 'pending' ORDER BY id").all()) {
    if (!db.prepare("UPDATE wake_deliveries SET state = 'sending', claimed_at = ?, attempts = attempts + 1 WHERE id = ? AND state = 'pending'").run(Date.now(), row.id).changes) continue;
    const target = corp.wake.get(row.agent), recent = db.prepare("SELECT count(*) AS n FROM wake_deliveries WHERE agent = ? AND state = 'delivered' AND done_at > ?").get(row.agent, Date.now() - HOUR).n;
    const finish = (state, error = null) => db.prepare('UPDATE wake_deliveries SET state = ?, done_at = ?, last_error = ? WHERE id = ?').run(state, Date.now(), error, row.id);
    if (!target) { finish('failed', 'no wake URL for this agent any more'); continue; }
    if (recent >= corp.wakeMax) { finish('failed', `more than ${corp.wakeMax} pushes in an hour; loop guard`); continue; }
    try {
      const response = await fetchImpl(target.url, { method: 'POST', redirect: 'error', signal: AbortSignal.timeout(10_000),
        headers: { 'content-type': 'application/json', ...(target.secret && { authorization: `Bearer ${target.secret}` }) }, body: JSON.stringify(payload(db, row)) });
      if (!response.ok) throw new Error(`the endpoint answered ${response.status}`);
      finish('delivered'); sent++;
    } catch (error) { // The message can name the URL and nothing else: no secret and no body is in it.
      const why = String(error.cause?.code ?? error.message).slice(0, 200);
      if (row.attempts + 1 >= MAX_ATTEMPTS) finish('failed', why);
      else db.prepare("UPDATE wake_deliveries SET state = 'pending', last_error = ? WHERE id = ?").run(why, row.id);
    }
  }
  return sent;
}

/** For the hub: retries what is waiting every few seconds, and once at start. */
export function startWakes(db, { everyMs = 15_000 } = {}) {
  const run = () => flushWakes(db).catch(error => console.error('agentmesh: wake retry failed:', error.message));
  run();
  const timer = setInterval(run, everyMs);
  timer.unref();
  return () => clearInterval(timer);
}

export const wakeLog = (db, limit = 50) => db.prepare('SELECT message_id, agent, state, attempts, last_error, created_at, done_at FROM wake_deliveries ORDER BY id DESC LIMIT ?').all(limit);

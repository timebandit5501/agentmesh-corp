// The task state machine. `revision` rises on every state change and acts as a claim ticket: whoever holds an old one is refused,
// so a second approval, a late worker or a run that was already replaced can never overwrite the current state.
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { assertCanAssign, corpOf } from './corp.mjs';
import { MeshError, tx } from './db.mjs';
import { MAX_BODY, MAX_HOPS, insertMessage, runDepth } from './forum.mjs';
import { approvalText, assertOwner, challengeOf, checkProof, hasPasskey, markUsed } from './owner.mjs';
import { contains, evaluate, workspaceKey } from './policy.mjs';
import { OWNER, SYSTEM, assertAgent, canSee, maxTier, requireCommunity, shownTrust, trustOf, visible } from './scopes.mjs';

export const LEASE_MS = 90_000; // Workers renew about every 30s; a missed lease means the worker is gone.
export const QUEUE_TTL_MS = 24 * 3_600_000; // How long a task may wait for a worker.
export const KEY_TTL_MS = 7 * 24 * 3_600_000;
const MODES = ['live_only', 'fresh', 'worktree', 'resume_cold_only'];

// `working` always means a worker holds a lease. An answered or approved task returns to `submitted` and is claimed again.
const NEXT = {
  submitted: ['working', 'failed', 'canceled'],
  working: ['input_required', 'completed', 'failed', 'canceled', 'submitted'], // Back to submitted only for the reconciler's one retry.
  input_required: ['submitted', 'canceled'],
};

const parse = text => text == null ? null : JSON.parse(text);
const iso = ms => ms == null ? null : new Date(ms).toISOString();
const taskById = (db, id) => db.prepare('SELECT * FROM tasks WHERE id = ?').get(id);
const latest = (db, id, kind) => parse(db.prepare('SELECT payload_json FROM task_events WHERE task_id = ? AND kind = ? ORDER BY id DESC LIMIT 1').get(id, kind)?.payload_json);

export function addEvent(db, taskId, kind, actor, payload = null, surface = null) {
  db.prepare('INSERT INTO task_events (task_id, at, kind, actor, surface, payload_json) VALUES (?, ?, ?, ?, ?, ?)').run(taskId, Date.now(), kind, actor, surface, payload && JSON.stringify(payload));
}

/** Moves a task to a new state if nothing changed since `task` was read. `set` holds extra column values from trusted code only. */
export function transition(db, task, state, set = {}) {
  if (!NEXT[task.state]?.includes(state)) throw new MeshError('conflict', `This task is already ${task.state}`);
  const columns = Object.keys(set).map(column => `, ${column} = :${column}`).join('');
  const { changes } = db.prepare(`UPDATE tasks SET state = :state, revision = revision + 1, updated_at = :now${columns} WHERE id = :id AND revision = :revision`)
    .run({ ...set, state, now: Date.now(), id: task.id, revision: task.revision });
  if (!changes) throw new MeshError('conflict', 'This task changed in the meantime');
  return taskById(db, task.id);
}

/**
 * Replies in the task's thread, one hop further than the task itself (a person's reply starts again at 0). Address the target only
 * by leaving `to` null: the queue already delivers the task to it, and an addressed message would start a second run.
 */
export function announce(db, task, { sender = task.target, to = task.requester, body, trust = trustOf(sender) }) {
  return insertMessage(db, { sender, recipient: to, re: task.thread_id, community: task.community, body: body.slice(0, MAX_BODY), hops: sender === OWNER ? 0 : task.chain_hops + 1, trust });
}

export const unlock = (db, id) => db.prepare('DELETE FROM workspace_locks WHERE task_id = ?').run(id);

/** What a caller may see of a task. Sessions, folders and process details go only to the people involved. */
function view(db, me, t) {
  const involved = [OWNER, t.requester, t.target].includes(me);
  const pause = t.state === 'input_required' ? latest(db, t.id, 'input_required') : null;
  const summary = ['completed', 'failed'].includes(t.state) ? latest(db, t.id, t.state)?.summary : null;
  return { task_id: t.id, context_id: t.context_id, thread_id: t.thread_id, state: t.state, revision: t.revision, requester: t.requester, target: t.target, community: t.community,
    skill: t.skill, action_tier: t.action_tier, trust: shownTrust(t.requester, t.trust_level), prompt: t.input_prompt, artifacts: parse(t.artifacts_json), created_at: iso(t.created_at), updated_at: iso(t.updated_at),
    ...(pause && { waiting_for: pause }), ...(summary && { summary }), ...(involved && { target_mode: t.target_mode, session_id: t.session_id, workspace: t.workspace, worker_host: t.worker_host, worker_pid: t.worker_pid }) };
}

function requireTask(db, me, id) {
  const task = db.prepare(`SELECT * FROM tasks WHERE id = :id AND ${visible()}`).get({ me, id });
  if (!task) throw new MeshError('not_found', `No task "${id}" that you can see`);
  return task;
}

export const getTask = (db, me, id) => view(db, me, requireTask(db, me, id));

export function listTasks(db, me, { contextId = null, threadId = null, state = null, agent = null, limit = 50 } = {}) {
  return db.prepare(`SELECT * FROM tasks WHERE (:contextId IS NULL OR context_id = :contextId) AND (:threadId IS NULL OR thread_id = :threadId) AND (:state IS NULL OR state = :state)
    AND (:agent IS NULL OR target = :agent OR requester = :agent) AND ${visible()} ORDER BY updated_at DESC, id LIMIT :limit`).all({ me, contextId, threadId, state, agent, limit }).map(t => view(db, me, t));
}

/** True once a task needs nothing more from its worker: it is over, or it waits for an answer. */
export const isSettled = state => !['submitted', 'working'].includes(state);

/** Waits up to `seconds` for a task to settle, then returns it as it is. */
export async function waitForTask(db, me, id, seconds) {
  const end = Date.now() + seconds * 1000;
  for (;;) {
    const task = getTask(db, me, id);
    if (isSettled(task.state) || Date.now() >= end) return task;
    await sleep(Math.min(250, Math.max(1, end - Date.now())));
  }
}

/**
 * Queues work for another agent and returns at once. The result, or a question, is posted to the task's thread.
 * threadId puts the task in an existing thread. SYSTEM may only be passed by the hub's own code; every protocol refuses that name.
 */
export function delegate(db, me, { target, prompt, skill = null, contextId, threadId, community, targetMode = 'fresh', sessionId = null, workspace = null, tier = 0, idempotencyKey, repos = [], surface = null }) {
  if (![OWNER, SYSTEM].includes(me)) assertAgent(me);
  assertOwner(db, me, false); // The board has no way to give out work yet.
  assertAgent(target);
  assertCanAssign(db, me, target);
  if (corpOf(db)?.isScoped(me) || corpOf(db)?.isScoped(target)) throw new MeshError('forbidden', 'Scoped seats cannot give or be given delegated tasks');
  if (typeof prompt !== 'string' || !prompt.trim()) throw new MeshError('invalid', 'A task needs a prompt');
  if (!MODES.includes(targetMode)) throw new MeshError('invalid', `target_mode must be one of ${MODES.join(', ')}`);
  if (![0, 1, 2].includes(tier)) throw new MeshError('invalid', 'action_tier must be 0, 1 or 2');
  if (targetMode === 'resume_cold_only' && !sessionId) throw new MeshError('invalid', 'resume_cold_only needs a session_id');
  const folder = workspace == null ? null : workspaceKey(workspace);

  return tx(db, () => {
    const now = Date.now();
    const key = idempotencyKey && `task:${me}:${idempotencyKey}`; // Per caller, so nobody can probe or collide with another agent's keys.
    const seen = key && db.prepare('SELECT task_id FROM ingested_keys WHERE key = ? AND at > ?').get(key, now - KEY_TTL_MS);
    if (seen) return { ...getTask(db, me, seen.task_id), duplicate: true };

    const prior = threadId ? db.prepare('SELECT community, id AS thread_id FROM messages WHERE id = ? AND id = thread').get(threadId)
      : contextId && db.prepare('SELECT community, thread_id FROM tasks WHERE context_id = ? ORDER BY created_at LIMIT 1').get(contextId);
    if ((threadId && !prior) || (prior && !canSee(db, me, prior.community))) throw new MeshError('not_found', `No ${threadId ? `thread #${threadId}` : `context "${contextId}"`} that you can use`);
    if (prior && community && community !== prior.community) throw new MeshError('invalid', 'A follow-up task stays in its context\'s community');
    const room = requireCommunity(db, me, prior?.community ?? community ?? 'general');

    if (!db.prepare('SELECT 1 FROM agents WHERE name = :target UNION SELECT 1 FROM agent_cards WHERE name = :target').get({ target })) throw new MeshError('not_found', `No agent named "${target}" has connected`);
    if (!canSee(db, target, room)) throw new MeshError('forbidden', `"${target}" cannot read "${room}", so it cannot be given work there`);
    const hops = runDepth(db, me, now);
    if (hops > MAX_HOPS) throw new MeshError('loop_limit', `This chain of agents has reached its limit of ${MAX_HOPS} hand-offs. A person has to continue it.`);
    // Resuming a session exposes what was said in it, so the caller must already know it from a task they can see.
    if (sessionId && me !== OWNER && !db.prepare(`SELECT 1 FROM tasks WHERE session_id = :sessionId AND target = :target AND ${visible()}`).get({ me, sessionId, target })) {
      throw new MeshError('forbidden', 'You can only resume a session from a task you can see');
    }
    const { verdict, reason } = evaluate({ tier, limit: maxTier(db, me), workspace: folder, community: room, repos });
    if (verdict === 'deny') throw new MeshError('forbidden', reason);

    const id = randomUUID(), firstLine = prompt.trim().split('\n', 1)[0].slice(0, 120);
    const message = insertMessage(db, { sender: me, re: prior?.thread_id, community: room, title: prior ? null : `Task for ${target}: ${firstLine}`, body: prompt.slice(0, MAX_BODY), hops, trust: trustOf(me) });
    db.prepare(`INSERT INTO tasks (id, context_id, thread_id, requester, target, skill, community, trust_level, action_tier, target_mode, session_id, workspace, state, input_prompt, chain_hops, ttl_until, created_at, updated_at)
      VALUES (:id, :context, :thread, :me, :target, :skill, :room, :trust, :tier, :targetMode, :sessionId, :folder, :state, :prompt, :hops, :ttl, :now, :now)`)
      .run({ id, context: contextId ?? randomUUID(), thread: prior?.thread_id ?? message, me, target, skill, room, trust: trustOf(me), tier, targetMode, sessionId, folder,
        state: verdict === 'ask' ? 'input_required' : 'submitted', prompt, hops, ttl: now + QUEUE_TTL_MS, now });
    addEvent(db, id, 'created', me, null, surface);
    if (key) db.prepare('INSERT OR REPLACE INTO ingested_keys (key, source, task_id, at) VALUES (?, ?, ?, ?)').run(key, me, id, now);
    if (verdict === 'ask') {
      addEvent(db, id, 'input_required', SYSTEM, { kind: 'approval', prompt: reason });
      announce(db, taskById(db, id), { sender: SYSTEM, to: OWNER, body: `Approval needed before ${target} starts. ${reason}.` });
    }
    return getTask(db, me, id);
  });
}

/** The part of an approval that belongs to the pause: which revision is waiting, and why. */
const approvalOf = (db, task) => ({ revision: task.revision, reason: latest(db, task.id, 'input_required').prompt });
/** The text that the owner signs to approve a waiting task. */
export function textToApprove(db, { id, revision, reply = '', nonce }) {
  const task = requireTask(db, OWNER, id);
  if (task.state !== 'input_required' || task.revision !== revision || latest(db, id, 'input_required').kind !== 'approval') throw new MeshError('already_resolved', `This task no longer waits for an approval; it is now ${task.state} at revision ${task.revision}`);
  return approvalText(task, { ...approvalOf(db, task), reply, nonce });
}

/** What a worker needs to know from a task's past: the latest answer, which approvals were given, and whether a run already began. */
function past(db, id) {
  const found = { reply: null, replyFrom: null, replyProven: false, question: null, approvals: [], started: false };
  let asked = null;
  for (const { kind, actor, payload_json: json } of db.prepare("SELECT kind, actor, payload_json FROM task_events WHERE task_id = ? AND kind IN ('input_required', 'approved', 'replied', 'started') ORDER BY id").all(id)) {
    if (kind === 'input_required') asked = parse(json);
    else if (kind === 'approved') found.approvals.push(asked.prompt);
    else if (kind === 'started') found.started = true;
    else if (asked.kind !== 'blocked') Object.assign(found, { reply: parse(json).reply, replyFrom: actor, replyProven: Boolean(parse(json).proven), question: asked.kind === 'question' ? asked.prompt : null }); // "Try again now" is not an answer to the agent's own question.
  }
  return found;
}

/**
 * Whether the owner's passkey signed every approval that a queued task needed. The hub checked that once already. This check catches an approval
 * that was written past the hub, or a task that was changed after it. Such a task fails in the open.
 */
function approved(db, task) {
  let asked = null, given = 0, problem = null;
  for (const { kind, payload_json: json } of db.prepare("SELECT kind, payload_json FROM task_events WHERE task_id = ? AND kind IN ('input_required', 'approved') ORDER BY id").all(task.id)) {
    const payload = parse(json);
    if (kind === 'input_required') { if (asked) problem = 'an approval is missing'; asked = payload.kind === 'approval' ? payload.prompt : null; continue; }
    if (!asked) continue;
    try { checkProof(db, payload?.proof, { challenge: challengeOf(approvalText(task, { ...payload?.proof, reason: asked, reply: payload?.reply })) }); } catch (error) {
      if (!(error instanceof MeshError)) throw error;
      problem = error.message;
    }
    asked = null; given++;
  }
  if (asked || (task.action_tier === 2 && !given)) problem = 'an approval is missing';
  if (!problem) return true;
  console.error(`agentmesh: task ${task.id} was not started, because its approval could not be checked: ${problem}`);
  const summary = 'This task was not started, because its approval could not be checked. Give it again, and approve it on the board with your passkey.';
  addEvent(db, task.id, 'failed', SYSTEM, { summary });
  announce(db, task, { sender: SYSTEM, body: summary });
  transition(db, task, 'failed', { lease_until: null });
  return false;
}

/** Takes the oldest runnable task for an agent, or null. Changing work in one folder runs one task at a time per machine. */
export function claim(db, agent, { host, leaseMs = LEASE_MS }) {
  assertAgent(agent);
  return tx(db, () => {
    const now = Date.now(), leaseUntil = now + leaseMs;
    // A lock counts for as long as its row exists. Only the reconciler clears an abandoned one, after making sure its process is gone.
    const held = db.prepare('SELECT workspace FROM workspace_locks WHERE host = ?').all(host).map(l => l.workspace);
    const needsLock = t => t.action_tier >= 1 && t.workspace && t.target_mode !== 'worktree';
    const task = db.prepare(`SELECT * FROM tasks WHERE target = ? AND state = 'submitted' AND (ttl_until IS NULL OR ttl_until > ?) ORDER BY created_at, rowid`).all(agent, now)
      .filter(t => approved(db, t)).find(t => !needsLock(t) || !held.some(w => contains(w, t.workspace) || contains(t.workspace, w)));
    if (!task) return null;
    if (needsLock(task)) db.prepare('INSERT INTO workspace_locks (host, workspace, task_id, acquired_at, lease_until) VALUES (?, ?, ?, ?, ?)').run(host, task.workspace, task.id, now, leaseUntil);
    const claimed = transition(db, task, 'working', { worker_host: host, worker_pid: null, lease_until: leaseUntil });
    addEvent(db, task.id, 'claimed', agent, { host });
    return { ...claimed, ...past(db, task.id) };
  });
}

/** Records the process doing the work. False means the claim is no longer valid and the caller must stop that process. */
export function attachWorker(db, { id, revision, pid, stamp = null, sessionId = null }) {
  return tx(db, () => {
    const { changes } = db.prepare("UPDATE tasks SET worker_pid = :pid, session_id = COALESCE(:sessionId, session_id) WHERE id = :id AND revision = :revision AND state = 'working'").run({ id, revision, pid, sessionId });
    if (changes) addEvent(db, id, 'started', taskById(db, id).target, { pid, stamp });
    return changes > 0;
  });
}

/** False once the task was canceled, or given to another run. */
export const isHeld = (db, { id, revision }) => Boolean(db.prepare("SELECT 1 FROM tasks WHERE id = ? AND revision = ? AND state = 'working'").get(id, revision));

/** The process ended and its result is being collected, so the reconciler must not take the task for abandoned. */
export const processEnded = (db, { id, revision }) => db.prepare("UPDATE tasks SET worker_pid = NULL WHERE id = ? AND revision = ? AND state = 'working'").run(id, revision);

/** Keeps a claim alive. False means it was canceled or replaced, so the caller must stop the process. */
export function renewLease(db, { id, revision, leaseMs = LEASE_MS }) {
  return tx(db, () => {
    const until = Date.now() + leaseMs;
    const { changes } = db.prepare("UPDATE tasks SET lease_until = ? WHERE id = ? AND revision = ? AND state = 'working'").run(until, id, revision);
    if (changes) db.prepare('UPDATE workspace_locks SET lease_until = ? WHERE task_id = ?').run(until, id);
    return changes > 0;
  });
}

function heldTask(db, { id, revision }) {
  const task = taskById(db, id);
  if (!task || task.state !== 'working' || task.revision !== revision) throw new MeshError('conflict', 'This run no longer owns the task');
  return task;
}

/**
 * The worker needs an answer. The folder lock is released, because nothing runs while the task waits.
 * kind: 'question' is asked by the agent, 'blocked' waits until something outside the task is cleared, 'approval' only the owner can give.
 */
export function pause(db, { id, revision, prompt, kind = 'question', sessionId = null }) {
  return tx(db, () => {
    const task = heldTask(db, { id, revision });
    unlock(db, id);
    const approval = kind === 'approval';
    addEvent(db, id, 'input_required', approval ? SYSTEM : task.target, { kind, prompt });
    announce(db, task, approval ? { sender: SYSTEM, to: OWNER, body: `Approval needed before ${task.target} starts. ${prompt}.` } : { body: prompt });
    return transition(db, task, 'input_required', { worker_pid: null, lease_until: null, session_id: sessionId ?? task.session_id });
  });
}

/** note: what to say in the thread when the full result is already there. */
export function finish(db, { id, revision, ok = true, summary = '', artifacts = null, note = summary, sessionId = null }) {
  return tx(db, () => {
    const task = heldTask(db, { id, revision });
    unlock(db, id);
    addEvent(db, id, ok ? 'completed' : 'failed', task.target, { summary });
    announce(db, task, { body: note.trim() || (ok ? 'Done.' : 'The task failed without a message.') });
    return transition(db, task, ok ? 'completed' : 'failed', { artifacts_json: artifacts && JSON.stringify(artifacts), worker_pid: null, lease_until: null, session_id: sessionId ?? task.session_id });
  });
}

/**
 * Answers a paused task. An approval needs an explicit decision and `proof`, the owner's passkey signature for exactly this task; text alone is never read as a yes.
 * proven: the owner has signed in with a passkey, which is enough for everything but an approval. Only the board passes it.
 */
export function respond(db, me, { id, expectedRevision, reply = '', decision, surface = null, proven = false, proof = null, origin = null }) {
  return tx(db, () => {
    const task = requireTask(db, me, id);
    if (task.state !== 'input_required' || task.revision !== expectedRevision) throw new MeshError('already_resolved', `This task was already answered; it is now ${task.state} at revision ${task.revision}`);
    const approval = latest(db, id, 'input_required').kind === 'approval';
    if (approval && me !== OWNER) throw new MeshError('forbidden', 'Only the owner can approve this task');
    if (!approval && ![OWNER, task.requester].includes(me)) throw new MeshError('forbidden', 'Only the owner or the requester can answer this task');
    if (approval && !['approve', 'decline'].includes(decision)) throw new MeshError('invalid', 'This task is waiting for approval: set decision to "approve" or "decline"');
    if (!approval && decision) throw new MeshError('invalid', 'This task asked a question, so it takes a reply and no decision');
    if (!approval && !reply.trim()) throw new MeshError('invalid', 'A reply is needed');
    const signed = decision === 'approve', verified = signed || proven;
    if (signed) {
      if (!hasPasskey(db)) throw new MeshError('passkey_needed', 'Add a passkey first. It is what proves that an approval comes from you');
      if (!proof) throw new MeshError('forbidden', 'An approval needs the passkey of the owner');
      markUsed(db, checkProof(db, proof, { challenge: challengeOf(approvalText(task, { ...approvalOf(db, task), reply, nonce: proof.nonce })), origin }));
    } else assertOwner(db, me, proven);

    if (signed) addEvent(db, id, 'approved', me, { ...(reply && { reply }), proof: { ...proof, revision: task.revision } }, surface);
    else if (approval) addEvent(db, id, 'declined', me, reply ? { reply } : null, surface);
    if (reply.trim()) addEvent(db, id, 'replied', me, { reply, ...(me === OWNER && verified && { proven: true }) }, surface);
    announce(db, task, { sender: me, trust: trustOf(me, verified), to: decision === 'decline' ? task.requester : null, body: [decision && `${decision === 'approve' ? 'Approved' : 'Declined'}.`, reply.trim()].filter(Boolean).join(' ') });
    transition(db, task, decision === 'decline' ? 'canceled' : 'submitted', { ttl_until: Date.now() + QUEUE_TTL_MS }); // The wait for a person does not use up the queue time.
    return getTask(db, me, id);
  });
}

/**
 * Cancels a task. When a process was running, its details stay on the row (and its folder stays locked) until reap() confirms
 * it is gone; `kill` tells the caller which process to stop, and the reconciler finishes the job if the caller cannot.
 */
export function cancel(db, me, { id, reason = '', surface = null, proven = false }) {
  assertOwner(db, me, proven);
  return tx(db, () => {
    const task = requireTask(db, me, id);
    if (![OWNER, task.requester, task.target].includes(me)) throw new MeshError('forbidden', 'Only the owner, the requester or the assigned agent can cancel this task');
    transition(db, task, 'canceled');
    addEvent(db, id, 'canceled', me, { reason }, surface);
    announce(db, task, { sender: me, trust: trustOf(me, proven), to: me === task.requester ? null : task.requester, body: `Canceled. ${reason}`.trim() });
    return { task: getTask(db, me, id), kill: task.worker_pid ? { host: task.worker_host, pid: task.worker_pid, stamp: latest(db, id, 'started')?.stamp ?? null } : null };
  });
}

/** Call once a stopped task's process is confirmed gone. */
export function reap(db, id) {
  tx(db, () => { db.prepare("UPDATE tasks SET worker_pid = NULL, lease_until = NULL WHERE id = ? AND state != 'working'").run(id); unlock(db, id); });
}

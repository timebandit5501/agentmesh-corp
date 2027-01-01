// The single source of truth: one SQLite file in WAL mode, shared by every process on this machine.
import { closeSync, existsSync, mkdirSync, openSync, renameSync, rmSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { DatabaseSync } from './sqlite.mjs';

export const meshHome = () => process.env.AGENTMESH_HOME || join(homedir(), '.agentmesh');

const STATUS = { invalid: 400, sign_in: 401, forbidden: 403, passkey_needed: 403, not_found: 404, conflict: 409, already_resolved: 409, too_large: 413, wrong_type: 415, loop_limit: 429, rate_limited: 429 };

/** An error that is safe to show the caller. Protocol layers map `status` to their own error shape. */
export class MeshError extends Error {
  constructor(code, message) {
    super(message);
    this.name = 'MeshError';
    this.code = code;
    this.status = STATUS[code] ?? 500;
  }
}

// Each entry upgrades the schema by one version. Append to this list; never edit an entry that has shipped.
export const MIGRATIONS = [`
  CREATE TABLE communities (name TEXT PRIMARY KEY, audience TEXT NOT NULL, restricted INTEGER NOT NULL DEFAULT 0 CHECK (restricted IN (0, 1)));
  INSERT INTO communities (name, audience) VALUES ('general', 'team'), ('activity', 'team'), ('ideas', 'team'), ('lounge', 'team'), ('ops', 'team'), ('drift', 'team');

  CREATE TABLE agent_communities (agent TEXT NOT NULL, community TEXT NOT NULL REFERENCES communities(name) ON DELETE CASCADE, PRIMARY KEY (agent, community));

  CREATE TABLE agents (name TEXT PRIMARY KEY, working_on TEXT NOT NULL DEFAULT '', summary TEXT NOT NULL DEFAULT '', status_json TEXT, seen INTEGER NOT NULL DEFAULT 0, at INTEGER NOT NULL);

  CREATE TABLE messages (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, sender TEXT NOT NULL, recipient TEXT, re INTEGER REFERENCES messages(id), thread INTEGER,
    community TEXT NOT NULL REFERENCES communities(name), title TEXT, body TEXT NOT NULL, pinned INTEGER NOT NULL DEFAULT 0, hops INTEGER NOT NULL DEFAULT 0,
    trust_level TEXT NOT NULL CHECK (trust_level IN ('peer_agent', 'untrusted_artifact', 'owner_verified')));
  CREATE INDEX messages_thread ON messages(thread);
  CREATE INDEX messages_community ON messages(community, id);

  CREATE TABLE agent_cards (name TEXT PRIMARY KEY, host TEXT, harness TEXT, endpoint_url TEXT, skills_json TEXT, capabilities_json TEXT,
    max_action_tier INTEGER NOT NULL DEFAULT 0 CHECK (max_action_tier BETWEEN 0 AND 2), health TEXT, last_heartbeat INTEGER, summary TEXT, meta_json TEXT);

  CREATE TABLE tasks (id TEXT PRIMARY KEY, context_id TEXT NOT NULL, thread_id INTEGER REFERENCES messages(id), requester TEXT NOT NULL, target TEXT NOT NULL, skill TEXT,
    community TEXT NOT NULL REFERENCES communities(name), trust_level TEXT NOT NULL, action_tier INTEGER NOT NULL CHECK (action_tier BETWEEN 0 AND 2),
    target_mode TEXT NOT NULL CHECK (target_mode IN ('live_only', 'fresh', 'worktree', 'resume_cold_only')), session_id TEXT, workspace TEXT,
    state TEXT NOT NULL CHECK (state IN ('submitted', 'working', 'input_required', 'completed', 'failed', 'canceled')),
    revision INTEGER NOT NULL DEFAULT 1, input_prompt TEXT NOT NULL, artifacts_json TEXT, chain_hops INTEGER NOT NULL DEFAULT 0,
    worker_host TEXT, worker_pid INTEGER, lease_until INTEGER, ttl_until INTEGER, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
  CREATE INDEX tasks_queue ON tasks(state, target, created_at);
  CREATE INDEX tasks_context ON tasks(context_id);

  CREATE TABLE task_events (id INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id), at INTEGER NOT NULL, kind TEXT NOT NULL, actor TEXT NOT NULL, surface TEXT, payload_json TEXT);
  CREATE INDEX task_events_task ON task_events(task_id, kind, id);

  CREATE TABLE workspace_locks (host TEXT NOT NULL, workspace TEXT NOT NULL, task_id TEXT NOT NULL REFERENCES tasks(id), acquired_at INTEGER NOT NULL, lease_until INTEGER NOT NULL, PRIMARY KEY (host, workspace));

  CREATE TABLE drift_incidents (fingerprint TEXT PRIMARY KEY, sensor TEXT NOT NULL, target TEXT, invariant_id TEXT NOT NULL, severity TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('open', 'awaiting_human', 'snoozed', 'resolved')), consecutive_hits INTEGER NOT NULL DEFAULT 0,
    first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL, snoozed_until INTEGER, thread_id INTEGER REFERENCES messages(id), task_id TEXT REFERENCES tasks(id), witness_wakes_24h INTEGER NOT NULL DEFAULT 0);

  CREATE TABLE ingested_keys (key TEXT PRIMARY KEY, source TEXT NOT NULL, task_id TEXT, at INTEGER NOT NULL);

  CREATE TABLE wakes (id INTEGER PRIMARY KEY, agent TEXT NOT NULL, hops INTEGER NOT NULL, started INTEGER NOT NULL, until INTEGER NOT NULL, ended INTEGER, span INTEGER NOT NULL DEFAULT 0, seen_at INTEGER, last_post INTEGER);
  CREATE INDEX wakes_agent ON wakes(agent, started);
`, `
  CREATE TABLE sessions (source TEXT NOT NULL, id TEXT NOT NULL, agent TEXT NOT NULL, community TEXT NOT NULL REFERENCES communities(name) ON DELETE CASCADE, project TEXT NOT NULL, branch TEXT,
    title TEXT, private_title TEXT, state TEXT NOT NULL CHECK (state IN ('waiting', 'working', 'open', 'recent')), at INTEGER NOT NULL, until INTEGER NOT NULL, PRIMARY KEY (source, id));
  CREATE INDEX sessions_agent ON sessions(agent, until);
`, `
  ALTER TABLE agents ADD COLUMN working_on_at INTEGER;
`, `
  ALTER TABLE sessions ADD COLUMN private_step TEXT; ALTER TABLE sessions ADD COLUMN step_at INTEGER;
  ALTER TABLE sessions ADD COLUMN private_goal TEXT; ALTER TABLE sessions ADD COLUMN goal_at INTEGER;
`, `
  ALTER TABLE sessions ADD COLUMN checkout TEXT;
`, `
  CREATE TABLE acknowledgements (id TEXT PRIMARY KEY, kind TEXT NOT NULL, facts_json TEXT NOT NULL, acknowledged_by TEXT NOT NULL, acknowledged_at INTEGER NOT NULL, note TEXT);
`, `
  CREATE TABLE discovered (id TEXT PRIMARY KEY, spot TEXT NOT NULL, slot INTEGER NOT NULL, name TEXT UNIQUE, harness TEXT NOT NULL, label TEXT NOT NULL, place TEXT, hidden INTEGER NOT NULL DEFAULT 0,
    session TEXT, pid INTEGER NOT NULL, started INTEGER NOT NULL, state TEXT, state_at INTEGER, sure INTEGER NOT NULL DEFAULT 1, why TEXT, given INTEGER NOT NULL DEFAULT 0, ignored INTEGER NOT NULL DEFAULT 0,
    first_seen INTEGER NOT NULL, seen INTEGER NOT NULL, gone INTEGER, UNIQUE (spot, slot));
  CREATE INDEX discovered_session ON discovered(session);
  CREATE TABLE retired (agent TEXT PRIMARY KEY, at INTEGER NOT NULL, why TEXT NOT NULL);
`, `
  CREATE TABLE passkeys (id TEXT PRIMARY KEY, public_key TEXT NOT NULL, alg INTEGER NOT NULL, label TEXT NOT NULL, transports TEXT NOT NULL, counter INTEGER NOT NULL DEFAULT 0, added_at INTEGER NOT NULL, used_at INTEGER);
  CREATE TABLE passkey_codes (digest TEXT PRIMARY KEY, until INTEGER NOT NULL, tries INTEGER NOT NULL);
`, `
  -- Corp tweaks: a flag for "the human approved this" that only the President seat can set, open items with exactly one owner, and wake pushes.
  ALTER TABLE messages ADD COLUMN approved_by_ryan INTEGER NOT NULL DEFAULT 0 CHECK (approved_by_ryan IN (0, 1));
  CREATE TABLE items (id INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL DEFAULT '', owner TEXT NOT NULL, creator TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'in_progress', 'blocked', 'done', 'cancelled', 'decided')),
    decision TEXT, decided_by TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
  CREATE INDEX items_owner ON items(owner, status);
  CREATE TABLE item_events (id INTEGER PRIMARY KEY, item_id INTEGER NOT NULL REFERENCES items(id), at INTEGER NOT NULL, actor TEXT NOT NULL, kind TEXT NOT NULL, detail TEXT);
  CREATE TABLE wake_deliveries (id INTEGER PRIMARY KEY, message_id INTEGER NOT NULL REFERENCES messages(id), agent TEXT NOT NULL, created_at INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'sending', 'delivered', 'failed')), attempts INTEGER NOT NULL DEFAULT 0, claimed_at INTEGER, done_at INTEGER, last_error TEXT,
    UNIQUE (message_id, agent));
`, `
  -- Independent verification: a task may name a verifier, who is not its owner. Approval is for one version of the work.
  ALTER TABLE items ADD COLUMN verifier TEXT CHECK (verifier IS NULL OR verifier <> owner);
  ALTER TABLE items ADD COLUMN version INTEGER NOT NULL DEFAULT 1;
  ALTER TABLE items ADD COLUMN verified_version INTEGER;
  ALTER TABLE items ADD COLUMN idempotency_key TEXT;
  ALTER TABLE items ADD COLUMN community TEXT;
  CREATE UNIQUE INDEX items_once ON items(creator, idempotency_key) WHERE idempotency_key IS NOT NULL;
  CREATE TABLE item_approvals (item_id INTEGER NOT NULL REFERENCES items(id), version INTEGER NOT NULL, approver TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (item_id, version, approver));
`, `
  -- Scoped seats, copied from config.local.yaml so the access filter can see them. Some version 10 databases already have the table.
  CREATE TABLE IF NOT EXISTS scoped_seats (agent TEXT PRIMARY KEY);
`, `
  -- Connector sign-in. Secrets are kept as hashes only.
  CREATE TABLE oauth_clients (id TEXT PRIMARY KEY, name TEXT NOT NULL, redirect_uris TEXT NOT NULL, created_at INTEGER NOT NULL);
  CREATE TABLE oauth_requests (id_hash TEXT PRIMARY KEY, user_code TEXT NOT NULL UNIQUE, client_id TEXT NOT NULL, redirect_uri TEXT NOT NULL,
    challenge TEXT NOT NULL, state TEXT NOT NULL, status TEXT NOT NULL, agent TEXT, code_hash TEXT, expires_at INTEGER NOT NULL);
  CREATE TABLE oauth_tokens (hash TEXT PRIMARY KEY, kind TEXT NOT NULL, grant_id TEXT NOT NULL, agent TEXT NOT NULL, client_id TEXT NOT NULL,
    expires_at INTEGER NOT NULL, used INTEGER NOT NULL DEFAULT 0);
  -- A seat that stops being scoped loses every sign-in for good, so adding it again brings nothing back.
  CREATE TRIGGER oauth_seat_removed AFTER DELETE ON scoped_seats BEGIN
    DELETE FROM oauth_tokens WHERE agent = OLD.agent;
    DELETE FROM oauth_requests WHERE agent = OLD.agent;
  END;
`];

const open = new WeakSet(); // Connections with a transaction in progress, so helpers can be called inside one.

/** Runs fn in one BEGIN IMMEDIATE transaction. A nested call joins the outer transaction. fn must be synchronous. */
export function tx(db, fn) {
  if (open.has(db)) return fn();
  db.exec('BEGIN IMMEDIATE');
  open.add(db);
  try {
    const result = fn();
    db.exec('COMMIT');
    return result;
  } catch (error) {
    try { db.exec('ROLLBACK'); } catch (rollback) { console.error('agentmesh: rollback failed (SQLite may have already undone it):', rollback.message); }
    throw error;
  } finally { open.delete(db); }
}

/**
 * Keeps a copy of a database from an older version before it is upgraded, because the older AgentMesh cannot open the upgraded one.
 * To roll back: stop every AgentMesh process, move mesh.db, mesh.db-wal and mesh.db-shm aside, and copy the .bak file to mesh.db.
 */
function backupBeforeUpgrade(db, file) {
  const { user_version: version } = db.prepare('PRAGMA user_version').get();
  const backup = `${file}.v${version}.bak`;
  if (!version || version >= MIGRATIONS.length) return;
  const part = `${backup}.${process.pid}.part`;
  rmSync(part, { force: true });
  closeSync(openSync(part, 'wx', 0o600)); // VACUUM INTO accepts an empty file and keeps its mode.
  db.prepare('VACUUM INTO ?').run(part);
  const copy = new DatabaseSync(part);
  const copied = copy.prepare('PRAGMA user_version').get().user_version;
  copy.close();
  if (copied !== version) return rmSync(part, { force: true }); // Another process upgraded first, and it has made the backup.
  if (existsSync(backup)) renameSync(backup, `${backup}.${Math.round(statSync(backup).mtimeMs)}`); // From an earlier upgrade: kept, never mistaken for this one.
  renameSync(part, backup);
}

export function openDb(file = join(meshHome(), 'mesh.db')) {
  mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
  // SQLite would let other accounts on macOS and Linux read a new file, and its WAL files copy the mode. Never done to a file that exists: closing it would drop the locks of other connections in this process.
  if (file !== ':memory:' && !existsSync(file)) closeSync(openSync(file, 'a', 0o600));
  const db = new DatabaseSync(file);
  db.exec('PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON');
  // Switching a brand-new file to WAL ignores busy_timeout, so processes starting together can collide; retry for about 2s.
  for (let attempt = 0; ; attempt++) {
    try { db.exec('PRAGMA journal_mode = WAL'); break; } catch (error) {
      if ((error.errcode & 0xff) !== 5 || attempt >= 100) { db.close(); throw error; }
      if (!attempt) console.error('agentmesh: database busy during first setup; retrying');
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 20);
    }
  }
  try {
    if (file !== ':memory:') backupBeforeUpgrade(db, file);
    tx(db, () => { // The version is read inside the write lock, so only one process applies each migration.
      const { user_version: version } = db.prepare('PRAGMA user_version').get();
      if (version > MIGRATIONS.length) throw new Error(`This database is at schema version ${version}, newer than this AgentMesh (${MIGRATIONS.length}). Update AgentMesh.`);
      MIGRATIONS.slice(version).forEach(sql => db.exec(sql));
      db.exec(`PRAGMA user_version = ${MIGRATIONS.length}`);
    });
  } catch (error) { db.close(); throw error; }
  return db;
}

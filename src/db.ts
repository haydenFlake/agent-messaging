import Database from "better-sqlite3";
import * as fs from "fs";
import * as path from "path";
import type {
  Agent,
  AgentInfo,
  Channel,
  ChannelInfo,
  Message,
  MessageType,
} from "./types.js";

const SYSTEM_AGENT_ID = "00000000-0000-0000-0000-000000000000";
const DIRECT_MSG_CHANNEL_KEY = "__direct__";

export function init(dbPath: string): Database.Database {
  const dir = path.dirname(dbPath);
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }

  const db = new Database(dbPath);

  db.pragma("journal_mode = WAL");
  db.pragma("busy_timeout = 5000");
  db.pragma("synchronous = NORMAL");
  db.pragma("foreign_keys = ON");
  db.pragma("wal_autocheckpoint = 1000");

  createSchema(db);
  ensureBroadcastChannel(db);

  return db;
}

export function close(db: Database.Database): void {
  try {
    db.pragma("wal_checkpoint(TRUNCATE)");
  } catch {
    // Best-effort checkpoint
  }
  db.close();
}

function createSchema(db: Database.Database): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS agents (
      id            TEXT PRIMARY KEY,
      name          TEXT NOT NULL,
      type          TEXT NOT NULL DEFAULT 'agent',
      capabilities  TEXT,
      status        TEXT NOT NULL DEFAULT 'active',
      metadata      TEXT,
      registered_at TEXT NOT NULL,
      last_seen     TEXT NOT NULL,
      pid           INTEGER
    );

    CREATE INDEX IF NOT EXISTS idx_agents_status ON agents(status);
    CREATE INDEX IF NOT EXISTS idx_agents_name ON agents(name);
    CREATE INDEX IF NOT EXISTS idx_agents_last_seen ON agents(last_seen);

    CREATE TABLE IF NOT EXISTS channels (
      id          TEXT PRIMARY KEY,
      name        TEXT NOT NULL UNIQUE,
      description TEXT,
      created_by  TEXT NOT NULL REFERENCES agents(id),
      created_at  TEXT NOT NULL,
      metadata    TEXT
    );

    CREATE INDEX IF NOT EXISTS idx_channels_name ON channels(name);

    CREATE TABLE IF NOT EXISTS messages (
      id              INTEGER PRIMARY KEY AUTOINCREMENT,
      sender_id       TEXT NOT NULL REFERENCES agents(id),
      channel_id      TEXT REFERENCES channels(id) ON DELETE CASCADE,
      recipient_id    TEXT REFERENCES agents(id),
      type            TEXT NOT NULL DEFAULT 'message',
      correlation_id  TEXT,
      content         TEXT NOT NULL,
      content_type    TEXT NOT NULL DEFAULT 'text/plain',
      metadata        TEXT,
      created_at      TEXT NOT NULL,
      expires_at      TEXT,
      CHECK (
        (channel_id IS NOT NULL AND recipient_id IS NULL) OR
        (channel_id IS NULL AND recipient_id IS NOT NULL)
      )
    );

    CREATE INDEX IF NOT EXISTS idx_messages_channel ON messages(channel_id, id);
    CREATE INDEX IF NOT EXISTS idx_messages_recipient ON messages(recipient_id, id);
    CREATE INDEX IF NOT EXISTS idx_messages_correlation ON messages(correlation_id);
    CREATE INDEX IF NOT EXISTS idx_messages_created_at ON messages(created_at);
    CREATE INDEX IF NOT EXISTS idx_messages_expires_at ON messages(expires_at);

    CREATE TABLE IF NOT EXISTS subscriptions (
      agent_id      TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
      channel_id    TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
      subscribed_at TEXT NOT NULL,
      PRIMARY KEY (agent_id, channel_id)
    );

    CREATE INDEX IF NOT EXISTS idx_subscriptions_channel ON subscriptions(channel_id);

    CREATE TABLE IF NOT EXISTS cursors (
      agent_id      TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
      channel_id    TEXT NOT NULL,
      last_read_id  INTEGER NOT NULL DEFAULT 0,
      updated_at    TEXT NOT NULL,
      PRIMARY KEY (agent_id, channel_id)
    );

    CREATE TABLE IF NOT EXISTS response_tracking (
      id              INTEGER PRIMARY KEY AUTOINCREMENT,
      request_msg_id  INTEGER NOT NULL REFERENCES messages(id),
      response_msg_id INTEGER REFERENCES messages(id),
      original_sender TEXT NOT NULL,
      original_recipient TEXT,
      response_type   TEXT NOT NULL DEFAULT 'pending',
      response_time_ms INTEGER DEFAULT 0,
      created_at      TEXT NOT NULL,
      resolved_at     TEXT
    );

    CREATE INDEX IF NOT EXISTS idx_response_tracking_request ON response_tracking(request_msg_id);
    CREATE INDEX IF NOT EXISTS idx_response_tracking_sender ON response_tracking(original_sender);
  `);
}

function ensureBroadcastChannel(db: Database.Database): void {
  // The broadcast channel's created_by references SYSTEM_AGENT_ID which doesn't
  // exist in agents. We disable FK checks for this single bootstrap insert.
  const existing = db
    .prepare("SELECT id FROM channels WHERE name = ?")
    .get("broadcast");
  if (!existing) {
    const now = new Date().toISOString();
    db.pragma("foreign_keys = OFF");
    db.prepare(
      `INSERT OR IGNORE INTO channels (id, name, description, created_by, created_at)
       VALUES (?, 'broadcast', 'All-agent broadcast channel', ?, ?)`,
    ).run("broadcast-channel", SYSTEM_AGENT_ID, now);
    db.pragma("foreign_keys = ON");
  }
}

// --- Safe JSON Parsing ---

function safeJsonParse<T>(value: unknown, fallback: T): T {
  if (value == null) return fallback;
  try {
    return JSON.parse(value as string) as T;
  } catch {
    return fallback;
  }
}

// --- Agent Operations ---

export function registerAgent(
  db: Database.Database,
  params: {
    name: string;
    type?: string;
    capabilities?: string[];
    metadata?: Record<string, unknown>;
  },
): { agent: Agent; reactivated: boolean } {
  const now = new Date().toISOString();

  return db.transaction(() => {
    // Check for existing agent with same name
    const existing = db
      .prepare(
        "SELECT * FROM agents WHERE name = ? ORDER BY registered_at DESC LIMIT 1",
      )
      .get(params.name) as Agent | undefined;

    if (existing) {
      // Reactivate: same UUID, preserve cursors and subscriptions
      db.prepare(
        "UPDATE agents SET status = 'active', last_seen = ?, pid = ? WHERE id = ?",
      ).run(now, process.pid, existing.id);

      const agent = db
        .prepare("SELECT * FROM agents WHERE id = ?")
        .get(existing.id) as Agent;
      return { agent: parseAgent(agent), reactivated: true };
    }

    // New agent — create fresh
    const id = crypto.randomUUID();
    db.prepare(
      `INSERT INTO agents (id, name, type, capabilities, status, metadata, registered_at, last_seen, pid)
       VALUES (?, ?, ?, ?, 'active', ?, ?, ?, ?)`,
    ).run(
      id,
      params.name,
      params.type ?? "agent",
      params.capabilities ? JSON.stringify(params.capabilities) : null,
      params.metadata ? JSON.stringify(params.metadata) : null,
      now,
      now,
      process.pid,
    );

    // Auto-subscribe to broadcast channel
    const broadcastChannel = db
      .prepare("SELECT id FROM channels WHERE name = 'broadcast'")
      .get() as { id: string } | undefined;
    if (broadcastChannel) {
      db.prepare(
        `INSERT OR IGNORE INTO subscriptions (agent_id, channel_id, subscribed_at)
         VALUES (?, ?, ?)`,
      ).run(id, broadcastChannel.id, now);

      // Initialize cursor for broadcast to current max message id
      const maxMsg = db
        .prepare(
          "SELECT COALESCE(MAX(id), 0) as max_id FROM messages WHERE channel_id = ?",
        )
        .get(broadcastChannel.id) as { max_id: number };
      upsertCursor(db, id, broadcastChannel.id, maxMsg.max_id);
    }

    // Initialize direct message cursor
    const maxDirect = db
      .prepare(
        "SELECT COALESCE(MAX(id), 0) as max_id FROM messages WHERE recipient_id = ?",
      )
      .get(id) as { max_id: number };
    upsertCursor(db, id, null, maxDirect.max_id);

    const agent = db
      .prepare("SELECT * FROM agents WHERE id = ?")
      .get(id) as Agent;
    return { agent: parseAgent(agent), reactivated: false };
  })();
}

export function deregisterAgent(
  db: Database.Database,
  agentId: string,
): void {
  db.transaction(() => {
    db.prepare("UPDATE agents SET status = 'terminated' WHERE id = ?").run(
      agentId,
    );
    db.prepare("DELETE FROM subscriptions WHERE agent_id = ?").run(agentId);
    db.prepare("DELETE FROM cursors WHERE agent_id = ?").run(agentId);
  })();
}

export function updateHeartbeat(
  db: Database.Database,
  agentId: string,
): void {
  const now = new Date().toISOString();
  db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?").run(now, agentId);
}

export function listAgents(
  db: Database.Database,
  callerAgentId: string,
  statusFilter: string = "active",
  capability?: string,
): AgentInfo[] {
  let query = "SELECT * FROM agents WHERE 1=1";
  const params: unknown[] = [];

  if (statusFilter !== "all") {
    query += " AND status = ?";
    params.push(statusFilter);
  }

  if (capability) {
    query +=
      " AND EXISTS (SELECT 1 FROM json_each(capabilities) WHERE json_each.value = ?)";
    params.push(capability);
  }

  const rows = db.prepare(query).all(...params) as Agent[];

  return rows.map((row) => ({
    ...parseAgent(row),
    is_self: row.id === callerAgentId,
  }));
}

export function reapStaleAgents(
  db: Database.Database,
  timeoutSeconds: number,
): number {
  const cutoff = new Date(Date.now() - timeoutSeconds * 1000).toISOString();
  const result = db
    .prepare(
      "UPDATE agents SET status = 'inactive' WHERE status = 'active' AND last_seen < ?",
    )
    .run(cutoff);
  return result.changes;
}

export function getAgentById(
  db: Database.Database,
  agentId: string,
): Agent | null {
  const row = db.prepare("SELECT * FROM agents WHERE id = ?").get(agentId) as
    | Agent
    | undefined;
  return row ? parseAgent(row) : null;
}

export function getAgentByName(
  db: Database.Database,
  name: string,
): Agent | null {
  const row = db
    .prepare("SELECT * FROM agents WHERE name = ? AND status = 'active'")
    .get(name) as Agent | undefined;
  return row ? parseAgent(row) : null;
}

// --- Channel Operations ---

export function createChannel(
  db: Database.Database,
  agentId: string,
  params: {
    name: string;
    description?: string;
    metadata?: Record<string, unknown>;
  },
): { channel: Channel; created: boolean } {
  const id = crypto.randomUUID();
  const now = new Date().toISOString();

  const result = db.transaction(() => {
    // Check inside transaction to prevent TOCTOU race in multi-process scenarios
    const existing = getChannelByName(db, params.name);
    if (existing) {
      // Idempotent: ensure the caller is subscribed
      subscribe(db, agentId, existing.id);
      return { channel: existing, created: false };
    }

    db.prepare(
      `INSERT INTO channels (id, name, description, created_by, created_at, metadata)
       VALUES (?, ?, ?, ?, ?, ?)`,
    ).run(
      id,
      params.name,
      params.description ?? null,
      agentId,
      now,
      params.metadata ? JSON.stringify(params.metadata) : null,
    );

    subscribe(db, agentId, id);

    const channel = db
      .prepare("SELECT * FROM channels WHERE id = ?")
      .get(id) as Channel;
    return { channel, created: true };
  })();

  return { channel: parseChannel(result.channel), created: result.created };
}

export function getChannelByName(
  db: Database.Database,
  name: string,
): Channel | null {
  const row = db
    .prepare("SELECT * FROM channels WHERE name = ?")
    .get(name) as Channel | undefined;
  return row ? parseChannel(row) : null;
}

export function listChannels(
  db: Database.Database,
  agentId: string,
): ChannelInfo[] {
  const rows = db
    .prepare(
      `SELECT
        c.id, c.name, c.description,
        (SELECT COUNT(*) FROM subscriptions s WHERE s.channel_id = c.id) as subscriber_count,
        EXISTS(SELECT 1 FROM subscriptions s WHERE s.channel_id = c.id AND s.agent_id = ?) as is_subscribed,
        (SELECT COUNT(*) FROM messages m WHERE m.channel_id = c.id AND m.id >
          COALESCE((SELECT cur.last_read_id FROM cursors cur WHERE cur.agent_id = ? AND cur.channel_id = c.id), 0)
        ) as unread_count
      FROM channels c
      ORDER BY c.name`,
    )
    .all(agentId, agentId) as Array<{
    id: string;
    name: string;
    description: string | null;
    subscriber_count: number;
    is_subscribed: number;
    unread_count: number;
  }>;

  return rows.map((r) => ({
    id: r.id,
    name: r.name,
    description: r.description,
    subscriber_count: r.subscriber_count,
    is_subscribed: r.is_subscribed === 1,
    unread_count: r.unread_count,
  }));
}

// --- Subscription Operations ---

export function subscribe(
  db: Database.Database,
  agentId: string,
  channelId: string,
): void {
  const now = new Date().toISOString();
  const result = db.prepare(
    `INSERT OR IGNORE INTO subscriptions (agent_id, channel_id, subscribed_at)
     VALUES (?, ?, ?)`,
  ).run(agentId, channelId, now);

  // Only initialize cursor for NEW subscriptions to avoid skipping unread messages
  if (result.changes > 0) {
    const maxMsg = db
      .prepare(
        "SELECT COALESCE(MAX(id), 0) as max_id FROM messages WHERE channel_id = ?",
      )
      .get(channelId) as { max_id: number };
    upsertCursor(db, agentId, channelId, maxMsg.max_id);
  }
}

export function unsubscribe(
  db: Database.Database,
  agentId: string,
  channelId: string,
): void {
  db.prepare(
    "DELETE FROM subscriptions WHERE agent_id = ? AND channel_id = ?",
  ).run(agentId, channelId);
  db.prepare(
    "DELETE FROM cursors WHERE agent_id = ? AND channel_id = ?",
  ).run(agentId, channelId);
}

// --- Message Operations ---

export function sendMessage(
  db: Database.Database,
  params: {
    senderId: string;
    channelId?: string;
    recipientId?: string;
    content: string;
    contentType?: string;
    type?: MessageType;
    correlationId?: string;
    metadata?: Record<string, unknown>;
    ttlSeconds?: number;
  },
): { messageId: number; subscriberCount: number } {
  const now = new Date().toISOString();
  const expiresAt = params.ttlSeconds
    ? new Date(Date.now() + params.ttlSeconds * 1000).toISOString()
    : null;

  const result = db
    .prepare(
      `INSERT INTO messages (sender_id, channel_id, recipient_id, type, correlation_id, content, content_type, metadata, created_at, expires_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    )
    .run(
      params.senderId,
      params.channelId ?? null,
      params.recipientId ?? null,
      params.type ?? "message",
      params.correlationId ?? null,
      params.content,
      params.contentType ?? "text/plain",
      params.metadata ? JSON.stringify(params.metadata) : null,
      now,
      expiresAt,
    );

  const messageId = result.lastInsertRowid as number;

  // Auto-track request/response patterns
  if (params.type === "request") {
    db.prepare(
      `INSERT INTO response_tracking (request_msg_id, original_sender, original_recipient, response_type, created_at)
       VALUES (?, ?, ?, 'pending', ?)`,
    ).run(messageId, params.senderId, params.recipientId ?? null, now);
  } else if (params.type === "response" && params.correlationId) {
    // Find the original request by correlation_id and resolve tracking
    const originalMsg = db
      .prepare(
        "SELECT id, created_at FROM messages WHERE correlation_id = ? AND type = 'request' ORDER BY id ASC LIMIT 1",
      )
      .get(params.correlationId) as
      | { id: number; created_at: string }
      | undefined;
    if (originalMsg) {
      const responseTimeMs =
        new Date(now).getTime() - new Date(originalMsg.created_at).getTime();
      db.prepare(
        `UPDATE response_tracking
         SET response_msg_id = ?, response_type = 'direct_reply', response_time_ms = ?, resolved_at = ?
         WHERE request_msg_id = ? AND response_type = 'pending'`,
      ).run(messageId, responseTimeMs, now, originalMsg.id);
    }
  }

  let subscriberCount = 0;
  if (params.channelId) {
    const countRow = db
      .prepare(
        "SELECT COUNT(*) as count FROM subscriptions WHERE channel_id = ?",
      )
      .get(params.channelId) as { count: number };
    subscriberCount = countRow.count;
  }

  return {
    messageId,
    subscriberCount,
  };
}

/**
 * Read messages for a single channel or direct messages. Read-only — does NOT advance cursors.
 */
export function peekMessages(
  db: Database.Database,
  agentId: string,
  channelId: string | null,
  limit: number,
  typeFilter?: MessageType,
  correlationId?: string,
): { messages: Message[]; cursor: number; hasMore: boolean } {
  const currentCursor = getCursor(db, agentId, channelId);

  const now = new Date().toISOString();
  let query = `
    SELECT
      m.id, m.sender_id, a.name as sender_name,
      m.channel_id, c.name as channel_name,
      m.recipient_id, m.type, m.correlation_id,
      m.content, m.content_type, m.metadata, m.created_at, m.expires_at
    FROM messages m
    LEFT JOIN agents a ON m.sender_id = a.id
    LEFT JOIN channels c ON m.channel_id = c.id
    WHERE m.id > ? AND (m.expires_at IS NULL OR m.expires_at > ?)`;
  const params: unknown[] = [currentCursor, now];

  if (channelId) {
    query += " AND m.channel_id = ?";
    params.push(channelId);
  } else {
    query += " AND m.recipient_id = ?";
    params.push(agentId);
  }

  if (typeFilter) {
    query += " AND m.type = ?";
    params.push(typeFilter);
  }

  if (correlationId) {
    query += " AND m.correlation_id = ?";
    params.push(correlationId);
  }

  // Fetch limit+1 to detect has_more
  query += " ORDER BY m.id ASC LIMIT ?";
  params.push(limit + 1);

  const rows = db.prepare(query).all(...params) as Message[];
  const hasMore = rows.length > limit;
  const messages = hasMore ? rows.slice(0, limit) : rows;
  const parsedMessages = messages.map(parseMessage);

  return {
    messages: parsedMessages,
    cursor:
      parsedMessages.length > 0
        ? parsedMessages[parsedMessages.length - 1].id
        : currentCursor,
    hasMore,
  };
}

/**
 * Read messages and advance the cursor. Used for single-channel reads where
 * the caller consumes all returned messages.
 */
export function getMessages(
  db: Database.Database,
  agentId: string,
  channelId: string | null,
  limit: number,
  typeFilter?: MessageType,
  correlationId?: string,
): { messages: Message[]; cursor: number; hasMore: boolean } {
  const result = peekMessages(
    db,
    agentId,
    channelId,
    limit,
    typeFilter,
    correlationId,
  );

  // Advance cursor to the last returned message
  if (result.messages.length > 0) {
    const newCursor = result.messages[result.messages.length - 1].id;
    upsertCursor(db, agentId, channelId, newCursor);
  }

  return result;
}

/**
 * Read messages across all subscribed channels + direct messages in a single pass.
 * Uses a UNION ALL query to avoid N+1. Only advances cursors for messages actually returned.
 */
export function getMessagesAcrossSubscriptions(
  db: Database.Database,
  agentId: string,
  limit: number,
  typeFilter?: MessageType,
  correlationId?: string,
): { messages: Message[]; hasMore: boolean } {
  // Get all subscribed channels with their cursors
  const subs = db
    .prepare(
      `SELECT s.channel_id, COALESCE(cur.last_read_id, 0) as cursor_pos
       FROM subscriptions s
       LEFT JOIN cursors cur ON cur.agent_id = s.agent_id AND cur.channel_id = s.channel_id
       WHERE s.agent_id = ?`,
    )
    .all(agentId) as Array<{ channel_id: string; cursor_pos: number }>;

  // Get direct message cursor
  const directCursor = getCursor(db, agentId, null);

  if (subs.length === 0) {
    // No subscriptions, just check direct messages
    return getMessages(db, agentId, null, limit, typeFilter, correlationId);
  }

  // Build a single UNION ALL query across all channels + DMs
  const now = new Date().toISOString();
  const unionParts: string[] = [];
  const allParams: unknown[] = [];

  for (const sub of subs) {
    let part =
      "SELECT m.id, m.sender_id, a.name as sender_name, m.channel_id, c.name as channel_name, m.recipient_id, m.type, m.correlation_id, m.content, m.content_type, m.metadata, m.created_at, m.expires_at FROM messages m LEFT JOIN agents a ON m.sender_id = a.id LEFT JOIN channels c ON m.channel_id = c.id WHERE m.channel_id = ? AND m.id > ? AND (m.expires_at IS NULL OR m.expires_at > ?)";
    allParams.push(sub.channel_id, sub.cursor_pos, now);

    if (typeFilter) {
      part += " AND m.type = ?";
      allParams.push(typeFilter);
    }
    if (correlationId) {
      part += " AND m.correlation_id = ?";
      allParams.push(correlationId);
    }

    unionParts.push(part);
  }

  // Direct messages part
  let dmPart =
    "SELECT m.id, m.sender_id, a.name as sender_name, m.channel_id, c.name as channel_name, m.recipient_id, m.type, m.correlation_id, m.content, m.content_type, m.metadata, m.created_at, m.expires_at FROM messages m LEFT JOIN agents a ON m.sender_id = a.id LEFT JOIN channels c ON m.channel_id = c.id WHERE m.recipient_id = ? AND m.id > ? AND (m.expires_at IS NULL OR m.expires_at > ?)";
  allParams.push(agentId, directCursor, now);

  if (typeFilter) {
    dmPart += " AND m.type = ?";
    allParams.push(typeFilter);
  }
  if (correlationId) {
    dmPart += " AND m.correlation_id = ?";
    allParams.push(correlationId);
  }

  unionParts.push(dmPart);

  const fullQuery = `SELECT * FROM (${unionParts.join(" UNION ALL ")}) ORDER BY id ASC LIMIT ?`;
  allParams.push(limit + 1);

  const rows = db.prepare(fullQuery).all(...allParams) as Message[];
  const hasMore = rows.length > limit;
  const messages = hasMore ? rows.slice(0, limit) : rows;
  const parsedMessages = messages.map(parseMessage);

  // Now advance cursors ONLY for messages actually returned
  if (parsedMessages.length > 0) {
    const cursorUpdates = new Map<string, number>(); // channelKey -> maxMessageId

    for (const msg of parsedMessages) {
      if (msg.channel_id) {
        const existing = cursorUpdates.get(msg.channel_id) ?? 0;
        if (msg.id > existing) cursorUpdates.set(msg.channel_id, msg.id);
      } else if (msg.recipient_id === agentId) {
        const existing = cursorUpdates.get(DIRECT_MSG_CHANNEL_KEY) ?? 0;
        if (msg.id > existing)
          cursorUpdates.set(DIRECT_MSG_CHANNEL_KEY, msg.id);
      }
    }

    db.transaction(() => {
      for (const [key, maxId] of cursorUpdates) {
        const channelId = key === DIRECT_MSG_CHANNEL_KEY ? null : key;
        upsertCursor(db, agentId, channelId, maxId);
      }
    })();
  }

  return { messages: parsedMessages, hasMore };
}

// --- Cursor Operations ---

function getCursor(
  db: Database.Database,
  agentId: string,
  channelId: string | null,
): number {
  const key = channelId ?? DIRECT_MSG_CHANNEL_KEY;
  const row = db
    .prepare(
      "SELECT last_read_id FROM cursors WHERE agent_id = ? AND channel_id = ?",
    )
    .get(agentId, key) as { last_read_id: number } | undefined;
  return row?.last_read_id ?? 0;
}

function upsertCursor(
  db: Database.Database,
  agentId: string,
  channelId: string | null,
  messageId: number,
): void {
  const key = channelId ?? DIRECT_MSG_CHANNEL_KEY;
  const now = new Date().toISOString();
  db.prepare(
    `INSERT INTO cursors (agent_id, channel_id, last_read_id, updated_at)
     VALUES (?, ?, ?, ?)
     ON CONFLICT (agent_id, channel_id)
     DO UPDATE SET
       last_read_id = MAX(cursors.last_read_id, excluded.last_read_id),
       updated_at = excluded.updated_at`,
  ).run(agentId, key, messageId, now);
}

// --- Cleanup ---

export function cleanupExpiredMessages(db: Database.Database): number {
  const now = new Date().toISOString();
  const result = db
    .prepare(
      "DELETE FROM messages WHERE expires_at IS NOT NULL AND expires_at < ?",
    )
    .run(now);
  return result.changes;
}

export function cleanupOldMessages(
  db: Database.Database,
  retentionHours: number,
): number {
  const cutoff = new Date(
    Date.now() - retentionHours * 3600 * 1000,
  ).toISOString();
  const result = db
    .prepare(
      `DELETE FROM messages
       WHERE created_at < ?
       AND (
         -- Channel messages: all subscribers' cursors have passed this message
         (channel_id IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM subscriptions s
           LEFT JOIN cursors c ON c.agent_id = s.agent_id AND c.channel_id = s.channel_id
           WHERE s.channel_id = messages.channel_id
           AND COALESCE(c.last_read_id, 0) < messages.id
         ))
         OR
         -- Direct messages: recipient's cursor has passed this message
         (recipient_id IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM cursors c
           WHERE c.agent_id = messages.recipient_id
           AND c.channel_id = '__direct__'
           AND c.last_read_id < messages.id
         ) AND EXISTS (
           SELECT 1 FROM agents WHERE id = messages.recipient_id AND status = 'active'
         ))
         OR
         -- Messages to deregistered/terminated agents — still clean up
         (recipient_id IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM agents WHERE id = messages.recipient_id AND status = 'active'
         ))
       )`,
    )
    .run(cutoff);
  return result.changes;
}

// --- Analytics ---

export function getResponseMetrics(
  db: Database.Database,
  targetAgent?: string,
  sinceHours?: number,
): {
  total_tracked: number;
  total_responded: number;
  pending_count: number;
  avg_response_time_ms: number;
  success_rate: number;
} {
  const cutoff = sinceHours
    ? new Date(Date.now() - sinceHours * 3600 * 1000).toISOString()
    : null;

  let query = "SELECT * FROM response_tracking WHERE 1=1";
  const params: unknown[] = [];

  if (targetAgent) {
    query += " AND (original_sender = ? OR original_recipient = ?)";
    params.push(targetAgent, targetAgent);
  }

  if (cutoff) {
    query += " AND created_at > ?";
    params.push(cutoff);
  }

  const rows = db.prepare(query).all(...params) as Array<{
    response_type: string;
    response_time_ms: number;
  }>;

  const totalTracked = rows.length;
  const responded = rows.filter((r) => r.response_type === "direct_reply");
  const pending = rows.filter((r) => r.response_type === "pending");
  const avgTime =
    responded.length > 0
      ? Math.round(
          responded.reduce((sum, r) => sum + r.response_time_ms, 0) /
            responded.length,
        )
      : 0;

  return {
    total_tracked: totalTracked,
    total_responded: responded.length,
    pending_count: pending.length,
    avg_response_time_ms: avgTime,
    success_rate:
      totalTracked > 0
        ? Math.round((responded.length / totalTracked) * 100) / 100
        : 0,
  };
}

export function getMessageStats(
  db: Database.Database,
  hours: number = 24,
): {
  agents: Array<{
    agent_id: string;
    agent_name: string;
    sent: number;
    received: number;
  }>;
  by_type: Record<string, number>;
  total: number;
} {
  const cutoff = new Date(Date.now() - hours * 3600 * 1000).toISOString();

  // Per-agent sent counts
  const sentRows = db
    .prepare(
      `SELECT a.id as agent_id, a.name as agent_name, COUNT(*) as count
       FROM messages m JOIN agents a ON m.sender_id = a.id
       WHERE m.created_at > ?
       GROUP BY a.id, a.name`,
    )
    .all(cutoff) as Array<{
    agent_id: string;
    agent_name: string;
    count: number;
  }>;

  // Per-agent received counts (direct messages)
  const receivedRows = db
    .prepare(
      `SELECT a.id as agent_id, a.name as agent_name, COUNT(*) as count
       FROM messages m JOIN agents a ON m.recipient_id = a.id
       WHERE m.created_at > ? AND m.recipient_id IS NOT NULL
       GROUP BY a.id, a.name`,
    )
    .all(cutoff) as Array<{
    agent_id: string;
    agent_name: string;
    count: number;
  }>;

  // By type
  const typeRows = db
    .prepare(
      `SELECT type, COUNT(*) as count FROM messages WHERE created_at > ? GROUP BY type`,
    )
    .all(cutoff) as Array<{ type: string; count: number }>;

  // Total
  const totalRow = db
    .prepare("SELECT COUNT(*) as count FROM messages WHERE created_at > ?")
    .get(cutoff) as { count: number };

  // Merge sent/received per agent
  const agentMap = new Map<
    string,
    { agent_id: string; agent_name: string; sent: number; received: number }
  >();
  for (const row of sentRows) {
    agentMap.set(row.agent_id, {
      agent_id: row.agent_id,
      agent_name: row.agent_name,
      sent: row.count,
      received: 0,
    });
  }
  for (const row of receivedRows) {
    const existing = agentMap.get(row.agent_id);
    if (existing) {
      existing.received = row.count;
    } else {
      agentMap.set(row.agent_id, {
        agent_id: row.agent_id,
        agent_name: row.agent_name,
        sent: 0,
        received: row.count,
      });
    }
  }

  const byType: Record<string, number> = {};
  for (const row of typeRows) {
    byType[row.type] = row.count;
  }

  return {
    agents: Array.from(agentMap.values()),
    by_type: byType,
    total: totalRow.count,
  };
}

// --- Parsing Helpers ---

function parseAgent(row: Agent): Agent {
  return {
    ...row,
    capabilities: safeJsonParse<string[]>(row.capabilities, []),
    metadata: safeJsonParse<Record<string, unknown> | null>(
      row.metadata,
      null,
    ),
  };
}

function parseChannel(row: Channel): Channel {
  return {
    ...row,
    metadata: safeJsonParse<Record<string, unknown> | null>(
      row.metadata,
      null,
    ),
  };
}

function parseMessage(row: Message): Message {
  return {
    ...row,
    metadata: safeJsonParse<Record<string, unknown> | null>(
      row.metadata,
      null,
    ),
  };
}

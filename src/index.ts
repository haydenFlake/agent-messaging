#!/usr/bin/env node

import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";
import * as path from "path";
import * as os from "os";
import * as db from "./db.js";

// --- CLI Argument Parsing ---
const args = process.argv.slice(2);
const dbPathIndex = args.indexOf("--db-path");
const dbPath =
  dbPathIndex !== -1
    ? args[dbPathIndex + 1]
    : path.join(os.homedir(), ".claude", "agent-messaging", "messages.db");

// --- Initialize Database ---
const database = db.init(dbPath);

// --- Constants ---
const HEARTBEAT_TIMEOUT_SECONDS = 60;
const MESSAGE_RETENTION_HOURS = 24;
const CLEANUP_PROBABILITY = 0.02;

// --- Helpers ---

function withHeartbeat(agentId: string): void {
  db.updateHeartbeat(database, agentId);
  if (Math.random() < CLEANUP_PROBABILITY) {
    db.reapStaleAgents(database, HEARTBEAT_TIMEOUT_SECONDS);
    db.cleanupExpiredMessages(database);
    db.cleanupOldMessages(database, MESSAGE_RETENTION_HOURS);
  }
}

function textResult(data: unknown) {
  return {
    content: [{ type: "text" as const, text: JSON.stringify(data, null, 2) }],
  };
}

function errorResult(message: string) {
  return {
    content: [{ type: "text" as const, text: JSON.stringify({ error: message }) }],
    isError: true,
  };
}

function validateAgent(agentId: string): boolean {
  const agent = db.getAgentById(database, agentId);
  return agent !== null && agent.status === "active";
}

// --- MCP Server ---
const server = new McpServer({
  name: "agent-messaging",
  version: "1.0.0",
});

// ==========================================
// Tool 1: register_agent
// ==========================================
server.tool(
  "register_agent",
  "Register this agent in the messaging system. Call this FIRST before using any other messaging tools. Returns an agent_id you must include in all subsequent calls.",
  {
    name: z
      .string()
      .describe(
        'Human-readable agent name, e.g. "code-reviewer" or "test-runner"',
      ),
    type: z
      .enum(["orchestrator", "agent", "specialist"])
      .default("agent")
      .describe(
        "Role type: orchestrator coordinates others, specialist has narrow focus",
      ),
    capabilities: z
      .array(z.string())
      .optional()
      .describe(
        'List of capabilities, e.g. ["code-review", "testing", "documentation"]',
      ),
    metadata: z
      .record(z.unknown())
      .optional()
      .describe("Arbitrary metadata about this agent"),
  },
  async ({ name, type, capabilities, metadata }) => {
    try {
      const agent = db.registerAgent(database, {
        name,
        type,
        capabilities,
        metadata,
      });
      return textResult({
        agent_id: agent.id,
        name: agent.name,
        type: agent.type,
        status: agent.status,
        subscriptions: ["broadcast"],
        message:
          "Agent registered successfully. Use this agent_id in all subsequent tool calls.",
      });
    } catch (e) {
      return errorResult(`Failed to register agent: ${e}`);
    }
  },
);

// ==========================================
// Tool 2: deregister_agent
// ==========================================
server.tool(
  "deregister_agent",
  "Mark this agent as terminated and clean up subscriptions/cursors. Call this when your work is complete.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
  },
  async ({ agent_id }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }
    try {
      db.deregisterAgent(database, agent_id);
      return textResult({
        agent_id,
        status: "terminated",
        message: "Agent deregistered successfully.",
      });
    } catch (e) {
      return errorResult(`Failed to deregister: ${e}`);
    }
  },
);

// ==========================================
// Tool 3: send_message
// ==========================================
server.tool(
  "send_message",
  'Send a message to a channel (pub/sub) or directly to another agent. Provide exactly one of "channel" or "to". For request/response patterns, set type to "request" and use correlation_id.',
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
    channel: z.string().optional().describe("Channel name to send to"),
    to: z
      .string()
      .optional()
      .describe("Recipient agent name or ID for direct message"),
    content: z
      .string()
      .describe("Message content (plain text or JSON string)"),
    content_type: z
      .enum(["text/plain", "application/json"])
      .default("text/plain")
      .describe("Content MIME type"),
    type: z
      .enum(["message", "request", "response", "event"])
      .default("message")
      .describe("Message type"),
    correlation_id: z
      .string()
      .optional()
      .describe(
        "For request/response patterns: links a response to its request",
      ),
    metadata: z.record(z.unknown()).optional().describe("Arbitrary metadata"),
    ttl_seconds: z
      .number()
      .optional()
      .describe(
        "Time-to-live in seconds. Message auto-deletes after this period.",
      ),
  },
  async ({
    agent_id,
    channel,
    to,
    content,
    content_type,
    type,
    correlation_id,
    metadata,
    ttl_seconds,
  }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    // Validate: exactly one of channel or to
    if ((!channel && !to) || (channel && to)) {
      return errorResult(
        'Provide exactly one of "channel" or "to", not both and not neither.',
      );
    }

    withHeartbeat(agent_id);

    try {
      let channelId: string | undefined;
      let recipientId: string | undefined;

      if (channel) {
        const ch = db.getChannelByName(database, channel);
        if (!ch) {
          return errorResult(
            `Channel "${channel}" does not exist. Create it first with create_channel.`,
          );
        }
        channelId = ch.id;
      }

      if (to) {
        // Try to resolve as agent ID first, then by name
        let recipient = db.getAgentById(database, to);
        if (!recipient || recipient.status !== "active") {
          recipient = db.getAgentByName(database, to);
        }
        if (!recipient || recipient.status !== "active") {
          return errorResult(
            `Recipient agent "${to}" not found or not active. Use list_agents to see active agents.`,
          );
        }
        recipientId = recipient.id;
      }

      // Auto-generate correlation_id for requests if not provided
      const resolvedCorrelationId =
        type === "request" && !correlation_id
          ? crypto.randomUUID()
          : correlation_id;

      const result = db.sendMessage(database, {
        senderId: agent_id,
        channelId,
        recipientId,
        content,
        contentType: content_type,
        type,
        correlationId: resolvedCorrelationId,
        metadata,
        ttlSeconds: ttl_seconds,
      });

      return textResult({
        message_id: result.messageId,
        channel: channel ?? undefined,
        to: to ?? undefined,
        type,
        correlation_id: resolvedCorrelationId ?? undefined,
        delivered_to_subscribers: channel ? result.subscriberCount : 1,
        timestamp: new Date().toISOString(),
      });
    } catch (e) {
      return errorResult(`Failed to send message: ${e}`);
    }
  },
);

// ==========================================
// Tool 4: check_messages
// ==========================================
server.tool(
  "check_messages",
  "Check for new messages since your last read position. Returns immediately with any available messages. Omit channel to check ALL subscribed channels and direct messages at once.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
    channel: z
      .string()
      .optional()
      .describe(
        "Check a specific channel. Omit to check all subscribed channels and direct messages.",
      ),
    limit: z
      .number()
      .min(1)
      .max(100)
      .default(50)
      .describe("Maximum messages to return"),
    type_filter: z
      .enum(["message", "request", "response", "event"])
      .optional()
      .describe("Only return messages of this type"),
    correlation_id: z
      .string()
      .optional()
      .describe(
        "Only return messages with this correlation_id (for awaiting responses)",
      ),
  },
  async ({ agent_id, channel, limit, type_filter, correlation_id }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    withHeartbeat(agent_id);

    try {
      if (channel) {
        const ch = db.getChannelByName(database, channel);
        if (!ch) {
          return errorResult(`Channel "${channel}" does not exist.`);
        }
        const result = db.getMessages(
          database,
          agent_id,
          ch.id,
          limit,
          type_filter as
            | "message"
            | "request"
            | "response"
            | "event"
            | undefined,
          correlation_id,
        );
        return textResult({
          messages: result.messages,
          count: result.messages.length,
          has_more: result.hasMore,
          cursor: result.cursor,
        });
      } else {
        // Check all subscribed channels + direct messages
        const result = db.getMessagesAcrossSubscriptions(
          database,
          agent_id,
          limit,
          type_filter as
            | "message"
            | "request"
            | "response"
            | "event"
            | undefined,
          correlation_id,
        );
        return textResult({
          messages: result.messages,
          count: result.messages.length,
          has_more: result.hasMore,
        });
      }
    } catch (e) {
      return errorResult(`Failed to check messages: ${e}`);
    }
  },
);

// ==========================================
// Tool 5: wait_for_message
// ==========================================
server.tool(
  "wait_for_message",
  "Block until a new message arrives or timeout expires. Internally polls SQLite at a configurable interval. More efficient than repeated check_messages calls. Omit channel to wait on all subscribed channels and direct messages.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
    channel: z
      .string()
      .optional()
      .describe(
        "Wait on a specific channel. Omit to wait on all subscribed channels and direct messages.",
      ),
    timeout_ms: z
      .number()
      .min(100)
      .max(30000)
      .default(5000)
      .describe("Maximum time to wait in milliseconds (100-30000)"),
    poll_interval_ms: z
      .number()
      .min(100)
      .max(2000)
      .default(200)
      .describe("How often to check internally (100-2000ms)"),
    type_filter: z
      .enum(["message", "request", "response", "event"])
      .optional()
      .describe("Only wait for messages of this type"),
    correlation_id: z
      .string()
      .optional()
      .describe("Wait for a specific response by correlation_id"),
  },
  async ({
    agent_id,
    channel,
    timeout_ms,
    poll_interval_ms,
    type_filter,
    correlation_id,
  }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    const startTime = Date.now();
    const resolvedTypeFilter = type_filter as
      | "message"
      | "request"
      | "response"
      | "event"
      | undefined;

    let channelId: string | null = null;
    if (channel) {
      const ch = db.getChannelByName(database, channel);
      if (!ch) {
        return errorResult(`Channel "${channel}" does not exist.`);
      }
      channelId = ch.id;
    }

    while (true) {
      withHeartbeat(agent_id);

      let messages: Array<{
        id: number;
        sender_id: string;
        sender_name: string;
        channel_id: string | null;
        channel_name: string | null;
        recipient_id: string | null;
        type: string;
        correlation_id: string | null;
        content: string;
        content_type: string;
        metadata: Record<string, unknown> | null;
        created_at: string;
        expires_at: string | null;
      }> = [];
      let hasMore = false;
      let cursor = 0;

      if (channel && channelId) {
        const result = db.getMessages(
          database,
          agent_id,
          channelId,
          50,
          resolvedTypeFilter,
          correlation_id,
        );
        messages = result.messages;
        hasMore = result.hasMore;
        cursor = result.cursor;
      } else {
        const result = db.getMessagesAcrossSubscriptions(
          database,
          agent_id,
          50,
          resolvedTypeFilter,
          correlation_id,
        );
        messages = result.messages;
        hasMore = result.hasMore;
      }

      if (messages.length > 0) {
        return textResult({
          messages,
          count: messages.length,
          has_more: hasMore,
          cursor,
          waited_ms: Date.now() - startTime,
          timed_out: false,
        });
      }

      const elapsed = Date.now() - startTime;
      if (elapsed >= timeout_ms) {
        return textResult({
          messages: [],
          count: 0,
          has_more: false,
          cursor: 0,
          waited_ms: elapsed,
          timed_out: true,
        });
      }

      await new Promise((resolve) => setTimeout(resolve, poll_interval_ms));
    }
  },
);

// ==========================================
// Tool 6: broadcast
// ==========================================
server.tool(
  "broadcast",
  "Send a message to ALL active agents via the broadcast channel. Use sparingly for important announcements.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
    content: z.string().describe("Message content"),
    type: z
      .enum(["message", "event"])
      .default("message")
      .describe("Message type"),
    metadata: z.record(z.unknown()).optional().describe("Arbitrary metadata"),
  },
  async ({ agent_id, content, type, metadata }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    withHeartbeat(agent_id);

    try {
      const broadcastChannel = db.getChannelByName(database, "broadcast");
      if (!broadcastChannel) {
        return errorResult("Broadcast channel not found. This should not happen.");
      }

      const result = db.sendMessage(database, {
        senderId: agent_id,
        channelId: broadcastChannel.id,
        content,
        type,
        metadata,
      });

      return textResult({
        message_id: result.messageId,
        channel: "broadcast",
        type,
        delivered_to_subscribers: result.subscriberCount,
        timestamp: new Date().toISOString(),
      });
    } catch (e) {
      return errorResult(`Failed to broadcast: ${e}`);
    }
  },
);

// ==========================================
// Tool 7: create_channel
// ==========================================
server.tool(
  "create_channel",
  "Create a named channel for pub/sub messaging. Idempotent: returns existing channel if name already taken. The creating agent is automatically subscribed.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
    name: z
      .string()
      .regex(/^[a-z0-9][a-z0-9\-_]{0,62}$/)
      .describe(
        "Channel name: lowercase alphanumeric, hyphens, underscores. Max 63 chars.",
      ),
    description: z
      .string()
      .optional()
      .describe("What this channel is for"),
    metadata: z.record(z.unknown()).optional(),
  },
  async ({ agent_id, name, description, metadata }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    withHeartbeat(agent_id);

    try {
      const { channel, created } = db.createChannel(database, agent_id, {
        name,
        description,
        metadata,
      });

      return textResult({
        channel_id: channel.id,
        name: channel.name,
        description: channel.description,
        created,
        message: created
          ? `Channel '${name}' created. You are subscribed.`
          : `Channel '${name}' already exists. You are subscribed.`,
      });
    } catch (e) {
      return errorResult(`Failed to create channel: ${e}`);
    }
  },
);

// ==========================================
// Tool 8: subscribe_channel
// ==========================================
server.tool(
  "subscribe_channel",
  "Subscribe to a channel to receive messages sent to it. You will only receive new messages from after you subscribe.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
    channel: z.string().describe("Channel name to subscribe to"),
  },
  async ({ agent_id, channel }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    withHeartbeat(agent_id);

    try {
      const ch = db.getChannelByName(database, channel);
      if (!ch) {
        return errorResult(
          `Channel "${channel}" does not exist. Create it first with create_channel.`,
        );
      }
      db.subscribe(database, agent_id, ch.id);
      return textResult({
        channel: channel,
        subscribed: true,
        message: `Subscribed to '${channel}'.`,
      });
    } catch (e) {
      return errorResult(`Failed to subscribe: ${e}`);
    }
  },
);

// ==========================================
// Tool 9: unsubscribe_channel
// ==========================================
server.tool(
  "unsubscribe_channel",
  "Stop receiving messages from a channel. Cannot unsubscribe from the broadcast channel.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
    channel: z.string().describe("Channel name to unsubscribe from"),
  },
  async ({ agent_id, channel }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    if (channel === "broadcast") {
      return errorResult("Cannot unsubscribe from the broadcast channel.");
    }

    withHeartbeat(agent_id);

    try {
      const ch = db.getChannelByName(database, channel);
      if (!ch) {
        return errorResult(`Channel "${channel}" does not exist.`);
      }
      db.unsubscribe(database, agent_id, ch.id);
      return textResult({
        channel: channel,
        subscribed: false,
        message: `Unsubscribed from '${channel}'.`,
      });
    } catch (e) {
      return errorResult(`Failed to unsubscribe: ${e}`);
    }
  },
);

// ==========================================
// Tool 10: list_agents
// ==========================================
server.tool(
  "list_agents",
  "List all registered agents and their status. Use this to discover other agents you can message.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
    status_filter: z
      .enum(["active", "inactive", "all"])
      .default("active")
      .describe("Filter by agent status"),
    capability: z
      .string()
      .optional()
      .describe("Filter to agents with this capability"),
  },
  async ({ agent_id, status_filter, capability }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    withHeartbeat(agent_id);

    // Run stale agent reaper before listing
    db.reapStaleAgents(database, HEARTBEAT_TIMEOUT_SECONDS);

    try {
      const agents = db.listAgents(
        database,
        agent_id,
        status_filter,
        capability,
      );
      return textResult({
        agents: agents.map((a) => ({
          id: a.id,
          name: a.name,
          type: a.type,
          capabilities: a.capabilities,
          status: a.status,
          last_seen: a.last_seen,
          is_self: a.is_self,
        })),
        count: agents.length,
      });
    } catch (e) {
      return errorResult(`Failed to list agents: ${e}`);
    }
  },
);

// ==========================================
// Tool 11: list_channels
// ==========================================
server.tool(
  "list_channels",
  "List all available channels with subscriber counts and your unread message counts.",
  {
    agent_id: z.string().describe("Your agent ID from register_agent"),
  },
  async ({ agent_id }) => {
    if (!validateAgent(agent_id)) {
      return errorResult("Invalid or inactive agent_id");
    }

    withHeartbeat(agent_id);

    try {
      const channels = db.listChannels(database, agent_id);
      return textResult({ channels, count: channels.length });
    } catch (e) {
      return errorResult(`Failed to list channels: ${e}`);
    }
  },
);

// --- Start Server ---
const transport = new StdioServerTransport();
await server.connect(transport);
console.error("agent-messaging MCP server running on stdio");

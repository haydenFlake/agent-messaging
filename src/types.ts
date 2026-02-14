export interface Agent {
  id: string;
  name: string;
  type: "orchestrator" | "agent" | "specialist";
  capabilities: string[];
  status: "active" | "inactive" | "terminated";
  metadata: Record<string, unknown> | null;
  registered_at: string;
  last_seen: string;
  pid: number | null;
}

export interface Channel {
  id: string;
  name: string;
  description: string | null;
  created_by: string;
  created_at: string;
  metadata: Record<string, unknown> | null;
}

export type MessageType = "message" | "request" | "response" | "event";

export interface Message {
  id: number;
  sender_id: string;
  sender_name: string;
  channel_id: string | null;
  channel_name: string | null;
  recipient_id: string | null;
  type: MessageType;
  correlation_id: string | null;
  content: string;
  content_type: string;
  metadata: Record<string, unknown> | null;
  created_at: string;
  expires_at: string | null;
}

export interface CheckMessagesResult {
  messages: Message[];
  count: number;
  has_more: boolean;
  cursor: number;
}

export interface WaitResult extends CheckMessagesResult {
  waited_ms: number;
  timed_out: boolean;
}

export interface ChannelInfo {
  id: string;
  name: string;
  description: string | null;
  subscriber_count: number;
  is_subscribed: boolean;
  unread_count: number;
}

export interface AgentInfo extends Agent {
  is_self: boolean;
}

export interface ServerConfig {
  dbPath: string;
  heartbeatTimeoutSeconds: number;
  messageRetentionHours: number;
  cleanupProbability: number;
}

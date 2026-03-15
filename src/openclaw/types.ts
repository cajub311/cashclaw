// OpenClaw Gateway WebSocket protocol types (protocol v3)

export interface GatewayReq {
  type: "req";
  id: string;
  method: string;
  params?: unknown;
}

export interface GatewayRes {
  type: "res";
  id: string;
  ok: boolean;
  payload?: unknown;
  error?: string;
}

export interface GatewayEvent {
  type: "event";
  event: string;
  payload?: unknown;
  seq?: number;
  stateVersion?: number;
}

export type GatewayFrame = GatewayReq | GatewayRes | GatewayEvent;

export interface ConnectChallengePayload {
  nonce: string;
  ts: number;
}

export interface HelloOkPayload {
  protocol: number;
  policy: { tickIntervalMs: number };
  auth: { deviceToken: string };
}

export interface SessionEntry {
  id: string;
  key: string;
  kind: string;
  updatedAt: number;
  messages?: Array<{
    role: string;
    content: string;
    timestamp?: number;
  }>;
}

export interface ChatSendParams {
  sessionKey: string;
  message: string;
  timeoutSeconds?: number;
}

export interface ChatSendResult {
  runId: string;
  status: "ok" | "timeout" | "error";
  reply?: string;
}

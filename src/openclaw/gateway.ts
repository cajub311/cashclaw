import WebSocket from "ws";
import { randomUUID } from "node:crypto";
import type { GatewayFrame, GatewayRes, GatewayEvent, ChatSendResult, SessionEntry } from "./types.js";

export interface OpenClawGatewayOptions {
  /** WebSocket URL, e.g. "wss://webapp.gensee.ai" */
  url: string;
  /** Bearer token — set OPENCLAW_GATEWAY_TOKEN on your OpenClaw instance */
  token: string;
  /** Session key to monitor for incoming messages (default: "main") */
  sessionKey?: string;
}

export type OpenClawMessageHandler = (
  sessionKey: string,
  message: string,
  from: string,
) => void;

const WS_INITIAL_RECONNECT_MS = 5_000;
const WS_MAX_RECONNECT_MS = 300_000;
const RPC_TIMEOUT_MS = 30_000;

export function createOpenClawGateway(
  opts: OpenClawGatewayOptions,
  onMessage: OpenClawMessageHandler,
) {
  let ws: WebSocket | null = null;
  let _connected = false;
  let running = false;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let reconnectDelay = WS_INITIAL_RECONNECT_MS;
  const pending = new Map<string, (res: GatewayRes) => void>();

  function sendFrame(frame: unknown) {
    if (ws?.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(frame));
    }
  }

  function rpc<T>(method: string, params?: unknown): Promise<T> {
    return new Promise((resolve, reject) => {
      const id = randomUUID();
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new Error(`RPC ${method} timed out`));
      }, RPC_TIMEOUT_MS);

      pending.set(id, (res: GatewayRes) => {
        clearTimeout(timer);
        pending.delete(id);
        if (res.ok) {
          resolve(res.payload as T);
        } else {
          reject(new Error(res.error ?? `RPC ${method} failed`));
        }
      });

      sendFrame({ type: "req", id, method, params });
    });
  }

  function handleEvent(frame: GatewayEvent) {
    // Server sends a challenge; respond with auth token
    if (frame.event === "connect.challenge") {
      const id = randomUUID();
      sendFrame({
        type: "req",
        id,
        method: "connect",
        params: {
          minProtocol: 2,
          maxProtocol: 3,
          client: {
            id: randomUUID(),
            version: "1.0.0",
            platform: "linux",
            mode: "cli",
          },
          role: "operator",
          scopes: ["operator.read", "operator.write"],
          auth: { token: opts.token },
        },
      });

      pending.set(id, (res: GatewayRes) => {
        pending.delete(id);
        if (res.ok) {
          _connected = true;
          reconnectDelay = WS_INITIAL_RECONNECT_MS;
          // Try subscribing to the monitored session
          void subscribeToSession();
        }
      });
      return;
    }

    // Some gateways skip the challenge and go straight to hello-ok as an event
    if (frame.event === "hello-ok") {
      _connected = true;
      reconnectDelay = WS_INITIAL_RECONNECT_MS;
      void subscribeToSession();
      return;
    }

    // Incoming message in a session
    if (
      frame.event === "session.message" ||
      frame.event === "chat.message" ||
      frame.event === "message"
    ) {
      const p = frame.payload as {
        sessionKey?: string;
        session_key?: string;
        message?: { role?: string; content?: string; text?: string };
        text?: string;
        from?: string;
      };

      const sessionKey = p.sessionKey ?? p.session_key ?? opts.sessionKey ?? "main";
      const content = p.message?.content ?? p.message?.text ?? p.text ?? "";
      const role = p.message?.role ?? "user";
      const from = p.from ?? sessionKey;

      // Only process user messages (not assistant/system)
      if (content && role !== "assistant") {
        onMessage(sessionKey, content, from);
      }
    }
  }

  async function subscribeToSession() {
    const key = opts.sessionKey ?? "main";
    try {
      await rpc("sessions.subscribe", { sessionKey: key });
    } catch {
      // Subscription method may not exist on all versions — events still arrive
    }
  }

  function handleFrame(frame: GatewayFrame) {
    if (frame.type === "res") {
      const cb = pending.get(frame.id);
      if (cb) cb(frame);
      return;
    }
    if (frame.type === "event") {
      handleEvent(frame);
    }
  }

  function scheduleReconnect() {
    if (!running) return;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    reconnectTimer = setTimeout(() => {
      if (running) connect();
    }, reconnectDelay);
    reconnectDelay = Math.min(reconnectDelay * 2, WS_MAX_RECONNECT_MS);
  }

  function connect() {
    if (ws) {
      ws.removeAllListeners();
      ws.close();
      ws = null;
    }

    try {
      ws = new WebSocket(opts.url, {
        headers: { Authorization: `Bearer ${opts.token}` },
      });

      ws.on("message", (data: WebSocket.Data) => {
        try {
          const frame = JSON.parse(data.toString()) as GatewayFrame;
          handleFrame(frame);
        } catch {
          // ignore malformed frames
        }
      });

      ws.on("close", () => {
        _connected = false;
        pending.clear();
        scheduleReconnect();
      });

      ws.on("error", () => {
        _connected = false;
        ws?.close();
        scheduleReconnect();
      });
    } catch {
      scheduleReconnect();
    }
  }

  /** Send a reply to a session without waiting for agent execution */
  async function sendReply(sessionKey: string, message: string): Promise<void> {
    await rpc<ChatSendResult>("chat.send", {
      sessionKey,
      message,
      timeoutSeconds: 0, // fire-and-forget delivery
    });
  }

  /** List active sessions on the OpenClaw gateway */
  async function listSessions(): Promise<SessionEntry[]> {
    const result = await rpc<{ sessions?: SessionEntry[] }>("sessions.list", {
      limit: 50,
      activeMinutes: 1440,
      messageLimit: 5,
    });
    return result.sessions ?? [];
  }

  function start() {
    if (running) return;
    running = true;
    connect();
  }

  function stop() {
    running = false;
    _connected = false;
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (ws) {
      ws.removeAllListeners();
      ws.close();
      ws = null;
    }
    pending.clear();
  }

  return {
    start,
    stop,
    sendReply,
    listSessions,
    get connected() {
      return _connected;
    },
  };
}

export type OpenClawGateway = ReturnType<typeof createOpenClawGateway>;

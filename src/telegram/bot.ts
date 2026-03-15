// Telegram Bot API — long-polling client

export type TelegramMessageHandler = (
  chatId: number,
  text: string,
  from: string,
) => void;

interface TelegramUpdate {
  update_id: number;
  message?: {
    message_id: number;
    from?: { id: number; username?: string; first_name?: string };
    chat: { id: number; type: string };
    text?: string;
    date: number;
  };
}

interface TelegramApiResult<T> {
  ok: boolean;
  result: T;
}

export function createTelegramBot(
  token: string,
  allowedChatIds: number[],
  onMessage: TelegramMessageHandler,
) {
  const BASE = `https://api.telegram.org/bot${token}`;
  let offset = 0;
  let running = false;
  let pollTimer: ReturnType<typeof setTimeout> | null = null;

  async function apiGet<T>(method: string, params: Record<string, string | number> = {}): Promise<T> {
    const url = new URL(`${BASE}/${method}`);
    for (const [k, v] of Object.entries(params)) {
      url.searchParams.set(k, String(v));
    }
    const res = await fetch(url.toString(), { signal: AbortSignal.timeout(25_000) });
    const data = await res.json() as TelegramApiResult<T>;
    if (!data.ok) throw new Error(`Telegram API error: ${method}`);
    return data.result;
  }

  async function apiPost<T>(method: string, body: unknown): Promise<T> {
    const res = await fetch(`${BASE}/${method}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(10_000),
    });
    const data = await res.json() as TelegramApiResult<T>;
    if (!data.ok) throw new Error(`Telegram API error: ${method}`);
    return data.result;
  }

  async function sendMessage(chatId: number, text: string): Promise<void> {
    // Telegram message limit is 4096 chars; truncate if needed
    const truncated = text.length > 4000 ? text.slice(0, 4000) + "…" : text;
    await apiPost("sendMessage", { chat_id: chatId, text: truncated });
  }

  async function poll() {
    if (!running) return;

    try {
      const updates = await apiGet<TelegramUpdate[]>("getUpdates", {
        offset,
        timeout: 20,
        limit: 100,
        allowed_updates: "message",
      });

      for (const update of updates) {
        offset = Math.max(offset, update.update_id + 1);
        const msg = update.message;
        if (!msg?.text) continue;

        // Ignore non-text or disallowed chats
        if (allowedChatIds.length > 0 && !allowedChatIds.includes(msg.chat.id)) {
          continue;
        }

        const from =
          msg.from?.username
          ?? msg.from?.first_name
          ?? String(msg.from?.id ?? "unknown");

        onMessage(msg.chat.id, msg.text, from);
      }
    } catch {
      // Swallow errors; retry on next tick
    }

    if (running) {
      pollTimer = setTimeout(() => void poll(), 500);
    }
  }

  function start() {
    if (running) return;
    running = true;
    void poll();
  }

  function stop() {
    running = false;
    if (pollTimer) {
      clearTimeout(pollTimer);
      pollTimer = null;
    }
  }

  return { start, stop, sendMessage };
}

export type TelegramBot = ReturnType<typeof createTelegramBot>;

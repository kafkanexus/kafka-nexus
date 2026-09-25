import { z } from "zod";
import { WS_CLIENT_EVENTS, WS_SERVER_EVENTS } from "./ws.js";

/**
 * postMessage protocol between the VS Code extension host and the dashboard running in a webview.
 * The webview is UNTRUSTED input to the host: every message is validated, HTTP is limited to daemon
 * API paths, and only the documented WebSocket events are relayed.
 */

export const WEBVIEW_HTTP_METHODS = ["GET", "POST", "PATCH", "DELETE"] as const;

export const WEBVIEW_COMMANDS = ["setApiToken"] as const;

export const MAX_WEBVIEW_HTTP_PATH = 2048;

/** `true` for a plain `/api/...` path: no traversal, no encoded separators, no scheme/host tricks. */
export function isAllowedApiPath(path: string): boolean {
  if (path.length > MAX_WEBVIEW_HTTP_PATH || !path.startsWith("/api/")) return false;

  if (!/^\/api\/[A-Za-z0-9_\-./%:,=&?+]*$/.test(path)) return false;

  if (path.includes("..") || path.includes("//") || path.includes("\\")) return false;

  if (/%(2e|2f|5c|00)/i.test(path)) return false;

  return (path.match(/\?/g) ?? []).length <= 1;
}

export const WebviewToHostSchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("ready") }),
  z.object({
    type: z.literal("http"),
    id: z.number().int().min(0),
    method: z.enum(WEBVIEW_HTTP_METHODS),
    path: z.string().refine(isAllowedApiPath, "Not an allowed API path"),
    body: z.unknown().optional(),
  }),
  z.object({ type: z.literal("ws.connect") }),
  z.object({ type: z.literal("ws.disconnect") }),
  z.object({
    type: z.literal("ws.emit"),
    id: z.number().int().min(0),
    event: z.enum(Object.values(WS_CLIENT_EVENTS) as [string, ...string[]]),
    payload: z.unknown(),
  }),
  z.object({ type: z.literal("command"), command: z.enum(WEBVIEW_COMMANDS) }),
]);

export type WebviewToHost = z.infer<typeof WebviewToHostSchema>;

export const WsStateSchema = z.enum(["connect", "disconnect", "connect_error"]);

export const WsState = WsStateSchema.enum;

export type HostToWebview =
  | { type: "http.result"; id: number; status: number; body: unknown }
  | { type: "ws.ack"; id: number; response: unknown }
  | { type: "ws.event"; event: string; payload: unknown }
  | { type: "ws.state"; state: z.infer<typeof WsStateSchema>; message?: string; reason?: string }
  | { type: "token.changed" };

/** Server events the host may relay to the webview. */
export const RELAYED_SERVER_EVENTS: readonly string[] = Object.values(WS_SERVER_EVENTS);

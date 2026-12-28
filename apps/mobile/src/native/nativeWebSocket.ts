import * as Layer from "effect/Layer";
import * as Socket from "effect/socket/Socket";

/** Whether `layer` accepts handshake headers. */
export const supportsHeaders = true;

// React Native's WebSocket takes headers as a third argument, which the DOM type lacks.
const HeaderWebSocket = globalThis.WebSocket as unknown as new (
  url: string,
  protocols: string | Array<string> | undefined,
  options: { readonly headers: Readonly<Record<string, string>> },
) => WebSocket;

export const layer = Layer.succeed(Socket.WebSocketConstructor, (url, options) =>
  options === undefined || typeof options === "string" || Array.isArray(options)
    ? new globalThis.WebSocket(url, options)
    : new HeaderWebSocket(url, options.protocols, { headers: options.headers ?? {} }),
);

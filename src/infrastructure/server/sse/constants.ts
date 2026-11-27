export const sseTextEncoder = new TextEncoder();
export const MAX_SSE_CLIENTS = 1000;
export const SSE_HEARTBEAT_MS = 30_000;
export const SSE_RETRY_MS = 3_000;
export const SSE_EVENT_BUFFER_SIZE = 1000;
export const SSE_MAX_BACKPRESSURE_BYTES = 1024 * 1024;
export const SSE_EMPTY_CHUNK = new Uint8Array(0);

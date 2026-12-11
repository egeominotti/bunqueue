import type { Response } from '../../../domain/types/response';
import { encodeFramedMessagePack } from '../../../shared/msgpack';

export function serializeTcpResponse(response: Response): Uint8Array {
  return encodeFramedMessagePack(response);
}

export function tcpErrorResponse(message: string, requestId?: string): Uint8Array {
  return encodeFramedMessagePack({ ok: false, error: message, reqId: requestId });
}

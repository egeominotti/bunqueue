import type * as SdkClient from '../../../sdk/typescript/dist/index.js';
import type { TlsConfig } from '../../../sdk/typescript/dist/index.js';

export type SdkClientModule = typeof SdkClient;

export interface TcpConn {
  host: string;
  port: number;
  token?: string;
  tls?: boolean | TlsConfig;
}

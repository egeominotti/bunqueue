export interface ClientTlsOptions {
  rejectUnauthorized?: boolean;
  ca?: string | Buffer;
  caFile?: string;
  cert?: string | Buffer;
  certFile?: string;
  key?: string | Buffer;
  keyFile?: string;
  passphrase?: string;
  servername?: string;
}

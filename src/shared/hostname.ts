import { hostname } from 'node:os';

let cachedHostname: string | undefined;

/** Resolve a hostname from `provider`, falling back to `'unknown'` when denied or empty. */
export function resolveHostname(provider: () => string = hostname): string {
  try {
    return provider() || 'unknown';
  } catch {
    return 'unknown';
  }
}

/** Cached `os.hostname()` safe under Deno without `--allow-sys`. */
export function safeHostname(): string {
  if (cachedHostname === undefined) cachedHostname = resolveHostname();
  return cachedHostname;
}

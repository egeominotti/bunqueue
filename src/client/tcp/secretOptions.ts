/**
 * Secret-safe wrappers for resolved TCP connection and pool options.
 * Keeps `token`, `tls.key`, and `tls.passphrase` accessible via direct property
 * access for internal callers while preventing leaks through `Object.keys`,
 * `JSON.stringify`, `console.log`, and `util.inspect`.
 */

const INSPECT_CUSTOM = Symbol.for('nodejs.util.inspect.custom');
const REDACTED = '[REDACTED]';

function redactTls(tls: unknown): unknown {
  if (!tls || typeof tls !== 'object') return tls;
  const src = tls as Record<string, unknown>;
  const copy: Record<string, unknown> = { ...src };
  if (src.key !== undefined) copy.key = REDACTED;
  if (src.passphrase !== undefined) copy.passphrase = REDACTED;
  return copy;
}

/** Return a plain copy of connection/pool options with secret fields redacted. */
export function sanitizeConnectionOptions<T extends Record<string, unknown>>(
  options: T
): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(options)) {
    if (key === 'token') continue;
    if (key === 'tls') {
      out.tls = redactTls(options.tls);
      continue;
    }
    out[key] = options[key];
  }
  if (typeof options.token === 'string' && options.token.length > 0) {
    out.token = REDACTED;
  }
  return out;
}

/**
 * Clone resolved options and store `token`, `tls.key`, and `tls.passphrase`
 * behind non-enumerable getters plus redacted `toJSON` and `util.inspect.custom`.
 */
export function protectConnectionOptions<T extends { token: string; tls: unknown }>(options: T): T {
  const protectedOpts = { ...options };
  const rawToken = options.token;
  delete (protectedOpts as Record<string, unknown>).token;
  Object.defineProperty(protectedOpts, 'token', {
    get: () => rawToken,
    enumerable: false,
    configurable: false,
  });

  if (options.tls && typeof options.tls === 'object') {
    const srcTls = options.tls as Record<string, unknown>;
    const tlsObj = { ...srcTls };
    for (const secretKey of ['key', 'passphrase'] as const) {
      if (secretKey in srcTls) {
        const secretVal = srcTls[secretKey];
        delete tlsObj[secretKey];
        Object.defineProperty(tlsObj, secretKey, {
          get: () => secretVal,
          enumerable: false,
          configurable: false,
        });
      }
    }
    Object.defineProperty(tlsObj, 'toJSON', {
      value: () => redactTls(tlsObj),
      enumerable: false,
    });
    Object.defineProperty(tlsObj, INSPECT_CUSTOM, {
      value: () => redactTls(tlsObj),
      enumerable: false,
    });
    protectedOpts.tls = tlsObj;
  }

  Object.defineProperty(protectedOpts, 'toJSON', {
    value: () => sanitizeConnectionOptions(protectedOpts as unknown as Record<string, unknown>),
    enumerable: false,
  });
  Object.defineProperty(protectedOpts, INSPECT_CUSTOM, {
    value: () => sanitizeConnectionOptions(protectedOpts as unknown as Record<string, unknown>),
    enumerable: false,
  });
  return protectedOpts;
}

/** Attach non-enumerable redacted `toJSON` and `util.inspect.custom` handlers to a prototype. */
export function defineRedactedSummary<T extends object>(
  proto: T,
  buildSummary: (instance: T) => Record<string, unknown>
): void {
  const toSummary = function (this: T): Record<string, unknown> {
    return buildSummary(this);
  };
  Object.defineProperty(proto, 'toJSON', {
    value: toSummary,
    enumerable: false,
    configurable: true,
    writable: true,
  });
  Object.defineProperty(proto, INSPECT_CUSTOM, {
    value: toSummary,
    enumerable: false,
    configurable: true,
    writable: true,
  });
}

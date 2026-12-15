export function normalizeJobPrefix(prefix?: string): string {
  if (typeof prefix !== 'string') return 'bull';
  const cleaned = prefix.replace(/:+$/, '');
  return cleaned.length > 0 ? cleaned : 'bull';
}

/** Resolve broker queue prefix: `prefixKey` verbatim; `prefix` normalized with trailing `:`. */
export function resolvePrefixKey(opts?: {
  readonly prefixKey?: string;
  readonly prefix?: string;
}): string {
  if (!opts) return '';
  if (opts.prefixKey !== undefined) return opts.prefixKey;
  if (opts.prefix !== undefined) {
    const cleaned = opts.prefix.replace(/:+$/, '');
    return cleaned.length > 0 ? `${cleaned}:` : '';
  }
  return '';
}

export function formatQueueQualifiedName(
  prefix: string | undefined,
  queueName: string,
  rawPrefixKey?: string
): string {
  const resolved = normalizeJobPrefix(prefix);
  if (rawPrefixKey && rawPrefixKey.length > 0 && queueName.startsWith(rawPrefixKey)) {
    const stripped = queueName.slice(rawPrefixKey.length).replace(/^:+/, '');
    if (stripped.length > 0) return `${resolved}:${stripped}`;
  }
  if (queueName.startsWith(`${resolved}:`)) return queueName;
  return `${resolved}:${queueName}`;
}

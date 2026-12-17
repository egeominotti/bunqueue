/**
 * Webhook URL Validation
 * SSRF prevention for webhook URLs — shared between server handlers and embedded SDK
 */

/** Strip trailing DNS root dots and lowercase for canonical matching */
function normalizeHost(hostname: string): string {
  return hostname.toLowerCase().replace(/\.+$/, '');
}

/** Check if hostname is a localhost variant */
function isLocalhost(hostname: string): boolean {
  const h = normalizeHost(hostname);
  return (
    h === 'localhost' ||
    h === '127.0.0.1' ||
    h === '::1' ||
    h === '[::1]' ||
    h.endsWith('.localhost')
  );
}

/** Check if hostname is a blocked IPv4 address. Returns error message or null. */
function checkPrivateIpv4(hostname: string): string | null {
  const m = hostname.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (!m) return null;

  const [, a, b, c, d] = m.map(Number);
  if (a > 255 || b > 255 || c > 255 || d > 255) return 'Invalid IPv4 address';
  if (a === 10) return 'Webhook URL cannot point to private IP';
  if (a === 172 && b >= 16 && b <= 31) return 'Webhook URL cannot point to private IP';
  if (a === 192 && b === 168) return 'Webhook URL cannot point to private IP';
  if (a === 169 && b === 254) return 'Webhook URL cannot point to link-local IP';
  if (a === 0) return 'Webhook URL cannot point to unspecified IP';
  if (a === 127) return 'Webhook URL cannot point to loopback IP';
  if (a === 100 && b >= 64 && b <= 127) {
    return 'Webhook URL cannot point to shared address space (CGNAT) IP';
  }
  if (a === 192 && b === 0 && c === 0) return 'Webhook URL cannot point to reserved IP';
  if (a === 192 && b === 0 && c === 2)
    return 'Webhook URL cannot point to documentation/reserved IP';
  if (a === 192 && b === 88 && c === 99)
    return 'Webhook URL cannot point to deprecated 6to4 relay IP';
  if (a === 198 && (b === 18 || b === 19)) {
    return 'Webhook URL cannot point to benchmark/private IP';
  }
  if (a === 198 && b === 51 && c === 100) {
    return 'Webhook URL cannot point to documentation/reserved IP';
  }
  if (a === 203 && b === 0 && c === 113) {
    return 'Webhook URL cannot point to documentation/reserved IP';
  }
  if (a >= 224 && a <= 239) return 'Webhook URL cannot point to multicast IP';
  if (a >= 240) return 'Webhook URL cannot point to reserved IP';
  return null;
}

/** Format two 16-bit IPv6 hextets as dotted-decimal IPv4 */
function hextetsToIpv4(hi: number, lo: number): string {
  return `${(hi >> 8) & 0xff}.${hi & 0xff}.${(lo >> 8) & 0xff}.${lo & 0xff}`;
}

/** Parse any valid IPv6 literal (with optional brackets, :: compression, or dotted IPv4 tail) into 8 16-bit hextets */
function parseIpv6Hextets(hostname: string): number[] | null {
  let h = hostname.trim().toLowerCase();
  if (h.startsWith('[') && h.endsWith(']')) h = h.slice(1, -1);
  // Strip IPv6 zone identifier if present (e.g. fe80::1%eth0)
  const zoneIdx = h.indexOf('%');
  if (zoneIdx !== -1) h = h.slice(0, zoneIdx);
  if (!h.includes(':')) return null;

  // Convert trailing dotted-quad IPv4 into two hex hextets
  const ipv4Tail = h.match(/:(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (ipv4Tail) {
    const octets = ipv4Tail.slice(1).map(Number);
    if (octets.some((o) => o > 255)) return null;
    const hi = ((octets[0] << 8) | octets[1]).toString(16);
    const lo = ((octets[2] << 8) | octets[3]).toString(16);
    h = `${h.slice(0, h.length - ipv4Tail[0].length)}:${hi}:${lo}`;
  }

  const halves = h.split('::');
  if (halves.length > 2) return null;
  const left = halves[0] ? halves[0].split(':') : [];
  const right = halves.length === 2 && halves[1] ? halves[1].split(':') : [];
  const missing = 8 - (left.length + right.length);
  if (halves.length === 1 ? missing !== 0 : missing < 0) return null;

  const parts = [...left, ...new Array<string>(missing).fill('0'), ...right];
  const out: number[] = [];
  for (const part of parts) {
    if (!/^[0-9a-f]{1,4}$/.test(part)) return null;
    out.push(Number.parseInt(part, 16));
  }
  return out;
}

/**
 * Block IPv6 private, loopback, link-local, multicast, site-local, and embedded-IPv4
 * transition ranges (mapped ::ffff:0:0/96, translated ::ffff:0:0:0/96, compatible ::/96,
 * NAT64 64:ff9b::/96 & 64:ff9b:1::/48, 6to4 2002::/16, Teredo 2001:0::/32).
 */
function checkBlockedIpv6(hostname: string): string | null {
  const h = parseIpv6Hextets(hostname);
  if (!h) return null;

  const allZero = h.every((x) => x === 0);
  if (allZero) return 'Webhook URL cannot point to unspecified IP';

  const prefix6Zero = h[0] === 0 && h[1] === 0 && h[2] === 0 && h[3] === 0 && h[4] === 0;
  if (prefix6Zero && h[5] === 0 && h[6] === 0 && h[7] === 1) {
    return 'Webhook URL cannot point to loopback IP';
  }
  // IPv4-mapped (::ffff:0:0/96) or deprecated IPv4-compatible (::/96)
  if (prefix6Zero && (h[5] === 0xffff || h[5] === 0)) {
    const err = checkPrivateIpv4(hextetsToIpv4(h[6], h[7]));
    if (err) return err;
  }
  // IPv4-translated (::ffff:0:0:0/96, RFC 2765)
  if (h[0] === 0 && h[1] === 0 && h[2] === 0 && h[3] === 0 && h[4] === 0xffff && h[5] === 0) {
    const err = checkPrivateIpv4(hextetsToIpv4(h[6], h[7]));
    if (err) return err;
  }
  // NAT64 well-known (64:ff9b::/96) and local-use (64:ff9b:1::/48)
  if (h[0] === 0x0064 && h[1] === 0xff9b) {
    if (h[2] === 1) return 'Webhook URL cannot point to local-use NAT64 IP';
    if (h[2] === 0 && h[3] === 0 && h[4] === 0 && h[5] === 0) {
      const err = checkPrivateIpv4(hextetsToIpv4(h[6], h[7]));
      if (err) return err;
    }
  }
  // 6to4 (2002::/16) embeds IPv4 in hextets 1..2
  if (h[0] === 0x2002) {
    const err = checkPrivateIpv4(hextetsToIpv4(h[1], h[2]));
    if (err) return err;
  }
  // Teredo (2001:0000::/32) embeds server IPv4 in hextets 2..3 and obfuscated client IPv4 in 6..7
  if (h[0] === 0x2001 && h[1] === 0x0000) {
    const serverErr = checkPrivateIpv4(hextetsToIpv4(h[2], h[3]));
    if (serverErr) return serverErr;
    const clientErr = checkPrivateIpv4(hextetsToIpv4(h[6] ^ 0xffff, h[7] ^ 0xffff));
    if (clientErr) return clientErr;
  }
  // Discard-only (100::/64, RFC 6666) and dummy (100:0:0:1::/64, RFC 9780)
  if (h[0] === 0x0100 && h[1] === 0 && h[2] === 0 && (h[3] === 0 || h[3] === 1)) {
    return 'Webhook URL cannot point to reserved/discard IP';
  }
  // IPv6 benchmarking (2001:2::/48, RFC 5180)
  if (h[0] === 0x2001 && h[1] === 0x0002 && h[2] === 0x0000) {
    return 'Webhook URL cannot point to benchmark IP';
  }
  // ORCHID / ORCHIDv2 / DRIP DETs (2001:10::/28, 2001:20::/28, 2001:30::/28)
  if (h[0] === 0x2001 && h[1] >= 0x0010 && h[1] <= 0x003f) {
    return 'Webhook URL cannot point to non-routable ORCHID/DRIP IP';
  }
  // IPv6 documentation prefixes (2001:db8::/32 RFC 3849, 3fff::/20 RFC 9637)
  if ((h[0] === 0x2001 && h[1] === 0x0db8) || (h[0] === 0x3fff && (h[1] & 0xf000) === 0x0000)) {
    return 'Webhook URL cannot point to documentation IP';
  }
  // SRv6 SIDs (5f00::/16, RFC 9602)
  if (h[0] === 0x5f00) return 'Webhook URL cannot point to non-routable SRv6 IP';

  if ((h[0] & 0xfe00) === 0xfc00) return 'Webhook URL cannot point to private (ULA) IP';
  if ((h[0] & 0xffc0) === 0xfe80) return 'Webhook URL cannot point to link-local IP';
  if ((h[0] & 0xffc0) === 0xfec0) return 'Webhook URL cannot point to site-local IP';
  if ((h[0] & 0xff00) === 0xff00) return 'Webhook URL cannot point to multicast IP';
  return null;
}

/** Check if hostname is a cloud metadata endpoint */
function isCloudMetadata(hostname: string): boolean {
  const h = normalizeHost(hostname);
  return (
    h === '169.254.169.254' ||
    h === 'metadata.google.internal' ||
    h === 'metadata.goog' ||
    h.endsWith('.internal')
  );
}

const IPV4_RE = /^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$/;

/** Validate a resolved IP address (IPv4 or IPv6) against SSRF blocklists. Fails closed on invalid IPs. */
export function validateWebhookIp(ip: string): string | null {
  if (typeof ip !== 'string') return 'Invalid IP address';
  const trimmed = ip.trim().toLowerCase();
  if (!trimmed) return 'Invalid IP address';
  if (trimmed.includes(':')) {
    if (!parseIpv6Hextets(trimmed)) return 'Invalid IPv6 address';
    return checkBlockedIpv6(trimmed);
  }
  if (!IPV4_RE.test(trimmed)) return 'Invalid IPv4 address';
  return checkPrivateIpv4(trimmed);
}

/** Strip userinfo and query parameters from a URL before logging or emitting telemetry. */
export function scrubUrlCredentials(url: string): string {
  try {
    const parsed = new URL(url);
    parsed.username = '';
    parsed.password = '';
    parsed.search = '';
    parsed.hash = '';
    return parsed.toString();
  } catch {
    return '[invalid-url]';
  }
}

/** Validate webhook URL to prevent SSRF. Returns error message or null if valid. */
export function validateWebhookUrl(url: string): string | null {
  if (typeof url !== 'string' || url.length === 0) return 'Webhook URL is required';
  if (url.length > 2048) return 'Webhook URL too long (max 2048 characters)';

  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return 'Invalid URL format';
  }

  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    return 'Webhook URL must use http or https protocol';
  }

  const hostname = normalizeHost(parsed.hostname);

  if (isLocalhost(hostname)) return 'Webhook URL cannot point to localhost';

  const ipv6Error = checkBlockedIpv6(hostname);
  if (ipv6Error) return ipv6Error;

  const ipError = checkPrivateIpv4(hostname);
  if (ipError) return ipError;

  if (isCloudMetadata(hostname)) return 'Webhook URL cannot point to cloud metadata endpoints';

  return null;
}

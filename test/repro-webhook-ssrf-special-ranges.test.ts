import { describe, expect, test } from 'bun:test';
import { validateWebhookIp, validateWebhookUrl } from '../src/shared/webhookValidation';

describe('Webhook SSRF blocks RFC 6890 special-purpose non-globally-reachable ranges', () => {
  const blockedUrls = [
    ['TEST-NET-1 (192.0.2.0/24)', 'http://192.0.2.1/hook'],
    ['TEST-NET-2 (198.51.100.0/24)', 'http://198.51.100.42/hook'],
    ['TEST-NET-3 (203.0.113.0/24)', 'http://203.0.113.99/hook'],
    ['Deprecated 6to4 relay anycast (192.88.99.0/24)', 'http://192.88.99.1/hook'],
    ['IPv6 documentation prefix (2001:db8::/32)', 'http://[2001:db8::1]/hook'],
    ['IPv6 dummy prefix (100:0:0:1::/64)', 'http://[100:0:0:1::1]/hook'],
    ['IPv6 BMWG benchmarking (2001:2::/48)', 'http://[2001:2::1]/hook'],
    ['IPv6 ORCHID (2001:10::/28)', 'http://[2001:10::1]/hook'],
    ['IPv6 ORCHIDv2 (2001:20::/28)', 'http://[2001:20::1]/hook'],
    ['IPv6 Drone RID (2001:30::/28)', 'http://[2001:30::1]/hook'],
    ['IPv6 RFC 9637 documentation (3fff::/20)', 'http://[3fff::1]/hook'],
    ['IPv6 SRv6 SIDs (5f00::/16)', 'http://[5f00::1]/hook'],
    [
      'Teredo embedding RFC 5737 TEST-NET-1 client (192.0.2.45)',
      'http://[2001:0:4136:e378:8000:63bf:3fff:fdd2]/secret',
    ],
    ['IPv4-mapped TEST-NET-1', 'http://[::ffff:192.0.2.1]/hook'],
    ['NAT64 embedding TEST-NET-2', 'http://[64:ff9b::198.51.100.1]/hook'],
  ] as const;

  for (const [label, url] of blockedUrls) {
    test(`rejects ${label}`, () => {
      const err = validateWebhookUrl(url);
      expect(err).not.toBeNull();
    });
  }

  test('validateWebhookIp rejects RFC 6890 special-purpose IPs while allowing public IPs', () => {
    expect(validateWebhookIp('192.0.2.45')).not.toBeNull();
    expect(validateWebhookIp('198.51.100.1')).not.toBeNull();
    expect(validateWebhookIp('203.0.113.1')).not.toBeNull();
    expect(validateWebhookIp('192.88.99.1')).not.toBeNull();
    expect(validateWebhookIp('2001:db8::1')).not.toBeNull();
    expect(validateWebhookIp('100:0:0:1::1')).not.toBeNull();
    expect(validateWebhookIp('2001:2::1')).not.toBeNull();
    expect(validateWebhookIp('2001:10::1')).not.toBeNull();
    expect(validateWebhookIp('2001:20::1')).not.toBeNull();
    expect(validateWebhookIp('2001:30::1')).not.toBeNull();
    expect(validateWebhookIp('3fff::1')).not.toBeNull();
    expect(validateWebhookIp('5f00::1')).not.toBeNull();
    expect(validateWebhookIp('2001:0:4136:e378:8000:63bf:3fff:fdd2')).not.toBeNull();

    // Positive controls: globally routable public destinations remain allowed
    expect(validateWebhookIp('93.184.216.34')).toBeNull();
    expect(validateWebhookIp('2606:2800:220:1:248:1893:25c8:1946')).toBeNull();
    expect(validateWebhookUrl('https://93.184.216.34/webhook')).toBeNull();
    expect(validateWebhookUrl('https://hooks.example.com/events')).toBeNull();
  });
});

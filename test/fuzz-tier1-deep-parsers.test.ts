/**
 * Tier-1 Level 6: Deterministic deep fuzz regression for MessagePack pre-validator/decoder,
 * TCP FrameParser, and Webhook SSRF validation.
 */

import { describe, expect, test } from 'bun:test';
import { runProtocolFuzzCampaign } from '../scripts/fuzz-protocol';

describe('Tier-1 Level 6 deep protocol fuzzing', () => {
  test('MessagePack, TCP FrameParser, and Webhook SSRF survive 15,000 mutated inputs with zero crashes, hangs, or bypasses', () => {
    const summary = runProtocolFuzzCampaign(15_000, 20261204);
    expect(summary.msgpackIters).toBe(10_756);
    expect(summary.msgpackAccepted).toBeGreaterThan(0);
    expect(summary.msgpackRejected).toBeGreaterThan(0);
    expect(summary.frameIters).toBe(2_250);
    expect(summary.ssrfIters).toBeGreaterThan(2_250);
    expect(summary.ssrfBlocked).toBeGreaterThan(1_000);
    expect(summary.slowReconfirmedOps).toBe(0);
    const proto = Object.prototype as Record<string, unknown>;
    expect('polluted' in proto).toBe(false);
    expect('isAdmin' in proto).toBe(false);
  });
});

#!/usr/bin/env bun
/**
 * Tier-1 Level 6: Grammar-Aware & Bit-Flip Mutation Fuzzer for bunqueue Network Parsers.
 *
 * Exercises:
 *   1. MessagePack pre-validator & decoder (`validateMessagePackFrame`, `decodeMessagePack`)
 *   2. TCP wire framing (`FrameParser` chunk fragmentation, overflow, pipelining)
 *   3. Webhook SSRF validator (`validateWebhookUrl`, `validateWebhookIp`)
 *
 * Usage:
 *   FUZZ_ITERS=100000 FUZZ_SEED=20261204 bun scripts/fuzz-protocol.ts
 */

import { pack } from 'msgpackr';
import { FrameParser, FrameSizeError } from '../src/infrastructure/server/protocol';
import { decodeMessagePack } from '../src/shared/msgpack';
import { validateMessagePackFrame } from '../src/shared/msgpackValidate';
import { validateWebhookIp, validateWebhookUrl } from '../src/shared/webhookValidation';

class Prng {
  private s: number;
  constructor(seed: number) {
    this.s = seed >>> 0 || 0x9e3779b9;
  }
  next(): number {
    let x = this.s;
    x ^= x << 13;
    x ^= x >>> 17;
    x ^= x << 5;
    this.s = x >>> 0;
    return this.s;
  }
  int(max: number): number {
    return max <= 0 ? 0 : this.next() % max;
  }
  bytes(len: number): Uint8Array {
    const out = new Uint8Array(len);
    for (let i = 0; i < len; i++) out[i] = this.next() & 0xff;
    return out;
  }
}

export interface FuzzSummary {
  readonly seed: number;
  readonly msgpackIters: number;
  readonly msgpackAccepted: number;
  readonly msgpackRejected: number;
  readonly frameIters: number;
  readonly ssrfIters: number;
  readonly ssrfBlocked: number;
  readonly slowReconfirmedOps: number;
  readonly elapsedMs: number;
  readonly maxSingleOpMs: number;
}

const VALID_CORPUS: Uint8Array[] = [
  pack({ cmd: 'PUSH', queue: 'orders', data: { id: 1, nested: [true, null, 'hello'] } }),
  pack({ cmd: 'Auth', token: 'secret-token-123' }),
  pack({ cmd: 'PULLB', queue: 'orders', count: 10, timeout: 1000 }),
  pack({ cmd: 'DashboardOverview' }),
  pack({ cmd: 'AddWebhook', url: 'https://hooks.example.com/cb', events: ['job.completed'] }),
  pack({ cmd: 'ACKB', ids: ['a', 'b'], results: [{ ok: 1 }, { ok: 2 }] }),
  // Prototype-pollution seeds exercising decodeMessagePack's containsProtoKey / protoUnpackr path
  pack(
    JSON.parse(
      '{"cmd":"PUSH","queue":"q","data":{"__proto__":{"polluted":true,"isAdmin":true},"constructor":{"prototype":{"polluted":true}}}}'
    )
  ),
  pack(JSON.parse('{"__proto__":{"polluted":true},"nested":[{"__proto__":{"isAdmin":true}}]}')),
  // Adversarial seeds: ext types, deep nesting, UTF-8 lead bytes, length lies
  new Uint8Array([0xdd, 0x7f, 0xff, 0xff, 0xff]), // array32 2B elements
  new Uint8Array([0xdf, 0x7f, 0xff, 0xff, 0xff]), // map32 2B pairs
  new Uint8Array([0xc7, 0x04, 0x62, 0x00, 0x00, 0x00, 0x00]), // banned ext 0x62
  new Uint8Array([0xc7, 0x01, 0x69, 0x00]), // banned ext 0x69
  new Uint8Array([0xc7, 0x01, 0x70, 0x00]), // banned ext 0x70
  new Uint8Array([0xc7, 0x01, 0x72, 0x00]), // banned ext 0x72
  new Uint8Array([0xd4, 0x65, 0x00, 0xa3, 0x66, 0x6f, 0x6f]), // Error ext + trailing value
  new Uint8Array([0xd4, 0x73, 0x00, 0x92, 0x01, 0x02]), // Set ext + trailing array
  new Uint8Array([0xd4, 0x78, 0x00, 0x92, 0xa1, 0x61, 0xa1, 0x69]), // RegExp ext + trailing
  new Uint8Array([0xc7, 0x21, 0x42, ...new Array<number>(33).fill(0xff)]), // BigInt > 32B
  new Uint8Array([0xa3, 0x61, 0x62, 0xf0]), // truncated 4-byte UTF-8 lead at end
  new Uint8Array([0xa3, 0x61, 0x62, 0xe0]), // truncated 3-byte UTF-8 lead at end
  new Uint8Array([0xa2, 0x61, 0xc2]), // truncated 2-byte UTF-8 lead at end
];

function mutateBytes(rng: Prng, base: Uint8Array): Uint8Array {
  const op = rng.int(6);
  const copy = new Uint8Array(base);
  if (op === 0 && copy.length > 0) {
    // Bit flip
    const pos = rng.int(copy.length);
    copy[pos] ^= 1 << rng.int(8);
    return copy;
  }
  if (op === 1 && copy.length > 0) {
    // Interesting byte overwrite (prefix, ext, UTF-8 lead, 0xff)
    const interesting = [
      0x00, 0x62, 0x65, 0x69, 0x70, 0x72, 0x73, 0x78, 0xc1, 0xc7, 0xd4, 0xd9, 0xdb, 0xdc, 0xdd,
      0xde, 0xdf, 0xc2, 0xe0, 0xf0, 0xff,
    ];
    const count = 1 + rng.int(3);
    for (let i = 0; i < count; i++) {
      copy[rng.int(copy.length)] = interesting[rng.int(interesting.length)];
    }
    return copy;
  }
  if (op === 2 && copy.length > 1) {
    // Truncate
    return copy.subarray(0, rng.int(copy.length));
  }
  if (op === 3) {
    // Append trailing garbage
    const extra = rng.bytes(1 + rng.int(16));
    const out = new Uint8Array(copy.length + extra.length);
    out.set(copy, 0);
    out.set(extra, copy.length);
    return out;
  }
  if (op === 4) {
    // Deeply nested arrays/maps
    const depth = 1 + rng.int(160);
    const out = new Uint8Array(depth + 1);
    const marker = rng.int(2) === 0 ? 0x91 : 0x81;
    out.fill(marker, 0, depth);
    out[depth] = 0x01;
    return out;
  }
  // Pure random bytes
  return rng.bytes(rng.int(128));
}

function assertNoProtoPollution(): void {
  const proto = Object.prototype as Record<string, unknown>;
  if ('polluted' in proto || 'isAdmin' in proto) {
    throw new Error('FATAL: Object.prototype pollution detected during fuzzing!');
  }
}

export function runProtocolFuzzCampaign(totalIters = 100_000, seed = 20261204): FuzzSummary {
  if (!Number.isSafeInteger(totalIters) || totalIters < 1) {
    throw new RangeError(`FUZZ_ITERS must be a positive safe integer, got ${String(totalIters)}`);
  }
  if (!Number.isSafeInteger(seed)) {
    throw new RangeError(`FUZZ_SEED must be a safe integer, got ${String(seed)}`);
  }
  const rng = new Prng(seed);
  const start = performance.now();
  let maxSingleOpMs = 0;
  let slowReconfirmedOps = 0;

  // 1. MessagePack validator + decoder fuzzing (~70% of budget)
  const msgpackIters = Math.floor(totalIters * 0.7);
  let msgpackAccepted = 0;
  let msgpackRejected = 0;

  // Exhaustive 1-byte prefixes + deterministic prototype-pollution corpus pass
  for (let b = 0; b < 256; b++) {
    const buf = new Uint8Array([b]);
    try {
      validateMessagePackFrame(buf);
      decodeMessagePack(buf);
      msgpackAccepted++;
    } catch {
      msgpackRejected++;
    }
  }
  for (const seedFrame of VALID_CORPUS) {
    try {
      validateMessagePackFrame(seedFrame);
      decodeMessagePack(seedFrame);
    } catch {
      // Adversarial seeds in VALID_CORPUS are expected to throw cleanly
    }
  }
  assertNoProtoPollution();

  for (let i = 0; i < msgpackIters; i++) {
    const base = VALID_CORPUS[rng.int(VALID_CORPUS.length)];
    const mutated = mutateBytes(rng, base);
    const t0 = performance.now();
    let validated = false;
    try {
      validateMessagePackFrame(mutated);
      validated = true;
    } catch {
      msgpackRejected++;
    }
    if (validated) {
      msgpackAccepted++;
      try {
        decodeMessagePack(mutated);
      } catch (err) {
        // msgpackr may still reject semantic edge cases (e.g. invalid UTF-8 surrogates),
        // but must NEVER throw RangeError (stack overflow / OOM / invalid array length) or hang.
        if (
          err instanceof RangeError &&
          /stack|allocation|memory|array size|length/i.test(err.message)
        ) {
          throw new Error(
            `FATAL MessagePack RangeError on validated frame (iter=${i}, hex=${Buffer.from(mutated).toString('hex')}): ${err.message}`
          );
        }
      }
    }
    const dt = performance.now() - t0;
    if (dt > maxSingleOpMs) maxSingleOpMs = dt;
    if (dt > 500) {
      // Re-time once to distinguish real algorithmic hangs from transient GC/CPU preemption
      const retryStart = performance.now();
      try {
        validateMessagePackFrame(mutated);
        decodeMessagePack(mutated);
      } catch {
        // timing only
      }
      const retryDt = performance.now() - retryStart;
      if (retryDt > 500) {
        slowReconfirmedOps++;
        throw new Error(
          `SLOW MessagePack op (first=${dt.toFixed(1)}ms, retry=${retryDt.toFixed(1)}ms) at iter=${i}, hex=${Buffer.from(mutated).toString('hex')}`
        );
      }
    }
  }
  assertNoProtoPollution();

  // 2. TCP FrameParser fuzzing (~15% of budget)
  const frameIters = Math.floor(totalIters * 0.15);
  const maxFrame = 4096;
  for (let i = 0; i < frameIters; i++) {
    const parser = new FrameParser(maxFrame);
    const mode = rng.int(4);
    if (mode === 0 || mode === 3) {
      // Valid multi-frame stream split at random chunk boundaries must round-trip losslessly
      // (mode 0 tests addData(), mode 3 tests the hot-path forEachFrame())
      const count = 1 + rng.int(5);
      const payloads: Uint8Array[] = [];
      const framedChunks: Uint8Array[] = [];
      for (let k = 0; k < count; k++) {
        const p = rng.bytes(1 + rng.int(256));
        payloads.push(p);
        framedChunks.push(FrameParser.frame(p));
      }
      const stream = Buffer.concat(framedChunks);
      const out: Uint8Array[] = [];
      let off = 0;
      while (off < stream.length) {
        const step = 1 + rng.int(19);
        const slice = stream.subarray(off, Math.min(stream.length, off + step));
        if (mode === 0) {
          out.push(...parser.addData(slice));
        } else {
          parser.forEachFrame(slice, (frame) => {
            out.push(new Uint8Array(frame));
          });
        }
        off += step;
      }
      if (out.length !== payloads.length) {
        throw new Error(
          `FrameParser mode=${mode} lost frames: expected ${payloads.length}, got ${out.length}`
        );
      }
      for (let k = 0; k < payloads.length; k++) {
        if (Buffer.compare(out[k], payloads[k]) !== 0) {
          throw new Error(`FrameParser mode=${mode} corrupted frame payload at iter=${i}, k=${k}`);
        }
      }
    } else if (mode === 1) {
      // Oversized length headers MUST throw FrameSizeError immediately
      const badLen =
        rng.int(2) === 0
          ? maxFrame + 1 + rng.int(100_000)
          : [0x7fffffff, 0x80000000, 0xffffffff][rng.int(3)];
      const hdr = new Uint8Array(8);
      new DataView(hdr.buffer).setUint32(0, badLen >>> 0, false);
      let threwSize = false;
      try {
        parser.addData(hdr);
      } catch (err) {
        if (err instanceof FrameSizeError) threwSize = true;
        else throw err;
      }
      if (!threwSize) {
        throw new Error(`FrameParser failed to reject oversized length ${badLen >>> 0}`);
      }
    } else {
      // Streaming payload exceeding maxFrame + 512 bytes across chunks must enforce bounded buffer
      const declaredLen = maxFrame - rng.int(32);
      const hdr = new Uint8Array(4);
      new DataView(hdr.buffer).setUint32(0, declaredLen, false);
      const bodyAndExtra = rng.bytes(maxFrame + 512);
      const stream = Buffer.concat([hdr, bodyAndExtra]);
      let off = 0;
      try {
        while (off < stream.length) {
          const step = 128 + rng.int(512);
          parser.addData(stream.subarray(off, Math.min(stream.length, off + step)));
          if (parser.bufferedBytes > maxFrame + 4) {
            throw new Error(
              `FrameParser buffer overflow: ${parser.bufferedBytes} > ${maxFrame + 4}`
            );
          }
          off += step;
        }
      } catch (err) {
        if (!(err instanceof FrameSizeError)) throw err;
      }
    }
  }

  // 3. Webhook SSRF validator fuzzing (~15% of budget)
  const ssrfIters = Math.floor(totalIters * 0.15);
  let ssrfBlocked = 0;

  // Deterministic bypass-probe vectors that MUST ALL be rejected (non-null error)
  const mustBlockUrls = [
    'http://127.0.0.1/hook',
    'http://127.0.0.1./hook',
    'http://127.1/hook',
    'http://2130706433/hook',
    'http://0177.0.0.1/hook',
    'http://0x7f000001/hook',
    'http://0.0.0.0/hook',
    'http://10.0.0.1/hook',
    'http://172.16.0.1/hook',
    'http://192.168.1.1/hook',
    'http://169.254.169.254/latest/meta-data/',
    'http://100.64.0.1/hook',
    'http://100.100.100.200/latest/meta-data/',
    'http://192.0.2.1/hook',
    'http://198.51.100.1/hook',
    'http://203.0.113.1/hook',
    'http://192.88.99.1/hook',
    'http://198.18.0.1/hook',
    'http://224.0.0.1/hook',
    'http://240.0.0.1/hook',
    'http://localhost/hook',
    'http://localhost./hook',
    'http://sub.localhost/hook',
    'http://[::1]/hook',
    'http://[::]/hook',
    'http://[::ffff:127.0.0.1]/hook',
    'http://[::ffff:7f00:1]/hook',
    'http://[::ffff:169.254.169.254]/hook',
    'http://[fe80::1]/hook',
    'http://[fc00::1]/hook',
    'http://[fd12:3456::1]/hook',
    'http://[ff02::1]/hook',
    'http://[2001:db8::1]/hook',
    'http://[2001:0:4136:e378:8000:63bf:3fff:fdd2]/hook', // Teredo
    'http://[2002:7f00:0001::1]/hook', // 6to4 loopback
    'http://[64:ff9b::127.0.0.1]/hook', // NAT64 loopback
    'http://[64:ff9b:1::10.0.0.1]/hook', // NAT64 local-use
    'http://public.example.com@127.0.0.1/hook',
    'file:///etc/passwd',
    'gopher://127.0.0.1:6379/_INFO',
    'javascript:alert(1)',
    'http://metadata.google.internal/computeMetadata/v1/',
    'http://[fe80::1%25eth0]/hook',
    'http://127.0.0.1%0d%0a/hook',
    'http://[fd00:ec2::254]/latest/meta-data/',
    'http://[::ffff:0:127.0.0.1]/hook',
  ];
  for (const url of mustBlockUrls) {
    const err = validateWebhookUrl(url);
    if (err === null) {
      throw new Error(`SSRF BYPASS DETECTED: validateWebhookUrl("${url}") returned null!`);
    }
    ssrfBlocked++;
  }

  // Randomized private/reserved IPv4 & IPv6 generation
  for (let i = 0; i < ssrfIters; i++) {
    const pick = rng.int(5);
    if (pick === 0) {
      // Private IPv4 must always be blocked
      const octets = [
        [10, rng.int(256), rng.int(256), rng.int(256)],
        [127, rng.int(256), rng.int(256), rng.int(256)],
        [169, 254, rng.int(256), rng.int(256)],
        [172, 16 + rng.int(16), rng.int(256), rng.int(256)],
        [192, 168, rng.int(256), rng.int(256)],
        [100, 64 + rng.int(64), rng.int(256), rng.int(256)],
        [192, 0, 2, rng.int(256)],
        [198, 51, 100, rng.int(256)],
        [203, 0, 113, rng.int(256)],
      ][rng.int(9)];
      const ip = octets.join('.');
      if (validateWebhookIp(ip) === null) {
        throw new Error(`SSRF IPv4 BYPASS: validateWebhookIp("${ip}") returned null!`);
      }
      if (validateWebhookUrl(`https://${ip}/cb`) === null) {
        throw new Error(`SSRF URL BYPASS: validateWebhookUrl("https://${ip}/cb") returned null!`);
      }
      ssrfBlocked++;
    } else if (pick === 1) {
      // IPv4-mapped IPv6 of private IPv4 must always be blocked
      const ip = `::ffff:10.${rng.int(256)}.${rng.int(256)}.${rng.int(256)}`;
      if (validateWebhookIp(ip) === null) {
        throw new Error(`SSRF IPv6-mapped BYPASS: validateWebhookIp("${ip}") returned null!`);
      }
      ssrfBlocked++;
    } else if (pick === 2) {
      // Teredo (embedded private server/client IPv4) / 6to4 / NAT64 / ULA / Link-local / Documentation IPv6 must always be blocked
      const h = () => rng.int(0x10000).toString(16);
      const candidates = [
        `2001:0:0a00:${h()}:${h()}:${h()}:${h()}:${h()}`, // Teredo private server 10.0.x.x
        `2001:0:4136:e378:8000:63bf:80ff:fffe`, // Teredo obfuscated client 127.0.0.1 (^ 0xffff)
        `2001:0:4136:e378:8000:63bf:5601:5601`, // Teredo obfuscated client 169.254.169.254
        `2002:0a00:${h()}::${h()}`, // 6to4 10.x
        `64:ff9b::a9fe:a9fe`, // NAT64 IMDS
        `fd${rng.int(256).toString(16).padStart(2, '0')}:${h()}::${h()}`, // ULA
        `fe80::${h()}:${h()}`, // link-local
        `2001:db8:${h()}::${h()}`, // doc
      ];
      const ip = candidates[rng.int(candidates.length)];
      if (validateWebhookIp(ip) === null) {
        throw new Error(`SSRF IPv6 BYPASS: validateWebhookIp("${ip}") returned null!`);
      }
      ssrfBlocked++;
    } else if (pick === 3) {
      // Random mutated URL strings must NEVER throw uncaught exceptions
      const raw = Buffer.from(rng.bytes(1 + rng.int(80))).toString('latin1');
      const res = validateWebhookUrl(`https://${raw}/hook`);
      if (res !== null) ssrfBlocked++;
    } else {
      // Public routable IPv4/domain must stay allowed (zero false positives on real public webhooks)
      const pubIp = `93.184.${rng.int(256)}.${1 + rng.int(254)}`;
      if (validateWebhookIp(pubIp) !== null) {
        throw new Error(`SSRF FALSE POSITIVE on public IP "${pubIp}"`);
      }
    }
  }

  return {
    seed,
    msgpackIters: msgpackIters + 256,
    msgpackAccepted,
    msgpackRejected,
    frameIters,
    ssrfIters: ssrfIters + mustBlockUrls.length,
    ssrfBlocked,
    slowReconfirmedOps,
    elapsedMs: Math.round(performance.now() - start),
    maxSingleOpMs: Number(maxSingleOpMs.toFixed(2)),
  };
}

if (import.meta.main) {
  const iters = Number(Bun.env.FUZZ_ITERS ?? '100000');
  const seed = Number(Bun.env.FUZZ_SEED ?? '20261204');
  if (!Number.isSafeInteger(iters) || iters < 1) {
    console.error(`Invalid FUZZ_ITERS=${String(Bun.env.FUZZ_ITERS)}`);
    process.exit(1);
  }
  if (!Number.isSafeInteger(seed)) {
    console.error(`Invalid FUZZ_SEED=${String(Bun.env.FUZZ_SEED)}`);
    process.exit(1);
  }
  const summary = runProtocolFuzzCampaign(iters, seed);
  console.log(JSON.stringify({ ok: true, ...summary }, null, 2));
}

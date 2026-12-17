/**
 * HTTPS release resolution, manual redirect-scheme validation, and streaming
 * progress download for `bunqueue update`.
 */

import { createWriteStream } from 'node:fs';

export const DEFAULT_REPO = 'egeominotti/bunqueue';
export const DEFAULT_DOWNLOAD_BASE = `https://github.com/${DEFAULT_REPO}`;

const LOCAL_HTTP_RE = /^http:\/\/(127\.0\.0\.1|localhost)(:\d+)?(\/.*)?$/;
const TAG_FROM_URL_RE = /\/releases\/tag\/(v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?)(?:[/?#]|$)/;
const MAX_REDIRECTS = 5;
const MAX_ARCHIVE_BYTES = 256 * 1024 * 1024;
const MAX_TEXT_BYTES = 1 * 1024 * 1024;

function isPinnedGitHubHost(hostname: string): boolean {
  const host = hostname.toLowerCase();
  return (
    host === 'github.com' ||
    host.endsWith('.github.com') ||
    host === 'githubusercontent.com' ||
    host.endsWith('.githubusercontent.com')
  );
}

/** Enforce HTTPS except localhost/127.0.0.1 for local test servers. */
export function validateDownloadBase(baseUrl: string): string {
  const trimmed = baseUrl.trim().replace(/\/+$/, '');
  if (!trimmed.startsWith('https://') && !LOCAL_HTTP_RE.test(trimmed)) {
    throw new Error(`Refusing insecure download base URL: ${baseUrl} (HTTPS required)`);
  }
  return trimmed;
}

export function assertSafeHopUrl(url: string, allowLocalHttp: boolean, pinGitHub: boolean): void {
  if (url.startsWith('https://')) {
    if (pinGitHub) {
      const hostname = new URL(url).hostname;
      if (!isPinnedGitHubHost(hostname)) {
        throw new Error(`Refusing redirect to unpinned host: ${hostname}`);
      }
    }
    return;
  }
  if (allowLocalHttp && LOCAL_HTTP_RE.test(url)) return;
  throw new Error(`Refusing insecure redirect target URL: ${url} (HTTPS required)`);
}

async function fetchSafeRedirects(
  startUrl: string,
  opts: { method?: 'GET' | 'HEAD'; timeoutMs: number }
): Promise<{ response: Response; finalUrl: string }> {
  const allowLocalHttp = LOCAL_HTTP_RE.test(startUrl);
  const pinGitHub = startUrl.startsWith(`${DEFAULT_DOWNLOAD_BASE}/`);
  assertSafeHopUrl(startUrl, allowLocalHttp, pinGitHub);
  let currentUrl = startUrl;

  for (let hop = 0; hop <= MAX_REDIRECTS; hop++) {
    const res = await fetch(currentUrl, {
      method: opts.method ?? 'GET',
      redirect: 'manual',
      headers: { 'user-agent': 'bunqueue-updater' },
      signal: AbortSignal.timeout(opts.timeoutMs),
    });
    if (res.status >= 300 && res.status < 400) {
      const location = res.headers.get('location');
      await res.body?.cancel();
      if (!location) {
        throw new Error(`Redirect (${res.status}) without Location header from ${currentUrl}`);
      }
      const nextUrl = new URL(location, currentUrl).toString();
      assertSafeHopUrl(nextUrl, allowLocalHttp, pinGitHub);
      currentUrl = nextUrl;
      continue;
    }
    return { response: res, finalUrl: currentUrl };
  }
  throw new Error(`Too many redirects fetching ${startUrl}`);
}

/** Resolve the latest release tag via GitHub's `/releases/latest` redirect. */
export async function resolveLatestTag(downloadBase: string, timeoutMs = 15_000): Promise<string> {
  const base = validateDownloadBase(downloadBase);
  const url = `${base}/releases/latest`;
  const { response, finalUrl } = await fetchSafeRedirects(url, { method: 'HEAD', timeoutMs });
  await response.body?.cancel();
  if (!response.ok) {
    throw new Error(`Failed to resolve latest release from ${url} (HTTP ${response.status})`);
  }
  const match = TAG_FROM_URL_RE.exec(finalUrl);
  if (!match?.[1]) {
    throw new Error(`Could not resolve latest release tag from ${url} (pass --version X.Y.Z)`);
  }
  return match[1];
}

export function formatBytes(bytes: number): string {
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${bytes} B`;
}

function renderProgressBar(
  received: number,
  total: number,
  elapsedSec: number,
  accent: string
): string {
  const speed = elapsedSec > 0.05 ? `${formatBytes(received / elapsedSec)}/s` : '...';
  const width = 26;
  if (total > 0) {
    const ratio = Math.min(1, received / total);
    const filled = Math.round(ratio * width);
    const bar = `${'█'.repeat(filled)}${'░'.repeat(width - filled)}`;
    const pct = String(Math.round(ratio * 100)).padStart(3, ' ');
    const barStyled = accent ? `${accent}${bar}\x1b[0m` : bar;
    return `\r  [${barStyled}] ${pct}%  ${formatBytes(received)} / ${formatBytes(total)}  ${speed}   `;
  }
  return `\r  Downloading ${formatBytes(received)} (${speed})   `;
}

export async function downloadFileWithProgress(
  url: string,
  destPath: string,
  opts: {
    showProgress: boolean;
    accent?: string;
    write?: (chunk: string) => void;
    timeoutMs?: number;
  }
): Promise<{ bytes: number; elapsedMs: number }> {
  const started = performance.now();
  const { response: res } = await fetchSafeRedirects(url, {
    method: 'GET',
    timeoutMs: opts.timeoutMs ?? 300_000,
  });
  if (!res.ok || !res.body) {
    await res.body?.cancel();
    throw new Error(`Download failed (${res.status}): ${url}`);
  }
  const total = Number.parseInt(res.headers.get('content-length') ?? '0', 10) || 0;
  const writer = createWriteStream(destPath, { mode: 0o600 });
  const emit = opts.write ?? ((s: string) => process.stdout.write(s));
  const accent = opts.accent ?? '';
  let received = 0;
  let lastRender = 0;
  let streamError: Error | null = null;
  let rejectPending: ((err: Error) => void) | null = null;

  writer.on('error', (err) => {
    streamError = err;
    rejectPending?.(err);
    rejectPending = null;
  });

  const reader = res.body.getReader();
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (streamError) throw streamError;
      received += value.byteLength;
      if (received > MAX_ARCHIVE_BYTES) {
        throw new Error(
          `Downloaded archive exceeds maximum allowed size (${MAX_ARCHIVE_BYTES} bytes)`
        );
      }
      if (!writer.write(value)) {
        await new Promise<void>((resolveDrain, reject) => {
          if (streamError) {
            reject(streamError);
            return;
          }
          rejectPending = reject;
          writer.once('drain', () => {
            rejectPending = null;
            resolveDrain();
          });
        });
      }
      if (opts.showProgress) {
        const now = performance.now();
        if (now - lastRender >= 80) {
          lastRender = now;
          emit(renderProgressBar(received, total, (now - started) / 1000, accent));
        }
      }
    }
    if (streamError) throw streamError;
    await new Promise<void>((resolveDone, rejectDone) => {
      rejectPending = rejectDone;
      writer.end((err?: Error | null) => {
        rejectPending = null;
        if (err) rejectDone(err);
        else resolveDone();
      });
    });
  } catch (err) {
    reader.cancel().catch(() => {});
    writer.destroy();
    throw err;
  }

  const elapsedMs = performance.now() - started;
  if (opts.showProgress) {
    emit(renderProgressBar(received, total || received, elapsedMs / 1000, accent) + '\n');
  }
  return { bytes: received, elapsedMs };
}

export async function downloadText(url: string, timeoutMs = 30_000): Promise<string> {
  const { response: res } = await fetchSafeRedirects(url, { method: 'GET', timeoutMs });
  if (!res.ok || !res.body) {
    await res.body?.cancel();
    throw new Error(`Download failed (${res.status}): ${url}`);
  }
  const reader = res.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > MAX_TEXT_BYTES) {
        await reader.cancel().catch(() => {});
        throw new Error(
          `Downloaded metadata exceeds maximum allowed size (${MAX_TEXT_BYTES} bytes)`
        );
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  return new TextDecoder().decode(Buffer.concat(chunks, total));
}

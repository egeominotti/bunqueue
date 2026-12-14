import type { JobId } from '../../domain/types/job';

const CLIENT_RELEASE_SESSION_MIN_TTL_MS = 120_000;
const MAX_CLIENT_RELEASE_SESSIONS = 10_000;

export interface ClientReleaseSession {
  readonly leases: Map<JobId, string>;
  readonly createdAt: number;
  released: number;
  inFlight: Promise<number> | null;
}

export interface ClientReleaseDeps {
  readonly clientJobs: Map<string, Set<JobId>>;
  readonly activeTokens: Map<JobId, string>;
  readonly lockTimeoutMs?: number;
  tokenFor(id: JobId): string | null;
  forgetToken?(id: JobId): void;
  unregisterClientJob(clientId: string, id: JobId): void;
  releaseClientLease(id: JobId, token: string): Promise<boolean>;
  refreshJob(id: JobId, queueHint?: string, notify?: boolean): Promise<void>;
}

function ttlMs(lockTimeoutMs?: number): number {
  if (typeof lockTimeoutMs === 'number' && Number.isFinite(lockTimeoutMs) && lockTimeoutMs > 0) {
    return Math.max(lockTimeoutMs * 2, CLIENT_RELEASE_SESSION_MIN_TTL_MS);
  }
  return CLIENT_RELEASE_SESSION_MIN_TTL_MS;
}

function pruneSessions(
  sessions: Map<string, ClientReleaseSession>,
  now: number,
  lockTimeoutMs?: number
): void {
  if (sessions.size === 0) return;
  const cutoff = now - ttlMs(lockTimeoutMs);
  for (const [id, session] of sessions) {
    if (session.createdAt > cutoff) break;
    if (session.inFlight === null) sessions.delete(id);
  }
  if (sessions.size < MAX_CLIENT_RELEASE_SESSIONS) return;
  for (const [id, session] of sessions) {
    if (sessions.size < MAX_CLIENT_RELEASE_SESSIONS) break;
    if (session.inFlight === null) sessions.delete(id);
  }
}

export function clearIdleClientReleaseSession(
  sessions: Map<string, ClientReleaseSession>,
  clientId: string,
  session: ClientReleaseSession
): void {
  if (sessions.get(clientId) === session && session.inFlight === null) {
    sessions.delete(clientId);
  }
}

export function getOrCreateClientReleaseSession(
  sessions: Map<string, ClientReleaseSession>,
  clientId: string,
  deps: ClientReleaseDeps
): ClientReleaseSession | null {
  const now = Date.now();
  pruneSessions(sessions, now, deps.lockTimeoutMs);
  const current = sessions.get(clientId);
  if (current) return current;
  const leases = new Map<JobId, string>();
  for (const id of deps.clientJobs.get(clientId) ?? []) {
    const token = deps.tokenFor(id);
    if (token) leases.set(id, token);
    else deps.unregisterClientJob(clientId, id);
  }
  if (deps.clientJobs.get(clientId)?.size === 0) deps.clientJobs.delete(clientId);
  if (leases.size === 0) return null;
  const session: ClientReleaseSession = { leases, createdAt: now, released: 0, inFlight: null };
  sessions.set(clientId, session);
  return session;
}

async function releaseSession(
  sessions: Map<string, ClientReleaseSession>,
  clientId: string,
  session: ClientReleaseSession,
  deps: ClientReleaseDeps
): Promise<number> {
  for (const [id, token] of [...session.leases]) {
    const released = await deps.releaseClientLease(id, token);
    session.leases.delete(id);
    deps.unregisterClientJob(clientId, id);
    if (deps.activeTokens.get(id) === token) {
      if (deps.forgetToken) deps.forgetToken(id);
      else deps.activeTokens.delete(id);
    }
    if (released) session.released++;
    await deps.refreshJob(id, undefined, released);
  }
  if (session.leases.size === 0) sessions.delete(clientId);
  return session.released;
}

export async function runClientReleaseSession(
  sessions: Map<string, ClientReleaseSession>,
  clientId: string,
  deps: ClientReleaseDeps
): Promise<number> {
  const session = getOrCreateClientReleaseSession(sessions, clientId, deps);
  if (!session) return 0;
  if (session.inFlight) return await session.inFlight;
  const attempt = releaseSession(sessions, clientId, session, deps).finally(() => {
    if (session.inFlight === attempt) session.inFlight = null;
  });
  session.inFlight = attempt;
  return await attempt;
}

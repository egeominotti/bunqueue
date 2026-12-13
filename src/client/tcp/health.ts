/**
 * TCP Health Tracker
 * Monitors connection health with ping and latency tracking
 */

import { safeInterval, type SafeTimer } from '../../shared/timers';
import type { ConnectionHealth } from './types';

/** Health tracker configuration */
export interface HealthConfig {
  pingInterval: number;
  maxPingFailures: number;
  /**
   * Consecutive command timeouts before the link is concluded dead (0 = off).
   * Optional for backward compatibility; defaults to 3 when omitted.
   */
  maxCommandTimeouts?: number;
}

/** Default consecutive command-timeout threshold when not configured. */
const DEFAULT_MAX_COMMAND_TIMEOUTS = 3;

/**
 * Tracks connection health metrics
 */
export class HealthTracker {
  private static readonly MAX_LATENCY_HISTORY = 10;
  private consecutivePingFailures = 0;
  private consecutiveCommandTimeouts = 0;
  private lastSuccessAt: number | null = null;
  private lastErrorAt: number | null = null;
  private connectedAt: number | null = null;
  private totalCommands = 0;
  private totalErrors = 0;
  private readonly latencyRing = new Float64Array(HealthTracker.MAX_LATENCY_HISTORY);
  private latencyIdx = 0;
  private latencyCount = 0;
  private latencySum = 0;
  private pingTimer: SafeTimer | null = null;
  private pingInFlight = false;
  private pingRunId = 0;

  constructor(private readonly config: HealthConfig) {}

  /** Record successful command */
  recordSuccess(latencyMs: number, countCommand = true, now = Date.now()): void {
    this.lastSuccessAt = now;
    if (countCommand) this.totalCommands++;
    // A real response proves the link is alive: the prior timeouts were not a
    // sustained run, so reset the dead-link counter ("consecutive" must mean it).
    this.consecutiveCommandTimeouts = 0;
    this.recordLatency(latencyMs);
  }

  /** Record command error */
  recordError(): void {
    this.lastErrorAt = Date.now();
    this.totalErrors++;
  }

  /** Record command sent (for total count) */
  recordCommandSent(): void {
    this.totalCommands++;
  }

  /** Record connection established */
  recordConnected(): void {
    this.connectedAt = performance.now();
    this.consecutivePingFailures = 0;
    this.consecutiveCommandTimeouts = 0;
  }

  /** Record ping success */
  recordPingSuccess(latencyMs: number): void {
    // A successful ping is also proof the link is alive — clear both suspicions.
    this.consecutivePingFailures = 0;
    this.consecutiveCommandTimeouts = 0;
    this.recordLatency(latencyMs);
  }

  /** Record ping failure, returns true if max failures reached */
  recordPingFailure(): boolean {
    this.consecutivePingFailures++;
    this.lastErrorAt = Date.now();
    this.totalErrors++;
    return this.consecutivePingFailures >= this.config.maxPingFailures;
  }

  /**
   * Record a command timeout. Returns true when the configured consecutive
   * threshold is reached (and the feature is enabled), signalling the caller to
   * force a reconnect. Any intervening success resets the counter, so this only
   * fires on a sustained run of timeouts — the signature of a dead/half-open
   * socket where writes succeed but no response ever comes back.
   */
  recordCommandTimeout(): boolean {
    const max = this.config.maxCommandTimeouts ?? DEFAULT_MAX_COMMAND_TIMEOUTS;
    if (max <= 0) return false;
    this.consecutiveCommandTimeouts++;
    return this.consecutiveCommandTimeouts >= max;
  }

  /** Get current health metrics */
  getHealth(state: 'connected' | 'connecting' | 'disconnected' | 'closed'): ConnectionHealth {
    const avgLatency = this.latencyCount > 0 ? this.latencySum / this.latencyCount : 0;

    return {
      healthy: state === 'connected' && this.consecutivePingFailures < this.config.maxPingFailures,
      state,
      lastSuccessAt: this.lastSuccessAt,
      lastErrorAt: this.lastErrorAt,
      avgLatencyMs: Math.round(avgLatency * 100) / 100,
      consecutivePingFailures: this.consecutivePingFailures,
      consecutiveCommandTimeouts: this.consecutiveCommandTimeouts,
      totalCommands: this.totalCommands,
      totalErrors: this.totalErrors,
      uptimeMs: this.connectedAt !== null ? Math.max(0, performance.now() - this.connectedAt) : 0,
    };
  }

  /**
   * Start ping timer. 0 disables the ping, and so does anything not above 0 (NaN
   * included, which TcpClient rejects at construction), so no value can arm a spin.
   * `safeInterval` honours a period above 2^31 - 1 ms and arms nothing for Infinity.
   */
  startPing(pingFn: () => Promise<void>): void {
    if (!(this.config.pingInterval > 0)) return;
    this.stopPing();
    this.pingTimer = safeInterval(() => {
      if (this.pingInFlight) return;
      this.pingInFlight = true;
      const runId = ++this.pingRunId;
      void pingFn().finally(() => {
        if (runId === this.pingRunId) this.pingInFlight = false;
      });
    }, this.config.pingInterval);
  }

  /** Stop ping timer */
  stopPing(): void {
    this.pingRunId++;
    this.pingInFlight = false;
    if (this.pingTimer) {
      this.pingTimer.clear();
      this.pingTimer = null;
    }
  }

  /** Record latency for averaging */
  private recordLatency(latencyMs: number): void {
    const max = HealthTracker.MAX_LATENCY_HISTORY;
    if (this.latencyCount < max) {
      this.latencyRing[this.latencyIdx] = latencyMs;
      this.latencySum += latencyMs;
      this.latencyCount++;
    } else {
      this.latencySum += latencyMs - this.latencyRing[this.latencyIdx];
      this.latencyRing[this.latencyIdx] = latencyMs;
    }
    this.latencyIdx = (this.latencyIdx + 1) % max;
  }
}

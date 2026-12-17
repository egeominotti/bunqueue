/**
 * Bunqueue — Job TTL (Time To Live)
 * Expire unprocessed jobs based on configurable TTL.
 */

import type { JobTtlConfig } from './types';

export class TtlChecker {
  private defaultTtl: number;
  private readonly perName: Record<string, number>;

  constructor(config: JobTtlConfig) {
    this.defaultTtl = config.defaultTtl ?? 0;
    this.perName = Object.create(null) as Record<string, number>;
    if (config.perName) {
      for (const [name, ttlMs] of Object.entries(config.perName)) {
        this.perName[name] = ttlMs;
      }
    }
  }

  /** Get TTL for a specific job name */
  getTtl(jobName: string): number {
    return this.perName[jobName] ?? this.defaultTtl;
  }

  /** Check if a job has expired */
  isExpired(jobName: string, jobTimestamp: number): boolean {
    const ttl = this.getTtl(jobName);
    if (ttl <= 0) return false;
    return Date.now() - jobTimestamp > ttl;
  }

  /** Set default TTL */
  setDefaultTtl(ttlMs: number): void {
    this.defaultTtl = ttlMs;
  }

  /** Set TTL for a specific job name */
  setNameTtl(jobName: string, ttlMs: number): void {
    this.perName[jobName] = ttlMs;
  }
}

import {
  DelayedError,
  RateLimitError,
  UnrecoverableError,
  WaitingChildrenError,
  WaitingError,
} from '../../errors';
import type { SandboxControlFlowKind } from '../types';

export interface FailDetails {
  readonly errorName?: string;
  readonly stack?: string;
  readonly unrecoverable?: boolean;
  readonly controlFlow?: SandboxControlFlowKind;
}

/** Construct a typed Error from sandbox IPC metadata, preserving control-flow, UnrecoverableError, name, and stack. */
export function buildFailureError(error: string, details?: FailDetails): Error {
  let failErr: Error;
  if (details?.controlFlow === 'delayed' || details?.errorName === 'DelayedError') {
    failErr = new DelayedError(error);
  } else if (details?.controlFlow === 'rateLimit' || details?.errorName === 'RateLimitError') {
    failErr = new RateLimitError(error);
  } else if (details?.controlFlow === 'waiting' || details?.errorName === 'WaitingError') {
    failErr = new WaitingError(error);
  } else if (
    details?.controlFlow === 'waitingChildren' ||
    details?.errorName === 'WaitingChildrenError'
  ) {
    failErr = new WaitingChildrenError(error);
  } else if (details?.unrecoverable === true || details?.errorName === 'UnrecoverableError') {
    failErr = new UnrecoverableError(error);
  } else {
    failErr = new Error(error);
    if (details?.errorName) failErr.name = details.errorName;
  }
  if (details?.stack) failErr.stack = details.stack;
  return failErr;
}

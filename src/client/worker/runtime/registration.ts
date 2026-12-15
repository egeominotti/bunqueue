/**
 * TCP worker registration and heartbeat helpers for WorkerExecution.
 * Pins RegisterWorker / Heartbeat / UnregisterWorker to the pool's primary socket
 * with generation fencing so disconnect/reconnect races never produce stale state.
 */

import type { EventEmitter } from 'node:events';
import { safeHostname } from '../../../shared/hostname';
import { assertTcpOk } from '../../flowJobTypes';
import { sendOnPrimaryConnection } from '../../tcp/poolControl';
import { safeEmitWorkerError } from '../safeEmit';
import type { TcpConnection } from '../types';

export interface WorkerRegistrationState {
  generation: number;
  registeringGeneration: number;
  heartbeatInFlight: boolean;
}

// Stored out-of-band so WorkerState's constructor (which calls run() -> registerWithServer()
// before subclass ES2022 class field initializers execute) shares one canonical state object
// with WorkerExecution without useDefineForClassFields resetting it after super().
const workerRegistrationStates = new WeakMap<object, WorkerRegistrationState>();

export function getWorkerRegistrationState(worker: object): WorkerRegistrationState {
  let state = workerRegistrationStates.get(worker);
  if (!state) {
    state = { generation: 0, registeringGeneration: -1, heartbeatInFlight: false };
    workerRegistrationStates.set(worker, state);
  }
  return state;
}

export interface WorkerRegistrationHost {
  readonly emitter: EventEmitter;
  readonly tcp: TcpConnection;
  readonly workerId: string;
  readonly workerName: string;
  readonly queueKey: string;
  readonly concurrency: number;
  readonly startedAt: number;
  readonly isClosedOrClosing: () => boolean;
  readonly isOwnCloseRejection: (error: unknown) => boolean;
  readonly isRegistered: () => boolean;
  readonly setRegistered: (value: boolean) => void;
  readonly getStats: () => { activeJobs: number; processed: number; failed: number };
}

export function registerWorkerOnPrimary(
  state: WorkerRegistrationState,
  host: WorkerRegistrationHost
): void {
  const gen = state.generation;
  if (host.isRegistered() || state.registeringGeneration === gen) return;
  state.registeringGeneration = gen;
  void sendOnPrimaryConnection(host.tcp, {
    cmd: 'RegisterWorker',
    name: host.workerName,
    queues: [host.queueKey],
    concurrency: host.concurrency,
    workerId: host.workerId,
    hostname: safeHostname(),
    pid: process.pid,
    startedAt: host.startedAt,
  })
    .then((response) => {
      assertTcpOk(response, 'RegisterWorker');
      if (host.isClosedOrClosing()) {
        void sendOnPrimaryConnection(host.tcp, {
          cmd: 'UnregisterWorker',
          workerId: host.workerId,
        }).catch(() => {});
        return;
      }
      if (gen === state.generation) host.setRegistered(true);
    })
    .catch((errorValue: unknown) => {
      if (gen !== state.generation || host.isOwnCloseRejection(errorValue)) return;
      const error = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
      safeEmitWorkerError(host.emitter, Object.assign(error, { context: 'worker-register' }));
    })
    .finally(() => {
      if (state.registeringGeneration === gen) state.registeringGeneration = -1;
    });
}

export function sendWorkerHeartbeatOnPrimary(
  state: WorkerRegistrationState,
  host: WorkerRegistrationHost
): void {
  if (state.heartbeatInFlight) return;
  state.heartbeatInFlight = true;
  const gen = state.generation;
  const stats = host.getStats();
  void sendOnPrimaryConnection(host.tcp, {
    cmd: 'Heartbeat',
    id: host.workerId,
    activeJobs: stats.activeJobs,
    processed: stats.processed,
    failed: stats.failed,
  })
    .then((response) => {
      if (gen === state.generation && !host.isClosedOrClosing()) {
        assertTcpOk(response, 'Heartbeat');
      }
    })
    .catch((errorValue: unknown) => {
      if (
        gen !== state.generation ||
        host.isClosedOrClosing() ||
        host.isOwnCloseRejection(errorValue)
      ) {
        return;
      }
      const error = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
      safeEmitWorkerError(host.emitter, Object.assign(error, { context: 'worker-heartbeat' }));
    })
    .finally(() => {
      state.heartbeatInFlight = false;
    });
}

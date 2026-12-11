/** Public Worker façade. Runtime implementation lives in worker/runtime/. */
import { WorkerExecution } from './runtime/execution';
import { RateLimitError } from '../errors';

export class Worker<T = unknown, R = unknown, N extends string = string> extends WorkerExecution<
  T,
  R,
  N
> {
  static RateLimitError(): RateLimitError {
    return new RateLimitError();
  }
}

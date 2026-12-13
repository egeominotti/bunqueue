/** Exception hierarchy for the bunqueue cross-runtime SDK (canonical identity). */
export {
  AuthError,
  BunqueueError,
  CommandError,
  CommandTimeoutError,
  ConnectionClosedError,
  isUnrecoverableError,
  SerializationError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
} from '../../../src/client/errors.js';

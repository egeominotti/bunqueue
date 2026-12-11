/**
 * Shared zod field schemas for MCP tool inputs.
 *
 * The numeric bounds mirror the broker's job-option validation (TCP protocol and
 * atomic flows), so a call rejected over TCP is rejected the same way in embedded
 * mode instead of silently creating a job the broker would refuse. Fields the broker
 * does not bound (custom ids, deduplication, tags, lock owner/TTL) get an MCP-side
 * bound, applied identically in both modes because zod runs before either backend.
 */

import { z } from 'zod';
import { MAX_BACKOFF_DELAY } from '../../domain/job/constants';
import { isWellFormedJobId } from '../../domain/job/ids';

const MAX_PRIORITY = 1_000_000;
const MAX_DELAY_MS = 365 * 24 * 60 * 60 * 1000;
const MAX_ATTEMPTS = 1000;
/** Bound of `timeout` and `stallTimeout` in the broker's validateJobOptions (24 hours). */
const MAX_PROCESSING_MS = 24 * 60 * 60 * 1000;
/** Bound of a job id in the broker's atomic-flow validation, reused for every custom id. */
const MAX_ID_LENGTH = 1024;
const MAX_TAG_LENGTH = 256;
const MIN_LOCK_MS = 1000;
const MAX_FIELD_CACHE = 64;

function memoByDescription<T>(build: (description: string) => T): (description: string) => T {
  const cache = new Map<string, T>();
  return (description: string) => {
    let field = cache.get(description);
    if (!field) {
      field = build(description);
      if (cache.size < MAX_FIELD_CACHE) cache.set(description, field);
    }
    return field;
  };
}

const buildQueueField = memoByDescription((description) => z.string().min(1).describe(description));
const buildJobNameField = memoByDescription((description) =>
  z.string().min(1).describe(description)
);
const buildPriorityField = memoByDescription((description) =>
  z.number().int().min(-MAX_PRIORITY).max(MAX_PRIORITY).describe(description)
);
const buildDelayField = memoByDescription((description) =>
  z.number().min(0).max(MAX_DELAY_MS).describe(description)
);
const buildJobDelayField = memoByDescription((description) =>
  z.number().max(MAX_DELAY_MS).describe(description)
);
const buildAttemptsField = memoByDescription((description) =>
  z.number().int().min(1).max(MAX_ATTEMPTS).describe(description)
);

/** A queue name: never empty (an empty name would silently create a queue named ""). */
export function queueField(description = 'Queue name') {
  return buildQueueField(description);
}

/** A job name/type: never empty. */
export function jobNameField(description = 'Job name/type') {
  return buildJobNameField(description);
}

/** Job priority: an integer within the broker's accepted range. */
export function priorityField(description = 'Priority (higher = processed first)') {
  return buildPriorityField(description);
}

/** A new delay for an existing job (move to delayed, change delay), in ms: 0 to one year. */
export function delayField(description = 'Delay in milliseconds before processing') {
  return buildDelayField(description);
}

/**
 * The `delay` option of a job being added, in ms: at most one year (this tool's own
 * limit). A negative delay (a run time already in the past) is accepted: the job is ready
 * at once with that past run time, as the broker stores it.
 */
export function jobDelayField(
  description = 'Delay in milliseconds before processing (a negative delay makes the job ready at once)'
) {
  return buildJobDelayField(description);
}

/** Maximum attempts: an integer of at least 1. */
export function attemptsField(description = 'Max attempts, including the first (default: 3)') {
  return buildAttemptsField(description);
}

const BACKOFF_MS = z.number().min(0).max(MAX_BACKOFF_DELAY);
const BACKOFF_FIELD = z
  .union([
    BACKOFF_MS,
    z.object({
      type: z
        .string()
        .refine((s) => s.trim().length > 0, { message: 'backoff.type must be a non-empty string' }),
      delay: BACKOFF_MS.optional().describe('Base delay in ms'),
      maxDelay: BACKOFF_MS.optional().describe('Cap of one retry delay in ms (default: 1 hour)'),
      jitter: z.number().min(0).max(1).optional().describe('BullMQ jitter fraction in [0, 1]'),
    }),
  ])
  .describe(
    'Retry backoff in ms: a number is an exponential base (retry n waits about base × 2^n, capped at 1 hour; default 1000), or { type, delay?, maxDelay?, jitter? }'
  );

/** Retry backoff: a base delay, or an explicit fixed/exponential strategy. */
export function backoffField() {
  return BACKOFF_FIELD;
}

const TIMEOUT_FIELD = z
  .number()
  .min(0)
  .max(MAX_PROCESSING_MS)
  .describe('Processing timeout in ms; an attempt that runs longer fails and is retried');

/** Processing timeout of an active job (0 to 24 hours). */
export function timeoutField() {
  return TIMEOUT_FIELD;
}

const STALL_TIMEOUT_FIELD = z
  .number()
  .min(0)
  .max(MAX_PROCESSING_MS)
  .describe(
    'Ms without a heartbeat before this active job counts as stalled (default: server setting)'
  );

/** Per-job stall window (0 to 24 hours). */
export function stallTimeoutField() {
  return STALL_TIMEOUT_FIELD;
}

/**
 * An identifier string: 1 to 1024 characters of well-formed Unicode. A lone surrogate
 * would be rejected by the embedded engine but rewritten to U+FFFD on the TCP wire, so
 * it is refused here for both modes.
 */
const IDENTIFIER_FIELD = z
  .string()
  .min(1)
  .max(MAX_ID_LENGTH)
  .refine(isWellFormedJobId, { message: 'must be well-formed Unicode' });

const buildCustomJobIdField = memoByDescription((description) =>
  IDENTIFIER_FIELD.describe(description)
);

/** A custom job id: it becomes the job's own id. */
export function customJobIdField(description: string) {
  return buildCustomJobIdField(description);
}

const DEDUPLICATION_FIELD = z
  .object({
    id: IDENTIFIER_FIELD.describe('Deduplication key (scoped to the queue)'),
    ttl: z
      .number()
      .min(1)
      .max(MAX_DELAY_MS)
      .optional()
      .describe('Key lifetime in ms (default: until its job finishes)'),
    extend: z
      .boolean()
      .optional()
      .describe('Restart the ttl on a duplicate of a waiting or delayed job (requires ttl)'),
    replace: z
      .boolean()
      .optional()
      .describe('Add this job anyway and remove a waiting or delayed holder of the key'),
  })
  .refine((dedup) => !dedup.extend || dedup.ttl !== undefined, {
    message: 'deduplication.extend requires deduplication.ttl',
  })
  .describe(
    'Deduplicate within the queue: while the job holding the key is pending or active, an add with the same key returns its id'
  );

/** Unique-key deduplication within a queue. */
export function deduplicationField() {
  return DEDUPLICATION_FIELD;
}

const TAGS_FIELD = z
  .array(
    z
      .string()
      .max(MAX_TAG_LENGTH)
      .refine(isWellFormedJobId, { message: 'must be well-formed Unicode' })
  )
  .describe('Labels stored on the job');

/** Free-form labels stored on the job. */
export function tagsField() {
  return TAGS_FIELD;
}

const buildKeepJobsField = memoByDescription((description) =>
  z
    .union([
      z.boolean(),
      z.number().int().min(-1),
      z.object({
        age: z.number().min(0).optional().describe('Keep finished jobs up to this age in seconds'),
        count: z.number().int().min(-1).optional().describe('Keep at most this many finished jobs'),
        limit: z
          .number()
          .int()
          .min(1)
          .optional()
          .describe('Maximum finished jobs pruned per completion/failure (default: 1000)'),
      }),
    ])
    .describe(description)
);

/** BullMQ-compatible retention policy: boolean, integer >= -1, or { age?, count?, limit? }. */
export function keepJobsField(description: string) {
  return buildKeepJobsField(description);
}

const JOB_OPTIONS_SHAPE = {
  priority: priorityField().optional(),
  delay: jobDelayField().optional(),
  attempts: attemptsField().optional(),
  backoff: backoffField().optional(),
  timeout: timeoutField().optional(),
  jobId: customJobIdField(
    'Custom job id (server-wide). Idempotent: while that job is unfinished, adding it again returns the same id'
  ).optional(),
  deduplication: deduplicationField().optional(),
  removeOnComplete: keepJobsField(
    'Retention policy on completion: boolean, max count (0 = immediate), or { age?, count?, limit? }'
  ).optional(),
  removeOnFail: keepJobsField(
    'Retention policy on final failure: boolean, max count (0 = immediate), or { age?, count?, limit? }'
  ).optional(),
  durable: z
    .boolean()
    .optional()
    .describe('Write to disk before returning, bypassing the 10 ms write buffer'),
  lifo: z.boolean().optional().describe('Run before older ready jobs of the same priority'),
  tags: tagsField().optional(),
  stallTimeout: stallTimeoutField().optional(),
};

/**
 * Add options shared by bunqueue_add_job and every item of bunqueue_add_jobs_bulk.
 * Both backends map each field to the same engine input (src/mcp/backend/jobOptions.ts).
 */
export function jobOptionsShape() {
  return JOB_OPTIONS_SHAPE;
}

const LOCK_OWNER_FIELD = z
  .string()
  .min(1)
  .max(MAX_TAG_LENGTH)
  .describe(
    'Lock owner: pulled jobs are locked and returned with a token that ack, fail and heartbeat must pass'
  );

/** Lock owner for a manual pull: setting it makes the broker issue a lock token. */
export function lockOwnerField() {
  return LOCK_OWNER_FIELD;
}

const buildLockTtlField = memoByDescription((description) =>
  z.number().min(MIN_LOCK_MS).max(MAX_PROCESSING_MS).describe(description)
);
const buildLockTokenField = memoByDescription((description) =>
  z.string().min(1).describe(description)
);

/** A lock lifetime in ms (1 second to 24 hours): pull lockTtl and extend_lock duration. */
export function lockTtlField(description = 'Lock lifetime in ms (default: 30000; requires owner)') {
  return buildLockTtlField(description);
}

/** A lock token returned by a pull with an owner. */
export function lockTokenField(description: string) {
  return buildLockTokenField(description);
}

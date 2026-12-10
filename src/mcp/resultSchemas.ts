/** Public schemas for the structured envelope and common legacy payloads. */
import { z } from 'zod';
import {
  objectFromShape,
  type AnySchema,
  type ZodRawShapeCompat,
} from '@modelcontextprotocol/sdk/server/zod-compat.js';

export const ERROR_CODES = [
  'not_found',
  'invalid_input',
  'rejected_transition',
  'cancelled',
  'backend_unavailable',
  'provider_unavailable',
  'confirmation_required',
  'unknown',
] as const;
export type ToolErrorCode = (typeof ERROR_CODES)[number];

const object = z.record(z.string(), z.unknown());
const legacyError = z.object({ error: z.string() }).passthrough();
const counts = z
  .object({
    waiting: z.number(),
    prioritized: z.number(),
    delayed: z.number(),
    active: z.number(),
    completed: z.number(),
    failed: z.number(),
    paused: z.number(),
    'waiting-children': z.number(),
  })
  .passthrough();
const booleanResult = z.object({ success: z.boolean() }).passthrough();
const booleanTools = new Set(
  [
    'cancel_job',
    'promote_job',
    'update_progress',
    'update_job_data',
    'change_job_priority',
    'move_to_delayed',
    'discard_job',
    'change_delay',
    'add_job_log',
    'remove_webhook',
    'set_webhook_enabled',
    'delete_cron',
    'unregister_worker',
    'worker_heartbeat',
    'job_heartbeat',
    'extend_lock',
    'unregister_handler',
  ].map((name) => `bunqueue_${name}`)
);

const booleanData = z.union([booleanResult, legacyError]);
const addJobData = z.union([z.object({ jobId: z.string() }).passthrough(), legacyError]);
const countsData = z.union([counts, legacyError]);
const jobStateData = z.union([
  z.object({ jobId: z.string(), state: z.string() }).passthrough(),
  legacyError,
]);
const waitForJobData = z.union([
  z.object({ jobId: z.string(), completed: z.boolean() }).passthrough(),
  legacyError,
]);
const prometheusData = z.union([z.object({ text: z.string() }), legacyError]);
const genericData = z.union([
  z.union([object, z.array(z.unknown()), z.string(), z.number(), z.boolean(), z.null()]),
  legacyError,
]);

const outcomeSchema = z.enum(['success', 'not_applied', 'confirmation_required', 'error']);
const errorSchema = z
  .object({
    code: z.enum(ERROR_CODES),
    message: z.string(),
    retryable: z.boolean(),
    outcomeUncertain: z.boolean().optional(),
  })
  .optional();
const suggestedActionSchema = z.string().optional();

function dataSchema(name: string): z.ZodTypeAny {
  if (booleanTools.has(name)) return booleanData;
  if (name === 'bunqueue_add_job') return addJobData;
  if (name === 'bunqueue_get_job_counts' || name === 'bunqueue_get_queue_stats') return countsData;
  if (name === 'bunqueue_get_job_state') return jobStateData;
  if (name === 'bunqueue_wait_for_job') return waitForJobData;
  if (name === 'bunqueue_get_prometheus_metrics') return prometheusData;
  return genericData;
}

function buildResultSchemaShape(name: string) {
  return {
    outcome: outcomeSchema,
    data: dataSchema(name),
    error: errorSchema,
    suggestedAction: suggestedActionSchema,
  };
}

export type ResultSchemaShape = ReturnType<typeof buildResultSchemaShape>;

const MAX_CACHED_SHAPES = 512;
const resultShapeCache = new Map<string, ResultSchemaShape>();
const resultObjectCache = new Map<string, AnySchema>();

export function resultSchemaShape(name: string): ResultSchemaShape {
  const cached = resultShapeCache.get(name);
  if (cached) return cached;
  const shape = buildResultSchemaShape(name);
  if (resultShapeCache.size < MAX_CACHED_SHAPES) {
    resultShapeCache.set(name, shape);
  }
  return shape;
}

export function resultObjectSchema(name: string): AnySchema {
  const cached = resultObjectCache.get(name);
  if (cached) return cached;
  const obj = objectFromShape(resultSchemaShape(name) as unknown as ZodRawShapeCompat);
  if (resultObjectCache.size < MAX_CACHED_SHAPES) {
    resultObjectCache.set(name, obj);
  }
  return obj;
}

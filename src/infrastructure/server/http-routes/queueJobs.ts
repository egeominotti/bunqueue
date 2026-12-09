import { handleCommand } from '../handler';
import { jsonResponse, parseJsonBody } from '../httpEndpoints';
import { MAX_BATCH_COMMAND_ITEMS } from '../tcp/constants';
import type { HandlerContext } from '../types';

const RE_QUEUE_JOBS = /^\/queues\/([^/]+)\/jobs$/;
const RE_QUEUE_JOBS_BULK = /^\/queues\/([^/]+)\/jobs\/bulk$/;
const RE_QUEUE_JOBS_PULL_BATCH = /^\/queues\/([^/]+)\/jobs\/pull-batch$/;
const RE_QUEUE_JOBS_LIST = /^\/queues\/([^/]+)\/jobs\/list$/;

function parseHttpPullFilterParam(raw: string | null): number | undefined {
  if (raw === null) return undefined;
  return /^\d+$/.test(raw) ? Number(raw) : Number.NaN;
}

function parseHttpPullTagsParam(params: URLSearchParams): string[] | undefined {
  const raw = params.getAll('tags');
  if (raw.length === 0) return undefined;
  return raw.flatMap((value) => value.split(','));
}

function parseHttpAscParam(
  params: URLSearchParams
): { ok: true; value: boolean | undefined } | { ok: false; error: string } {
  const values = params.getAll('asc');
  if (values.length === 0) return { ok: true, value: undefined };
  if (values.length > 1) return { ok: false, error: 'asc must be "true" or "false"' };
  if (values[0] === 'true') return { ok: true, value: true };
  if (values[0] === 'false') return { ok: true, value: false };
  return { ok: false, error: 'asc must be "true" or "false"' };
}

export async function routeQueueJobOperations(
  request: Request,
  path: string,
  method: string,
  context: HandlerContext,
  cors: Set<string>
): Promise<Response | null> {
  const queueJobsMatch = path.match(RE_QUEUE_JOBS);
  if (queueJobsMatch) {
    const queue = decodeURIComponent(queueJobsMatch[1]);
    if (method === 'POST') {
      const body = await parseJsonBody(request, cors, false);
      if (body instanceof Response) return body;
      // The fields this route has always forwarded; any other key is ignored, as on
      // 2.9.10 (forwarding more changed the meaning of bodies that already worked, and
      // failed some of them). The bulk route forwards whole PUSHB jobs.
      const command = {
        cmd: 'PUSH' as const,
        queue,
        name: typeof body.name === 'string' ? body.name : 'default',
        data: body.data,
        priority: body.priority,
        delay: body.delay,
        maxAttempts: body.maxAttempts ?? body.attempts,
        backoff: body.backoff,
        timeout: body.timeout,
        jobId: body.jobId,
        removeOnComplete: body.removeOnComplete,
        removeOnFail: body.removeOnFail,
        durable: body.durable,
        ttl: body.ttl,
        uniqueKey: body.uniqueKey,
        groupId: body.groupId,
        dependsOn: body.dependsOn,
        tags: body.tags,
        weight: body.weight,
        lifo: body.lifo,
        repeat: body.repeat,
      } as Parameters<typeof handleCommand>[0];
      const result = await handleCommand(command, context);
      return jsonResponse(result, result.ok ? 200 : 400, cors);
    }

    if (method === 'GET') {
      // Read as 2.9.10 read it (`parseInt`); the PULL handler reports an invalid wait.
      const params = new URL(request.url).searchParams;
      const timeout = parseInt(params.get('timeout') ?? '0', 10);
      const minWaitMs = parseHttpPullFilterParam(params.get('minWaitMs'));
      const minWaiting = parseHttpPullFilterParam(params.get('minWaiting'));
      const tags = parseHttpPullTagsParam(params);
      const workerName = params.get('workerName') ?? undefined;
      const result = await handleCommand(
        {
          cmd: 'PULL',
          queue,
          timeout,
          ...(minWaitMs !== undefined ? { minWaitMs } : {}),
          ...(minWaiting !== undefined ? { minWaiting } : {}),
          ...(tags !== undefined ? { tags } : {}),
          ...(workerName !== undefined ? { workerName } : {}),
        },
        context
      );
      return jsonResponse(result, 200, cors);
    }
  }

  const bulkMatch = path.match(RE_QUEUE_JOBS_BULK);
  if (bulkMatch && method === 'POST') {
    const queue = decodeURIComponent(bulkMatch[1]);
    const body = await parseJsonBody(request, cors, false);
    if (body instanceof Response) return body;
    const rawJobs = body['jobs'];
    if (rawJobs !== undefined && !Array.isArray(rawJobs)) {
      return jsonResponse({ ok: false, error: 'jobs must be an array' }, 400, cors);
    }
    const jobList = rawJobs ?? [];
    if (jobList.length > MAX_BATCH_COMMAND_ITEMS) {
      return jsonResponse(
        { ok: false, error: `Batch size exceeds maximum of ${MAX_BATCH_COMMAND_ITEMS} jobs` },
        400,
        cors
      );
    }
    for (const item of jobList) {
      if (typeof item !== 'object' || item === null || Array.isArray(item)) {
        return jsonResponse({ ok: false, error: 'Each job must be an object' }, 400, cors);
      }
    }
    const jobs = (jobList as Record<string, unknown>[]).map((job) => ({
      ...job,
      name: typeof job.name === 'string' ? job.name : 'default',
    }));
    const result = await handleCommand(
      { cmd: 'PUSHB', queue, jobs } as Parameters<typeof handleCommand>[0],
      context
    );
    return jsonResponse(result, result.ok ? 200 : 400, cors);
  }

  const pullBatchMatch = path.match(RE_QUEUE_JOBS_PULL_BATCH);
  if (pullBatchMatch && method === 'POST') {
    const queue = decodeURIComponent(pullBatchMatch[1]);
    const body = await parseJsonBody(request, cors);
    if (body instanceof Response) return body;
    const result = await handleCommand(
      {
        cmd: 'PULLB',
        queue,
        count: body['count'] as number,
        timeout: body['timeout'] as number | undefined,
        owner: body['owner'] as string | undefined,
        lockTtl: body['lockTtl'] as number | undefined,
        ...(body['minWaitMs'] !== undefined ? { minWaitMs: body['minWaitMs'] as number } : {}),
        ...(body['minWaiting'] !== undefined ? { minWaiting: body['minWaiting'] as number } : {}),
        ...(body['tags'] !== undefined ? { tags: body['tags'] as string[] } : {}),
        ...(body['workerName'] !== undefined ? { workerName: body['workerName'] as string } : {}),
      },
      context
    );
    return jsonResponse(result, 200, cors);
  }

  const listMatch = path.match(RE_QUEUE_JOBS_LIST);
  if (listMatch && method === 'GET') {
    const queue = decodeURIComponent(listMatch[1]);
    const url = new URL(request.url);
    const stateValues = [
      ...url.searchParams.getAll('state'),
      ...url.searchParams.getAll('status'),
      ...url.searchParams.getAll('states'),
    ]
      .flatMap((value) => value.split(','))
      .map((state) => state.trim())
      .filter(Boolean);
    const state =
      stateValues.length === 0
        ? undefined
        : stateValues.length === 1
          ? stateValues[0]
          : stateValues;
    const parsedAsc = parseHttpAscParam(url.searchParams);
    if (!parsedAsc.ok) {
      return jsonResponse({ ok: false, error: parsedAsc.error }, 400, cors);
    }
    // `parseInt`, as on 2.9.10.
    const limitParam = url.searchParams.get('limit');
    const offsetParam = url.searchParams.get('offset');
    const limit = limitParam ? parseInt(limitParam, 10) : undefined;
    const offset = offsetParam ? parseInt(offsetParam, 10) : undefined;
    const result = await handleCommand(
      {
        cmd: 'GetJobs',
        queue,
        state,
        limit,
        offset,
        ...(parsedAsc.value !== undefined ? { asc: parsedAsc.value } : {}),
      } as Parameters<typeof handleCommand>[0],
      context
    );
    return jsonResponse(result, 200, cors);
  }
  return null;
}

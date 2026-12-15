/** Workers e2e — entry: routes each path to a scenario, returns JSON.
 * Runs inside workerd (the real Cloudflare Workers runtime) via wrangler. */

import { auth, consumeBatch, cron, dlqRoundtrip, flows } from './routes-advanced.ts';
import { apiAdminExtras, apiChildren, apiJobMethods, apiMoves } from './routes-api.ts';
import {
  addAndQuery,
  bigPayload,
  bulkAndCount,
  controls,
  type Env,
  pipeline,
  unicodePayload,
} from './routes-basic.ts';
import {
  canonicalAdmin,
  canonicalAuth,
  canonicalFlow,
  canonicalQueue,
} from './routes-canonical.ts';
import { certAdmin } from './routes-cert-admin.ts';
import { certBunqueue } from './routes-cert-bunqueue.ts';
import { certConn } from './routes-cert-conn.ts';
import { certExports } from './routes-cert-exports.ts';
import { certFlow } from './routes-cert-flow.ts';
import { certJob } from './routes-cert-job.ts';
import { certJobDeps } from './routes-cert-job-deps.ts';
import { certQueueControl } from './routes-cert-queue-control.ts';
import { certQueueDlqCron } from './routes-cert-queue-dlq-cron.ts';
import { certQueueGroupsLimits } from './routes-cert-queue-groups-limits.ts';
import { certQueueGroupsV7 } from './routes-cert-queue-groups-v7.ts';
import { certQueueMoves } from './routes-cert-queue-moves.ts';
import { certQueueQuery } from './routes-cert-queue-query.ts';
import { certV6 } from './routes-cert-v6.ts';
import { certV6Relay } from './routes-cert-v6-relay.ts';
import { simpleMode } from './routes-simple.ts';

type Route = (env: Env) => Promise<Record<string, unknown>>;

const ROUTES: Record<string, Route> = {
  '/canonical-queue': canonicalQueue,
  '/canonical-flow': canonicalFlow,
  '/canonical-auth': canonicalAuth,
  '/canonical-admin': canonicalAdmin,
  '/add-query': addAndQuery,
  '/bulk': bulkAndCount,
  '/controls': controls,
  '/big': bigPayload,
  '/unicode': unicodePayload,
  '/pipeline': pipeline,
  '/consume': consumeBatch,
  '/dlq': dlqRoundtrip,
  '/flows': flows,
  '/cron': cron,
  '/auth': auth,
  '/api-moves': apiMoves,
  '/api-job-methods': apiJobMethods,
  '/api-children': apiChildren,
  '/api-admin-extras': apiAdminExtras,
  '/simple-mode': simpleMode,
  '/cert-queue-query': certQueueQuery,
  '/cert-queue-control': certQueueControl,
  '/cert-queue-moves': certQueueMoves,
  '/cert-queue-dlq-cron': certQueueDlqCron,
  '/cert-queue-groups-limits': certQueueGroupsLimits,
  '/cert-queue-groups-v7': certQueueGroupsV7,
  '/cert-flow': certFlow,
  '/cert-job': certJob,
  '/cert-job-deps': certJobDeps,
  '/cert-admin': certAdmin,
  '/cert-conn': certConn,
  '/cert-bunqueue': certBunqueue,
  '/cert-exports': certExports,
  '/cert-v6': certV6,
  '/cert-v6-relay': certV6Relay,
};

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    const path = new URL(req.url).pathname;
    if (path === '/routes') return Response.json({ ok: true, routes: Object.keys(ROUTES) });
    const route = ROUTES[path];
    if (!route)
      return Response.json({ ok: false, error: `unknown route ${path}` }, { status: 404 });
    try {
      const result = await route(env);
      const errors = Array.isArray(result.errors) ? result.errors : [];
      return Response.json({ ok: errors.length === 0, ...result });
    } catch (err) {
      return Response.json(
        { ok: false, error: err instanceof Error ? `${err.name}: ${err.message}` : String(err) },
        { status: 500 }
      );
    }
  },
};

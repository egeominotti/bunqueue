import type { APIRoute, GetStaticPaths } from 'astro';
import agentsMd from '../../../../skills/bunqueue/agents.md?raw';
import examplesMd from '../../../../skills/bunqueue/examples.md?raw';
import mcpMd from '../../../../skills/bunqueue/mcp.md?raw';
import queuePatternsMd from '../../../../skills/bunqueue/queue-patterns.md?raw';
import referenceMd from '../../../../skills/bunqueue/reference.md?raw';
import workflowMd from '../../../../skills/bunqueue/workflow.md?raw';

const SKILL_COMPANIONS: Record<string, string> = {
  agents: agentsMd,
  examples: examplesMd,
  mcp: mcpMd,
  'queue-patterns': queuePatternsMd,
  reference: referenceMd,
  workflow: workflowMd,
};

export const getStaticPaths: GetStaticPaths = () =>
  Object.keys(SKILL_COMPANIONS).map((name) => ({ params: { name } }));

/** Serves companion Markdown references linked from `/skill.md` at `/skill/<name>.md`. */
export const GET: APIRoute = ({ params }) => {
  const body = params.name ? SKILL_COMPANIONS[params.name] : undefined;
  if (!body) return new Response('Not found', { status: 404 });
  return new Response(body, {
    headers: { 'Content-Type': 'text/markdown; charset=utf-8' },
  });
};

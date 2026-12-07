import type { APIRoute } from 'astro';
import skillMarkdown from '../../../skills/bunqueue/SKILL.md?raw';

const COMPANION_RE = /\]\(((?:agents|examples|mcp|queue-patterns|reference|workflow)\.md)\)/g;

/** Serves the repository's canonical `skills/bunqueue/SKILL.md` at `/skill.md` with working web links. */
export const GET: APIRoute = () =>
  new Response(skillMarkdown.replace(COMPANION_RE, '](/skill/$1)'), {
    headers: { 'Content-Type': 'text/markdown; charset=utf-8' },
  });

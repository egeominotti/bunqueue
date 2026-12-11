export type NavLinkId = 'docs' | 'tutorial' | 'agents' | 'academy' | 'blog';

export interface SiteNavLink {
  readonly id: NavLinkId;
  readonly label: string;
  readonly href: string;
}

/** Shared top-level navigation across desktop header and mobile drawer (1:1 parity). */
export const SITE_NAV_LINKS: readonly SiteNavLink[] = [
  { id: 'docs', label: 'Docs', href: '/table-of-content/' },
  { id: 'tutorial', label: 'Tutorial', href: '/tutorial/' },
  { id: 'agents', label: 'AI Agents', href: '/guide/ai-gpu-queues/' },
  { id: 'academy', label: 'Academy', href: '/academy/' },
  { id: 'blog', label: 'Blog', href: '/blog/' },
];

const DOCS_PREFIXES = [
  '/table-of-content/',
  '/guide/',
  '/api/',
  '/architecture/',
  '/examples/',
  '/reference/',
  '/simulator/',
  '/k8s-simulator/',
  '/troubleshooting/',
  '/faq/',
  '/security/',
  '/changelog/',
  '/contributing/',
] as const;

const AI_AGENT_PREFIXES = [
  '/guide/ai-gpu-queues/',
  '/guide/mcp/',
  '/guide/workflow/ai-agents/',
  '/guide/workflow/agent-sdks/',
] as const;

export function isNavLinkActive(id: NavLinkId, pathname: string): boolean {
  const path = pathname.endsWith('/') ? pathname : `${pathname}/`;
  const isTutorial = path.startsWith('/tutorial/');
  const isAgents = AI_AGENT_PREFIXES.some((prefix) => path.startsWith(prefix));

  switch (id) {
    case 'tutorial':
      return isTutorial;
    case 'agents':
      return isAgents;
    case 'academy':
      return path.startsWith('/academy/');
    case 'blog':
      return path.startsWith('/blog/');
    case 'docs':
      return !isTutorial && !isAgents && DOCS_PREFIXES.some((prefix) => path.startsWith(prefix));
  }
}

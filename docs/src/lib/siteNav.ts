export type NavLinkId = 'docs' | 'top' | 'academy' | 'agents' | 'blog';

export interface SiteNavLink {
  readonly id: NavLinkId;
  readonly label: string;
  readonly href: string;
}

/** Shared top-level navigation across desktop header and mobile drawer (1:1 parity). */
export const SITE_NAV_LINKS: readonly SiteNavLink[] = [
  { id: 'docs', label: 'Docs', href: '/guide/introduction/' },
  { id: 'top', label: 'Terminal UI', href: '/guide/top/' },
  { id: 'academy', label: 'Academy', href: '/academy/' },
  { id: 'agents', label: 'AI Agents', href: '/guide/mcp/' },
  { id: 'blog', label: 'Blog', href: '/blog/' },
];

const DOCS_PREFIXES = [
  '/guide/',
  '/api/',
  '/architecture/',
  '/examples/',
  '/reference/',
  '/troubleshooting/',
  '/faq/',
  '/security/',
] as const;

const AI_AGENT_PREFIXES = [
  '/guide/mcp/',
  '/guide/workflow/ai-agents/',
  '/guide/workflow/agent-sdks/',
] as const;

export function isNavLinkActive(id: NavLinkId, pathname: string): boolean {
  const path = pathname.endsWith('/') ? pathname : `${pathname}/`;
  const isTop = path.startsWith('/guide/top/');
  const isAgents = AI_AGENT_PREFIXES.some((prefix) => path.startsWith(prefix));

  switch (id) {
    case 'top':
      return isTop;
    case 'agents':
      return isAgents;
    case 'academy':
      return path.startsWith('/academy/');
    case 'blog':
      return path.startsWith('/blog/');
    case 'docs':
      return !isTop && !isAgents && DOCS_PREFIXES.some((prefix) => path.startsWith(prefix));
  }
}

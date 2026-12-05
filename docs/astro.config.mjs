import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import react from '@astrojs/react';
import { unified } from '@astrojs/markdown-remark';
import { fileURLToPath } from 'url';
import path from 'path';
import { readFileSync } from 'fs';
import { execSync } from 'child_process';
import { referenceSeo } from './src/lib/reference-seo';
import { documentationSitemap } from './src/lib/sitemap';
import { rehypeTableLabels } from './src/lib/rehypeTableLabels';
import apiVersions from './src/data/apiVersions.json';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const apiReference = referenceSeo(
  path.join(__dirname, 'public/reference'),
  apiVersions.current,
  'https://bunqueue.dev'
);

// Read version from root package.json (with fallback for Vercel builds)
let pkg = { version: '0.0.0' };
try {
  pkg = JSON.parse(readFileSync(path.resolve(__dirname, '../package.json'), 'utf-8'));
} catch {
  // Fallback: try reading version from docs package.json
  try {
    pkg = JSON.parse(readFileSync(path.resolve(__dirname, 'package.json'), 'utf-8'));
  } catch {
    // Keep the explicit 0.0.0 fallback when neither manifest is available.
  }
}

// Real per-page lastmod for the sitemap, from git history. A fake
// `lastmod = new Date()` on every build teaches Google the field is
// unreliable and hurts crawl prioritization; pages with no known date
// simply omit lastmod. Keys are repo-relative paths.
const gitLastmod = {};
try {
  const out = execSync('git log --format=%x00%cI --name-only -- src/content/docs', {
    cwd: __dirname,
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  let current = null;
  for (const line of out.split('\n')) {
    if (line.startsWith('\x00')) current = line.slice(1).trim();
    else if (line.trim() && !(line.trim() in gitLastmod)) gitLastmod[line.trim()] = current;
  }
} catch {
  // shallow clone or no git: sitemap entries just omit lastmod
}

// Newest doc commit date, for a REAL SoftwareApplication.dateModified (never a
// build-time now(), which would churn the field on every build like the fake
// sitemap lastmod we deliberately avoid above).
const latestDocsDate = Object.values(gitLastmod).sort().pop();

// A release post describes one release, so its lastmod is the release date
// (article:published_time), not the date its file was last regenerated.
function releasePostDate(rel) {
  if (!/^blog\/bunqueue-v\d+-\d+-\d+$/.test(rel)) return undefined;
  try {
    const source = readFileSync(path.resolve(__dirname, `src/content/docs/${rel}.md`), 'utf-8');
    return /property: article:published_time\s+content: "(\d{4}-\d{2}-\d{2})"/.exec(source)?.[1];
  } catch {
    return undefined;
  }
}

function lastmodForUrl(url) {
  const rel = url.replace('https://bunqueue.dev', '').replace(/^\//, '').replace(/\/$/, '');
  const released = releasePostDate(rel);
  if (released) return released;
  const base = rel === '' ? 'index' : rel;
  for (const candidate of [`${base}.mdx`, `${base}.md`, `${rel}/index.mdx`, `${rel}/index.md`]) {
    const date = gitLastmod[`docs/src/content/docs/${candidate}`];
    if (date) return date;
  }
  return undefined;
}

export default defineConfig({
  site: 'https://bunqueue.dev',

  // Astro 7 defaults to the Sätteri Markdown pipeline. This site stays on the
  // remark/rehype pipeline (the explicit @astrojs/markdown-remark dependency)
  // so heading anchors, Starlight asides and code blocks render exactly as
  // before. @astrojs/mdx 8 (bundled by Starlight) inherits `gfm` from this
  // processor, so .mdx tables no longer need the deprecated top-level
  // `markdown.gfm` flag. Keep `gfm: true` here: without it every GFM table
  // in a .md or .mdx page is emitted as literal |---| text.
  // rehypeTableLabels labels every Markdown table cell with its column name, which
  // docs-tables.css uses to show tables as cards on phones (see the plugin).
  markdown: {
    processor: unified({ gfm: true, rehypePlugins: [rehypeTableLabels] }),
  },

  // Performance optimizations
  compressHTML: true,
  build: {
    inlineStylesheets: 'auto',
  },
  prefetch: {
    prefetchAll: true,
    defaultStrategy: 'viewport',
  },
  vite: {
    resolve: {
      alias: {
        '@components': path.resolve(__dirname, 'src/components'),
        '@root': path.resolve(__dirname, '..'),
      },
    },
    build: {
      rolldownOptions: {
        // Astro 7 still prefixes every MDX `?astroPropagatedAssets` module
        // with a "use astro:head-inject" directive that nothing reads (head
        // propagation is detected from the module's `__astroPropagation`
        // export), and Rolldown warns once per MDX page that it may be
        // dropped. Silence exactly that message; every other warning,
        // including other module-level directives, still reaches the log.
        onwarn(warning, warn) {
          if (
            warning.code === 'MODULE_LEVEL_DIRECTIVE' &&
            warning.message.includes('"use astro:head-inject"')
          ) {
            return;
          }
          warn(warning);
        },
      },
    },
  },

  integrations: [
    react(),
    starlight({
      // The docs collection provides its own /404 page. Let Starlight's
      // catch-all render that entry instead of also injecting a competing
      // framework route for the same path.
      disable404Route: true,
      title: 'bunqueue',
      description:
        'High-performance Bun job queue for AI agents. Memory or one-file SQLite, optional PostgreSQL 17–19 multi-broker persistence, durable workflows, DLQ, cron, and MCP.',
      logo: {
        src: './src/assets/logo.svg',
        replacesTitle: false,
        alt: 'bunqueue',
      },
      social: [
        { icon: 'github', label: 'GitHub', href: 'https://github.com/egeominotti/bunqueue' },
        { icon: 'npm', label: 'npm', href: 'https://www.npmjs.com/package/bunqueue' },
      ],
      routeMiddleware: './src/routeData.ts',
      components: {
        Header: './src/components/Header.astro',
        Head: './src/components/Head.astro',
        PageTitle: './src/components/PageTitle.astro',
        MobileMenuFooter: './src/components/MobileMenuFooter.astro',
        MarkdownContent: './src/components/MarkdownContent.astro',
        Footer: './src/components/Footer.astro',
      },
      editLink: {
        baseUrl: 'https://github.com/egeominotti/bunqueue/edit/main/docs/',
      },
      // Expressive Code options live in ec.config.mjs: they use theme-aware functions, which
      // the <Code> component can only load from there.
      customCss: [
        '@fontsource/ibm-plex-mono/400.css',
        '@fontsource/ibm-plex-mono/500.css',
        '@fontsource/inter/400.css',
        '@fontsource/inter/500.css',
        '@fontsource/inter/600.css',
        '@fontsource/inter/700.css',
        '@fontsource/inter/800.css',
        './src/styles/custom.css',
        './src/styles/docs-diagrams.css',
        './src/styles/k8s-iso.css',
      ],
      defaultLocale: 'root',
      locales: {
        root: { label: 'English', lang: 'en' },
      },
      sidebar: [
        {
          label: 'Get Started',
          items: [
            {
              label: 'Quick Start',
              link: '/guide/quickstart/',
              badge: { text: '1 min', variant: 'success' },
            },
            { label: 'Core Concepts', link: '/guide/introduction/' },
            { label: 'Installation', link: '/guide/installation/' },
            { label: 'Migrate from BullMQ', link: '/guide/migration/' },
            { label: 'bunqueue vs BullMQ', link: '/guide/comparison/' },
          ],
        },
        {
          label: 'Core Guides',
          collapsed: true,
          items: [
            { label: 'Queues & Adding Jobs', link: '/guide/queue/' },
            { label: 'Deduplication & Idempotency', link: '/guide/queue/deduplication/' },
            { label: 'Inspect & Control Queues', link: '/guide/queue/manage/' },
            { label: 'Rate Limiting & Concurrency', link: '/guide/rate-limiting/' },
            { label: 'Job Groups & Namespacing', link: '/guide/queue/groups/' },
            { label: 'Workers & Concurrency', link: '/guide/worker/' },
            { label: 'Errors, Retries & Events', link: '/guide/worker/errors/' },
            { label: 'Heartbeats, Locks & Stalls', link: '/guide/worker/reliability/' },
            { label: 'CPU-Intensive Workers', link: '/guide/cpu-intensive-workers/' },
            { label: 'Cron & Repeating Jobs', link: '/guide/cron/' },
            { label: 'Dead Letter Queue (DLQ)', link: '/guide/dlq/' },
            { label: 'Flow Producer (DAGs)', link: '/guide/flow/' },
            { label: 'Simple Mode (TS & Python)', link: '/guide/simple-mode/' },
          ],
        },
        {
          label: 'Workflows & AI Agents',
          collapsed: true,
          items: [
            { label: 'Workflow Overview', link: '/guide/workflow/' },
            { label: 'Workflow Quick Start', link: '/guide/workflow/quickstart/' },
            { label: 'Steps & Control Flow', link: '/guide/workflow/steps/' },
            { label: 'Rollback (Saga)', link: '/guide/workflow/rollback/' },
            { label: 'Durability & Idempotency', link: '/guide/workflow/durability/' },
            { label: 'Human Approval', link: '/guide/workflow/approval/' },
            { label: 'Workflow API Reference', link: '/guide/workflow/api/' },
            {
              label: 'MCP Server',
              link: '/guide/mcp/',
              badge: { text: '79 tools', variant: 'tip' },
            },
            { label: 'Durable AI Agents', link: '/guide/workflow/ai-agents/' },
            { label: 'Agent SDK Integrations', link: '/guide/workflow/agent-sdks/' },
          ],
        },
        {
          label: 'SDKs, Recipes & Learning',
          collapsed: true,
          items: [
            {
              label: 'Client SDKs (4 Languages)',
              collapsed: true,
              items: [
                { label: 'Overview & Matrix', link: '/guide/sdks/' },
                { label: 'TypeScript (Bun / Node / Deno)', link: '/guide/sdks/typescript/' },
                { label: 'Python', link: '/guide/sdks/python/' },
                { label: 'Go', link: '/guide/sdks/go/' },
                { label: 'Rust', link: '/guide/sdks/rust/' },
              ],
            },
            { label: 'CLI Commands', link: '/guide/cli/' },
            {
              label: 'Web Frameworks',
              collapsed: true,
              items: [
                { label: 'Shared Setup', link: '/guide/integrations/' },
                { label: 'Hono', link: '/guide/hono/' },
                { label: 'Elysia', link: '/guide/elysia/' },
              ],
            },
            { label: 'Use Cases & Patterns', link: '/guide/use-cases/' },
            { label: 'Code Examples', link: '/examples/' },
            {
              label: 'PostgreSQL Multi-Broker',
              collapsed: true,
              items: [
                { label: 'Overview', link: '/examples/postgres-multibroker/' },
                { label: 'Docker Topology', link: '/examples/postgres-multibroker/docker/' },
                {
                  label: 'Queues & Workers',
                  link: '/examples/postgres-multibroker/queues-workers/',
                },
                {
                  label: 'Reliability Controls',
                  link: '/examples/postgres-multibroker/reliability/',
                },
                { label: 'Durable Flows', link: '/examples/postgres-multibroker/flows/' },
                { label: 'Operations', link: '/examples/postgres-multibroker/operations/' },
                { label: 'Validation Report', link: '/examples/postgres-multibroker/validation/' },
              ],
            },
            { label: 'Interactive Queue Simulator', link: '/simulator/' },
            { label: 'Video Course (Academy)', link: '/academy/' },
          ],
        },
        {
          label: 'Production & Operations',
          collapsed: true,
          items: [
            { label: 'Running the Server', link: '/guide/server/' },
            { label: 'Deployment Guide', link: '/guide/deployment/' },
            {
              label: 'Kubernetes',
              link: '/guide/kubernetes/',
              badge: { text: 'New', variant: 'tip' },
            },
            {
              label: 'Kubernetes Simulator',
              link: '/k8s-simulator/',
              badge: { text: 'Live', variant: 'success' },
            },
            { label: 'Production Readiness', link: '/guide/production/' },
            { label: 'SQLite & PostgreSQL', link: '/guide/databases/' },
            { label: 'Configuration File', link: '/guide/configuration/' },
            { label: 'Environment Variables', link: '/guide/env-vars/' },
            { label: 'Security', link: '/security/' },
            { label: 'Native TLS', link: '/guide/tls/' },
            {
              label: 'Terminal UI (top)',
              link: '/guide/top/',
              badge: { text: 'New', variant: 'tip' },
            },
            { label: 'Web Dashboard', link: '/guide/dashboard/' },
            { label: 'Monitoring & Telemetry', link: '/guide/monitoring/' },
            { label: 'Webhooks', link: '/guide/webhooks/' },
            { label: 'S3 Backup', link: '/guide/backup/' },
            { label: 'IoT & Edge (MQTT)', link: '/guide/iot-edge/' },
            { label: 'Troubleshooting', link: '/troubleshooting/' },
            { label: 'FAQ', link: '/faq/' },
          ],
        },
        {
          label: 'Reference',
          collapsed: true,
          items: [
            { label: 'API Reference (TypeDoc)', link: '/reference/' },
            {
              label: 'HTTP API',
              collapsed: true,
              items: [
                { label: 'Overview & Summary', link: '/api/http/' },
                { label: 'Jobs', link: '/api/http/jobs/' },
                { label: 'Queues & Limits', link: '/api/http/queues/' },
                { label: 'DLQ, Cron & Webhooks', link: '/api/http/dlq-cron/' },
                { label: 'Monitoring & Health', link: '/api/http/monitoring/' },
                { label: 'Realtime Events (SSE & WS)', link: '/api/http/realtime-events/' },
              ],
            },
            {
              label: 'TCP Protocol',
              collapsed: true,
              items: [
                { label: 'Overview', link: '/api/tcp/' },
                { label: 'Jobs', link: '/api/tcp/jobs/' },
                { label: 'Queries', link: '/api/tcp/queries/' },
                { label: 'Control & Limits', link: '/api/tcp/control/' },
                { label: 'Dead Letter Queue', link: '/api/tcp/dlq/' },
                { label: 'Cron', link: '/api/tcp/cron/' },
                { label: 'Flows', link: '/api/tcp/flows/' },
                { label: 'Monitoring', link: '/api/tcp/monitoring/' },
                { label: 'Workers & Webhooks', link: '/api/tcp/workers/' },
              ],
            },
            { label: 'TypeScript Types', link: '/api/types/' },
            {
              label: 'Benchmarks',
              collapsed: true,
              items: [
                { label: 'Core & PostgreSQL', link: '/guide/benchmarks/' },
                { label: 'Benchmark vs BullMQ', link: '/guide/bullmq-benchmark/' },
                { label: 'SDK Performance', link: '/guide/sdk-benchmarks/' },
                { label: 'v2.9.4 Performance', link: '/guide/version-performance-2-9-4/' },
              ],
            },
            {
              label: 'Architecture Internals',
              collapsed: true,
              items: [
                { label: 'Overview', link: '/architecture/' },
                { label: 'Client SDK', link: '/architecture/client-sdk/' },
                { label: 'Domain Layer', link: '/architecture/domain-layer/' },
                { label: 'Application Layer', link: '/architecture/application-layer/' },
                { label: 'TCP Protocol', link: '/architecture/tcp-protocol/' },
                { label: 'Persistence', link: '/architecture/persistence/' },
                { label: 'Model-Based Testing', link: '/architecture/model-based-testing/' },
                { label: 'Data Structures', link: '/architecture/data-structures/' },
                { label: 'Cron Scheduler', link: '/architecture/cron-scheduler/' },
              ],
            },
            { label: 'Glossary', link: '/guide/glossary/' },
            { label: 'Changelog', link: '/changelog/' },
            { label: 'Blog', link: '/blog/' },
            { label: 'Contributing', link: '/contributing/' },
          ],
        },
      ],
      head: [
        // Primary Meta Tags
        {
          tag: 'meta',
          attrs: {
            name: 'keywords',
            content:
              'bun, job queue, message queue, task queue, background jobs, sqlite, redis alternative, bullmq alternative, typescript, cron, scheduler, worker, dlq, dead letter queue, ai agents, mcp server, model context protocol, agentic workflows, claude, cursor, windsurf, ai automation, ai task scheduler, llm tools, workflow engine, orchestration, saga pattern, compensation, human in the loop, step functions alternative, temporal alternative, inngest alternative, multi-step workflows, branching workflows',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'author',
            content: 'egeominotti',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'robots',
            content: 'index, follow, max-image-preview:large, max-snippet:-1, max-video-preview:-1',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'googlebot',
            content: 'index, follow',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'bingbot',
            content: 'index, follow',
          },
        },
        // Open Graph (title/description/url auto-generated by Starlight from frontmatter)
        {
          tag: 'meta',
          attrs: {
            property: 'og:type',
            content: 'website',
          },
        },
        {
          tag: 'meta',
          attrs: {
            property: 'og:site_name',
            content: 'bunqueue',
          },
        },
        {
          tag: 'meta',
          attrs: {
            property: 'og:image',
            content: 'https://bunqueue.dev/og-image.png',
          },
        },
        {
          tag: 'meta',
          attrs: {
            property: 'og:image:width',
            content: '1200',
          },
        },
        {
          tag: 'meta',
          attrs: {
            property: 'og:image:height',
            content: '630',
          },
        },
        {
          tag: 'meta',
          attrs: {
            property: 'og:locale',
            content: 'en_US',
          },
        },
        {
          tag: 'meta',
          attrs: {
            property: 'og:image:alt',
            content: 'bunqueue documentation: page title and bunqueue logo',
          },
        },
        // Twitter
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:card',
            content: 'summary_large_image',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:creator',
            content: '@bunqueue',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:site',
            content: '@bunqueue',
          },
        },
        {
          // twitter:image itself is per-page (Head.astro mirrors og:image); the
          // alt text is the same site-wide sentence as og:image:alt.
          tag: 'meta',
          attrs: {
            name: 'twitter:image:alt',
            content: 'bunqueue documentation: page title and bunqueue logo',
          },
        },
        // JSON-LD Structured Data - SoftwareApplication
        {
          tag: 'script',
          attrs: {
            type: 'application/ld+json',
          },
          content: JSON.stringify({
            '@context': 'https://schema.org',
            '@type': 'SoftwareApplication',
            name: 'bunqueue',
            alternateName: 'bunQ',
            description:
              'Free, MIT-licensed job queue with a Bun-powered server. Connect from Node.js, Deno, Python, Go, or Rust, or run embedded in Bun.',
            applicationCategory: 'DeveloperApplication',
            operatingSystem: 'Cross-platform',
            softwareVersion: pkg.version,
            dateModified: (latestDocsDate ?? '2026-07-12T00:00:00Z').split('T')[0],
            license: 'https://opensource.org/licenses/MIT',
            offers: {
              '@type': 'Offer',
              price: '0',
              priceCurrency: 'USD',
            },
            author: {
              '@type': 'Person',
              name: 'egeominotti',
              url: 'https://github.com/egeominotti',
            },
            publisher: {
              '@type': 'Person',
              name: 'egeominotti',
              email: 'founder@bunqueue.dev',
            },
            codeRepository: 'https://github.com/egeominotti/bunqueue',
            downloadUrl: 'https://www.npmjs.com/package/bunqueue',
            installUrl: 'https://www.npmjs.com/package/bunqueue',
            url: 'https://bunqueue.dev',
            softwareHelp: {
              '@type': 'CreativeWork',
              url: 'https://bunqueue.dev/guide/quickstart/',
            },
            sameAs: [
              'https://github.com/egeominotti/bunqueue',
              'https://www.npmjs.com/package/bunqueue',
              'https://www.npmjs.com/package/bunqueue-client',
            ],
            programmingLanguage: ['TypeScript', 'JavaScript', 'Python', 'Go', 'Rust'],
            runtimePlatform: 'Bun',
            keywords: [
              'job queue',
              'message queue',
              'bun',
              'sqlite',
              'postgresql',
              'multi-broker',
              'typescript',
              'bullmq alternative',
              'dead letter queue',
              'ai agents',
              'mcp server',
              'agentic workflows',
              'workflow engine',
              'saga pattern',
              'orchestration',
              'temporal alternative',
              'step functions alternative',
            ],
          }).replace(/</g, '\\u003c'),
        },
        // JSON-LD Structured Data - WebSite
        {
          tag: 'script',
          attrs: {
            type: 'application/ld+json',
          },
          content: JSON.stringify({
            '@context': 'https://schema.org',
            '@type': 'WebSite',
            name: 'bunqueue Documentation',
            url: 'https://bunqueue.dev/',
            description:
              'Official bunqueue documentation: free, MIT-licensed background jobs with a Bun-powered server and clients for Node.js, Deno, Python, Go, and Rust.',
          }).replace(/</g, '\\u003c'),
        },
        // Canonical will be auto-generated by Starlight
        // Theme color for mobile browsers
        {
          tag: 'meta',
          attrs: {
            name: 'theme-color',
            content: '#db2777',
          },
        },
        // Apple touch icon
        {
          tag: 'link',
          attrs: {
            rel: 'apple-touch-icon',
            href: '/apple-touch-icon.png',
          },
        },
        // Web App Manifest
        {
          tag: 'link',
          attrs: {
            rel: 'manifest',
            href: '/manifest.webmanifest',
          },
        },
        // DNS prefetch for external resources
        {
          tag: 'link',
          attrs: {
            rel: 'dns-prefetch',
            href: 'https://github.com',
          },
        },
        // :has() fallback for older Safari/Firefox (adds .bq-has-hero on main)
        {
          tag: 'script',
          attrs: {
            src: '/bq-compat.js',
            defer: true,
          },
        },
        // Preconnect to GitHub
        {
          tag: 'link',
          attrs: {
            rel: 'preconnect',
            href: 'https://github.com',
          },
        },
      ],
      lastUpdated: true,
      // Pagination enabled for better UX
      pagination: true,
      // Table of contents depth
      tableOfContents: { minHeadingLevel: 2, maxHeadingLevel: 3 },
    }),
    apiReference.integration,
    documentationSitemap(lastmodForUrl),
  ],
});

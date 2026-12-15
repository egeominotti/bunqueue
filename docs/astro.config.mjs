import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import react from '@astrojs/react';
import { unified } from '@astrojs/markdown-remark';
import { fileURLToPath } from 'url';
import path from 'path';
import { readFileSync } from 'fs';
import { execSync } from 'child_process';
import { referenceSeo } from './src/lib/reference-seo';
import { dist404Page } from './src/lib/dist404';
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
  trailingSlash: 'always',

  // Astro 7 defaults to the Sätteri Markdown pipeline. This site stays on the
  // remark/rehype pipeline (the explicit @astrojs/markdown-remark dependency)
  // so heading anchors, Starlight asides and code blocks render exactly as
  // before. @astrojs/mdx 8 (bundled by Starlight) inherits `gfm` from this
  // processor, so .mdx tables no longer need the deprecated top-level
  // `markdown.gfm` flag. Keep `gfm: true` here: without it every GFM table
  // in a .md or .mdx page is emitted as literal |---| text.
  // rehypeTableLabels wraps every Markdown table in .docs-table-scroll at build time
  // and preserves ARIA roles/labels while docs-tables.css keeps real scrollable tables.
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
    defaultStrategy: 'hover',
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
        'MIT-licensed job queue and durable workflow engine for AI agents, LLM APIs, and GPU fleets. TPM rate limits, GPU tag routing, SSE streaming, SQLite WAL or PostgreSQL 17-19 HA.',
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
      // the <Code> component can only load from there. Latin-only @fontsource cuts ~76 unused
      // Cyrillic/Greek/Vietnamese font files on this English-only site.
      customCss: [
        '@fontsource/ibm-plex-mono/latin-400.css',
        '@fontsource/ibm-plex-mono/latin-500.css',
        '@fontsource/inter/latin-400.css',
        '@fontsource/inter/latin-500.css',
        '@fontsource/inter/latin-600.css',
        '@fontsource/inter/latin-700.css',
        '@fontsource/inter/latin-800.css',
        './src/styles/custom.css',
        './src/styles/table-of-content.css',
      ],
      defaultLocale: 'root',
      locales: {
        root: { label: 'English', lang: 'en' },
      },
      sidebar: [
        {
          label: 'Start Here',
          items: [
            { label: 'Table of Content', link: '/table-of-content/' },
            {
              label: 'Interactive Tutorial',
              link: '/tutorial/',
              badge: { text: 'New', variant: 'tip' },
            },
            { label: 'At a Glance', link: '/guide/introduction/' },
            { label: 'Quick Start', link: '/guide/quickstart/' },
            { label: 'Installation', link: '/guide/installation/' },
            { label: 'From BullMQ', link: '/guide/migration/' },
            { label: 'Comparison', link: '/guide/comparison/' },
          ],
        },
        {
          label: 'Core Concepts',
          collapsed: true,
          items: [
            { label: 'Queue', link: '/guide/queue/' },
            { label: 'Deduplication', link: '/guide/queue/deduplication/' },
            { label: 'Queue Management', link: '/guide/queue/manage/' },
            { label: 'FIFO Groups', link: '/guide/queue/groups/' },
            { label: 'Worker', link: '/guide/worker/' },
            { label: 'Error Handling', link: '/guide/worker/errors/' },
            { label: 'Reliability & Locks', link: '/guide/worker/reliability/' },
            { label: 'CPU-Intensive Workers', link: '/guide/cpu-intensive-workers/' },
            { label: 'Rate Limiting', link: '/guide/rate-limiting/' },
            { label: 'Live Streaming', link: '/guide/streaming/' },
            { label: 'Relay Pub/Sub', link: '/guide/relay/' },
            { label: 'Dead Letter Queue', link: '/guide/dlq/' },
            { label: 'Cron Jobs', link: '/guide/cron/' },
            { label: 'Flows (Parent-Child)', link: '/guide/flow/' },
            { label: 'Simple Mode', link: '/guide/simple-mode/' },
          ],
        },
        {
          label: 'Workflows & AI',
          collapsed: true,
          items: [
            { label: 'Workflow Overview', link: '/guide/workflow/' },
            { label: 'Workflow Quickstart', link: '/guide/workflow/quickstart/' },
            { label: 'Steps & Branching', link: '/guide/workflow/steps/' },
            { label: 'Rollback & Saga', link: '/guide/workflow/rollback/' },
            { label: 'Durability & Engine Ref', link: '/guide/workflow/durability/' },
            { label: 'Human Approvals', link: '/guide/workflow/approval/' },
            { label: 'AI Agents', link: '/guide/workflow/ai-agents/' },
            { label: 'AI Agent SDKs', link: '/guide/workflow/agent-sdks/' },
            { label: 'AI & GPU Queues', link: '/guide/ai-gpu-queues/' },
            { label: 'MCP Server', link: '/guide/mcp/' },
          ],
        },
        {
          label: 'SDKs & Recipes',
          collapsed: true,
          items: [
            { label: 'SDK Overview', link: '/guide/sdks/' },
            { label: 'TypeScript', link: '/guide/sdks/typescript/' },
            { label: 'Python', link: '/guide/sdks/python/' },
            { label: 'Go', link: '/guide/sdks/go/' },
            { label: 'Rust', link: '/guide/sdks/rust/' },
            { label: 'Elysia', link: '/guide/elysia/' },
            { label: 'Hono', link: '/guide/hono/' },
            { label: 'Code Examples', link: '/examples/' },
            { label: 'PostgreSQL HA Example', link: '/examples/postgres-multibroker/' },
            { label: 'Use Cases', link: '/guide/use-cases/' },
          ],
        },
        {
          label: 'Production',
          collapsed: true,
          items: [
            { label: 'Deployment', link: '/guide/deployment/' },
            { label: 'Kubernetes', link: '/guide/kubernetes/' },
            { label: 'Storage & Databases', link: '/guide/databases/' },
            { label: 'Configuration', link: '/guide/configuration/' },
            { label: 'TLS', link: '/guide/tls/' },
            { label: 'Monitoring', link: '/guide/monitoring/' },
            { label: 'CLI', link: '/guide/cli/' },
            { label: 'Troubleshooting', link: '/troubleshooting/' },
            { label: 'FAQ', link: '/faq/' },
          ],
        },
        {
          label: 'Reference & Playgrounds',
          collapsed: true,
          items: [
            { label: 'Simulator', link: '/simulator/' },
            { label: 'K8s Simulator', link: '/k8s-simulator/' },
            { label: 'Video Academy', link: '/academy/' },
            { label: 'API Reference (TypeDoc)', link: '/reference/' },
            { label: 'HTTP API', link: '/api/http/' },
            { label: 'TCP Protocol', link: '/api/tcp/' },
            { label: 'Benchmarks', link: '/guide/benchmarks/' },
            { label: 'Architecture', link: '/architecture/' },
            { label: 'Changelog', link: '/changelog/' },
            { label: 'Contributing', link: '/contributing/' },
          ],
        },
      ],
      head: [
        // Primary Meta Tags (robots, per-page OG/Twitter image+alt, and JSON-LD live in Head.astro)
        {
          tag: 'meta',
          attrs: {
            name: 'author',
            content: 'Egeo Minotti',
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
        // :has() fallback for older Safari/Firefox (adds .bq-has-hero on main)
        {
          tag: 'script',
          attrs: {
            src: '/bq-compat.js',
            defer: true,
          },
        },
        // Click-to-zoom vector lightbox for all 2.5D isometric diagrams (.k8s-iso)
        {
          tag: 'script',
          attrs: {
            src: '/bq-diagram-zoom.js',
            defer: true,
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
    dist404Page(),
    documentationSitemap(lastmodForUrl),
  ],
});

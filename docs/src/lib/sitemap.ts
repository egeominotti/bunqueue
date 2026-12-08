import sitemap, { ChangeFreqEnum } from '@astrojs/sitemap';
import { fileURLToPath } from 'node:url';
import { isNonIndexableContentPath } from './releasePostPolicy';

const DOCS_ROOT = fileURLToPath(new URL('../..', import.meta.url));

/**
 * Route priorities and real git dates. Generated API reference pages, `404`,
 * redirected duplicates, and auto-generated patch release posts stay out (`noindex`).
 */
export function documentationSitemap(lastmodForUrl: (url: string) => string | undefined) {
  return sitemap({
    filter(page) {
      const pathname = new URL(page).pathname;
      return !isNonIndexableContentPath(DOCS_ROOT, pathname);
    },
    serialize(item) {
      const lastmod = lastmodForUrl(item.url);
      if (lastmod) item.lastmod = lastmod;

      const url = new URL(item.url).pathname;

      // Homepage - highest priority
      if (url === '/' || url === '') {
        item.priority = 1.0;
        item.changefreq = ChangeFreqEnum.WEEKLY;
      }
      // Getting started guides - high priority
      else if (url.match(/^\/(guide\/(introduction|installation|quickstart))\//)) {
        item.priority = 0.9;
        item.changefreq = ChangeFreqEnum.WEEKLY;
      }
      // MCP, workflow, benchmarks, comparison, use-cases, and entry points for new readers.
      else if (
        url.match(
          /^\/(guide\/(bun-background-jobs|mcp|workflow|benchmarks|bullmq-benchmark|comparison|use-cases|simple-mode|sdks|migration))\//
        )
      ) {
        item.priority = 0.9;
        item.changefreq = ChangeFreqEnum.WEEKLY;
      }
      // Academy video course, dashboard, and core SDK/server/API docs - high priority
      else if (
        url.match(
          /^\/(academy|guide\/(queue|worker|flow|server|cron|dlq|dashboard|databases|deployment|production|tls)|api)\//
        )
      ) {
        item.priority = 0.8;
        item.changefreq = ChangeFreqEnum.WEEKLY;
      }
      // Advanced guides, integrations, performance, and API reference index - medium priority
      else if (url.match(/^\/(guide\/|architecture\/|reference\/)/)) {
        item.priority = 0.7;
        item.changefreq = ChangeFreqEnum.MONTHLY;
      }
      // Examples, migration, FAQ - medium priority
      else if (url.match(/^\/(examples|faq|troubleshooting)\//)) {
        item.priority = 0.6;
        item.changefreq = ChangeFreqEnum.MONTHLY;
      }
      // Blog index: every release adds a post
      else if (url === '/blog/') {
        item.priority = 0.8;
        item.changefreq = ChangeFreqEnum.WEEKLY;
      }
      // Release posts describe a shipped version and do not change afterwards
      else if (url.match(/^\/blog\/bunqueue-v\d+-\d+-\d+\/$/)) {
        item.priority = 0.6;
        item.changefreq = ChangeFreqEnum.YEARLY;
      }
      // Articles
      else if (url.match(/^\/blog\//)) {
        item.priority = 0.7;
        item.changefreq = ChangeFreqEnum.MONTHLY;
      }
      // Changelog, security, contributing - lower priority
      else {
        item.priority = 0.5;
        item.changefreq = ChangeFreqEnum.MONTHLY;
      }

      return item;
    },
  });
}

import type { AstroIntegration } from 'astro';
import { copyFile, access } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

/**
 * Copies `dist/404/index.html` to `dist/404.html` when `trailingSlash: 'always'`
 * causes Astro to emit `/404/index.html` instead of `/404.html`, so static hosts
 * like Vercel serve Starlight's custom 404 page at the output root.
 */
export async function emitRoot404Html(distRoot: string): Promise<void> {
  const target = join(distRoot, '404.html');
  try {
    await access(target);
    return;
  } catch {
    // Emit root 404.html from the directory 404 output.
  }
  const source = join(distRoot, '404', 'index.html');
  await copyFile(source, target);
}

export function dist404Page(): AstroIntegration {
  return {
    name: 'bunqueue-dist-404',
    hooks: {
      'astro:build:done': async ({ dir, logger }) => {
        await emitRoot404Html(fileURLToPath(dir));
        logger.info('Ensured root 404.html for static hosting');
      },
    },
  };
}

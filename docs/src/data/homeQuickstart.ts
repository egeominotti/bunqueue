import {
  BUN_CLI_SERVER,
  EMBEDDED_RUNTIME,
  FIRST_JOB_OUTPUT,
  SERVER_HEALTH_CHECK,
  SERVER_RUNTIMES,
  dockerRunCommand,
  type FirstJobRuntime,
} from './firstJob';

export interface QuickstartRuntime extends FirstJobRuntime {
  readonly shortLabel: string;
  readonly isEmbedded: boolean;
  readonly langLabel: string;
  readonly sdkHref: string;
  readonly topology: string;
}

export interface DockerVariant {
  readonly tag: string;
  readonly label: string;
  readonly note: string;
  readonly cmd: string;
}

const RUNTIME_META: Record<string, { shortLabel: string; langLabel: string; sdkHref: string }> = {
  embedded: {
    shortLabel: 'Bun (Embedded)',
    langLabel: 'TypeScript',
    sdkHref: '/guide/quickstart/',
  },
  node: { shortLabel: 'Node.js', langLabel: 'JavaScript', sdkHref: '/guide/sdks/typescript/' },
  bun: { shortLabel: 'Bun (Server)', langLabel: 'JavaScript', sdkHref: '/guide/sdks/typescript/' },
  deno: { shortLabel: 'Deno', langLabel: 'TypeScript', sdkHref: '/guide/sdks/typescript/' },
  python: { shortLabel: 'Python', langLabel: 'Python', sdkHref: '/guide/sdks/python/' },
  go: { shortLabel: 'Go', langLabel: 'Go', sdkHref: '/guide/sdks/go/' },
  rust: { shortLabel: 'Rust', langLabel: 'Rust', sdkHref: '/guide/sdks/rust/' },
};

export const QUICKSTART_RUNTIMES: readonly QuickstartRuntime[] = [
  EMBEDDED_RUNTIME,
  ...SERVER_RUNTIMES,
].map((rt) => {
  const meta = RUNTIME_META[rt.id];
  if (!meta) throw new Error(`Missing quickstart metadata for runtime: ${rt.id}`);
  const isEmbedded = rt.id === 'embedded';
  return {
    ...rt,
    shortLabel: meta.shortLabel,
    isEmbedded,
    langLabel: meta.langLabel,
    sdkHref: meta.sdkHref,
    topology: isEmbedded ? 'In-process · Zero server' : 'TCP :6789 · HTTP :6790',
  };
});

export const DOCKER_VARIANTS: readonly DockerVariant[] = [
  {
    tag: 'alpine',
    label: 'Alpine',
    note: 'Compact musl image (default) · AMD64 & ARM64 · persists to bunqueue-data volume.',
    cmd: dockerRunCommand('alpine'),
  },
  {
    tag: 'debian',
    label: 'Debian',
    note: 'Full Debian glibc base with shell and apt · AMD64 & ARM64.',
    cmd: dockerRunCommand('debian'),
  },
  {
    tag: 'slim',
    label: 'Slim',
    note: 'Minimal Debian glibc image with fewer bundled utilities · AMD64 & ARM64.',
    cmd: dockerRunCommand('slim'),
  },
  {
    tag: 'distroless',
    label: 'Distroless',
    note: 'Runtime libraries only, no shell or package manager · smallest attack surface.',
    cmd: dockerRunCommand('distroless'),
  },
];

export { BUN_CLI_SERVER, FIRST_JOB_OUTPUT, SERVER_HEALTH_CHECK };

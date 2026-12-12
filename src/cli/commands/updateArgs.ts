/**
 * Argument parser and help renderer for `bunqueue update` (alias `upgrade`).
 */

export interface UpdateArgs {
  readonly check: boolean;
  readonly force: boolean;
  readonly verifyAttestation: boolean;
  readonly version?: string;
  readonly json: boolean;
  readonly help: boolean;
}

const SEMVER_RE = /^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$/;
const SAFE_CHARS_RE = /^[0-9A-Za-z.-]+$/;

/** Validate and normalize a requested version string into `vX.Y.Z[-pre]`. */
export function normalizeUpdateVersion(raw: string): string {
  const clean = raw.trim().replace(/^v/, '');
  if (
    !clean ||
    !SAFE_CHARS_RE.test(clean) ||
    clean.includes('..') ||
    clean.startsWith('-') ||
    clean.endsWith('-') ||
    !SEMVER_RE.test(clean)
  ) {
    throw new Error(`Invalid version: ${raw} (expected semantic version like 2.9.29)`);
  }
  return `v${clean}`;
}

/** Parse CLI arguments passed after `bunqueue update` / `bunqueue upgrade`. */
export function parseUpdateArgs(args: readonly string[], globalJson = false): UpdateArgs {
  let check = false;
  let force = false;
  let verifyAttestation = false;
  let version: string | undefined;
  let json = globalJson;
  let help = false;

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === '--check') {
      check = true;
    } else if (arg === '--force' || arg === '-f') {
      force = true;
    } else if (arg === '--verify-attestation') {
      verifyAttestation = true;
    } else if (arg === '--json') {
      json = true;
    } else if (arg === '--help' || arg === '-h') {
      help = true;
    } else if (arg === '--version') {
      const value = args[i + 1];
      if (!value || value.startsWith('-')) {
        throw new Error('--version requires a value (e.g. --version 2.9.29)');
      }
      version = normalizeUpdateVersion(value);
      i++;
    } else if (arg.startsWith('--version=')) {
      version = normalizeUpdateVersion(arg.slice('--version='.length));
    } else {
      throw new Error(`Unknown option: ${arg} (run 'bunqueue update --help')`);
    }
  }

  return { check, force, verifyAttestation, version, json, help };
}

/** Render help text for `bunqueue update`. */
export function renderUpdateHelp(): string {
  return `
Usage: bunqueue update [options]
Alias: bunqueue upgrade [options]

Check for updates or self-update a standalone bunqueue binary with mandatory
SHA-256 verification and automatic rollback on smoke-check failure.

Options:
  --check                 Check latest release without modifying disk
  --version <ver>         Install a specific version (e.g. 2.9.29 or v2.9.29)
  -f, --force             Reinstall even when already on the target version
  --verify-attestation    Verify GitHub Sigstore provenance via \`gh attestation verify\`
  --json                  Output structured JSON
  -h, --help              Show this help

Examples:
  bunqueue update
  bunqueue update --check
  bunqueue update --version 2.9.29 --force
  bunqueue update --check --json
`;
}

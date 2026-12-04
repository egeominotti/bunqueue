/** Multi-node endpoint parsing (`--nodes`, `--node`, `BUNQUEUE_NODES`) for `bunqueue top`. */

import { CommandError } from '../commands/types';
import type { TopNodeEndpoint } from './clusterTypes';

const MAX_CLUSTER_NODES = 64;
const INVALID_TOKEN_CHARS = /[\x00-\x1f\x7f-\x9f\s]/;

/** Format a host + port pair with brackets around IPv6 addresses. */
export function formatEndpointAddress(host: string, port: number): string {
  const cleanHost = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
  return `${cleanHost}:${port}`;
}

function parsePort(raw: string, token: string): number {
  if (!/^\d+$/.test(raw)) {
    throw new CommandError(`Invalid node port in "${token}": expected integer 1-65535`);
  }
  const port = Number.parseInt(raw, 10);
  if (!Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new CommandError(`Invalid node port in "${token}": expected integer 1-65535`);
  }
  return port;
}

function parseHostPort(
  rawHostPort: string,
  defaultPort: number,
  original: string
): {
  host: string;
  port: number;
} {
  const value = rawHostPort.trim();
  if (!value) {
    throw new CommandError(`Invalid node endpoint "${original}": host must not be empty`);
  }
  if (value.startsWith('[')) {
    const closeIdx = value.indexOf(']');
    if (closeIdx <= 1) {
      throw new CommandError(`Invalid IPv6 node endpoint "${original}": missing closing "]"`);
    }
    const host = value.slice(1, closeIdx).trim();
    if (!host || INVALID_TOKEN_CHARS.test(host)) {
      throw new CommandError(
        `Invalid IPv6 node endpoint "${original}": host must not be empty or contain whitespace/control characters`
      );
    }
    const rest = value.slice(closeIdx + 1);
    if (!rest) return { host, port: defaultPort };
    if (!rest.startsWith(':') || rest.length === 1) {
      throw new CommandError(`Invalid IPv6 node endpoint "${original}": expected [host]:port`);
    }
    return { host, port: parsePort(rest.slice(1), original) };
  }

  const firstColon = value.indexOf(':');
  const lastColon = value.lastIndexOf(':');
  if (firstColon !== lastColon) {
    throw new CommandError(
      `Invalid node endpoint "${original}": wrap IPv6 hosts in brackets, e.g. [${value}]:${defaultPort}`
    );
  }
  if (firstColon === -1) {
    if (INVALID_TOKEN_CHARS.test(value)) {
      throw new CommandError(
        `Invalid node endpoint "${original}": host must not contain whitespace or control characters`
      );
    }
    return { host: value, port: defaultPort };
  }
  const host = value.slice(0, firstColon).trim();
  const portRaw = value.slice(firstColon + 1).trim();
  if (!host || INVALID_TOKEN_CHARS.test(host)) {
    throw new CommandError(
      `Invalid node endpoint "${original}": host must not be empty or contain whitespace/control characters`
    );
  }
  return { host, port: parsePort(portRaw, original) };
}

function parseSingleEndpoint(raw: string, defaultPort: number): TopNodeEndpoint {
  const token = raw.trim();
  if (!token) {
    throw new CommandError('Node endpoint must not be empty');
  }
  let explicitLabel: string | undefined;
  let hostPortPart = token;
  const atIdx = token.indexOf('@');
  if (atIdx !== -1) {
    explicitLabel = token.slice(0, atIdx).trim();
    hostPortPart = token.slice(atIdx + 1).trim();
    if (!explicitLabel) {
      throw new CommandError(
        `Invalid node endpoint "${token}": label before "@" must not be empty`
      );
    }
    if (INVALID_TOKEN_CHARS.test(explicitLabel)) {
      throw new CommandError(
        `Invalid node endpoint "${token}": label must not contain whitespace or control characters`
      );
    }
  }
  const { host, port } = parseHostPort(hostPortPart, defaultPort, token);
  const address = formatEndpointAddress(host, port);
  const label = explicitLabel ?? address;
  return { id: label, label, host, port };
}

/** Parse one or more comma-separated node specs into deduplicated validated endpoints. */
export function parseNodeEndpoints(
  rawValues: readonly string[],
  defaultPort: number
): readonly TopNodeEndpoint[] {
  const tokens: string[] = [];
  for (const entry of rawValues) {
    const trimmed = entry.trim();
    if (!trimmed) {
      throw new CommandError('--nodes / --node value must not be empty');
    }
    for (const part of trimmed.split(',')) {
      const piece = part.trim();
      if (!piece) {
        throw new CommandError(`Empty entry in node list "${entry}"`);
      }
      tokens.push(piece);
    }
  }
  if (tokens.length === 0) {
    throw new CommandError('--nodes / --node must include at least one endpoint');
  }

  const out: TopNodeEndpoint[] = [];
  const seenAddr = new Set<string>();
  const usedIds = new Set<string>();
  for (const token of tokens) {
    const ep = parseSingleEndpoint(token, defaultPort);
    const addrKey = `${ep.host.toLowerCase()}:${ep.port}`;
    if (seenAddr.has(addrKey)) continue;
    seenAddr.add(addrKey);
    let id = ep.id;
    let suffix = 2;
    while (usedIds.has(id)) {
      id = `${ep.id}#${suffix++}`;
    }
    usedIds.add(id);
    out.push(id === ep.id ? ep : { ...ep, id, label: id });
    if (out.length > MAX_CLUSTER_NODES) {
      throw new CommandError(`Too many cluster nodes: maximum is ${MAX_CLUSTER_NODES}`);
    }
  }
  return out;
}

/** Resolve optional cluster endpoints from `BUNQUEUE_NODES` or `BQ_NODES`. */
export function parseEnvNodeEndpoints(defaultPort: number): readonly TopNodeEndpoint[] | undefined {
  const raw = process.env.BUNQUEUE_NODES?.trim() || process.env.BQ_NODES?.trim();
  if (!raw) return undefined;
  return parseNodeEndpoints([raw], defaultPort);
}

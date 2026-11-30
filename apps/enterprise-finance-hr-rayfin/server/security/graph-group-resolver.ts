import type { GroupResolution } from '../../src/security/access-policy';

/** Assertions supplied by a trusted server after validating a user's Entra v2 token. */
export interface VerifiedUserContext {
  verified: true;
  issuer: string;
  tenantId: string;
  /** Entra user object ID (oid), not an opaque application subject or Rayfin sub. */
  subjectId: string;
  expiresAtMs: number;
}

/** Server-owned, tenant-scoped allowlist; never accept this from a browser. */
export interface GroupResolverConfiguration {
  tenantId: string;
  groupIds: readonly string[];
}

/**
 * Trusted server transport: use an appropriately authorized tenant-bound Graph token,
 * disable redirects, cookies and caching, and return the actual status and parsed JSON.
 * It must not fabricate, truncate or transform pages. No network client is provided here.
 */
export type GraphTransport = (request: {
  url: string;
  method: 'GET';
  redirect: 'error';
  credentials: 'omit';
  cache: 'no-store';
}) => Promise<{ status: number; body: unknown }>;

const objectIdPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const graphOrigin = 'https://graph.microsoft.com';
const maxGroups = 1000;
const maxPages = 100;
const maxObjects = 10000;
const maxUrlLength = 8192;
const objectTypes = new Set(['#microsoft.graph.group', '#microsoft.graph.directoryRole', '#microsoft.graph.administrativeUnit']);

function isObjectId(value: unknown): value is string {
  return typeof value === 'string' && objectIdPattern.test(value);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function continuationUrl(value: unknown, path: string): string | undefined {
  if (typeof value !== 'string' || value.length > maxUrlLength) return undefined;
  try {
    const url = new URL(value);
    const params = [...url.searchParams];
    if (url.origin !== graphOrigin || url.protocol !== 'https:' || url.username || url.password ||
        url.hash || url.pathname !== path || params.length !== 1 ||
        params[0][0] !== '$skiptoken' || !params[0][1]) return undefined;
    return url.href;
  } catch {
    return undefined;
  }
}

/**
 * Resolves only configured groups, not an exhaustive output list. All pages must
 * succeed. Verification and Graph permission coverage are caller prerequisites,
 * not something this function can prove from a TypeScript flag or Graph response.
 */
export async function resolveGraphGroups(
  context: VerifiedUserContext | null | undefined,
  configuration: GroupResolverConfiguration | null | undefined,
  transport: GraphTransport,
  now: () => number = Date.now,
): Promise<GroupResolution> {
  const unavailable: GroupResolution = { status: 'unavailable' };
  try {
    if (typeof window !== 'undefined' || !context || context.verified !== true || !configuration ||
        !isObjectId(context.tenantId) || !isObjectId(context.subjectId) ||
        !isObjectId(configuration.tenantId) ||
        context.tenantId.toLowerCase() !== configuration.tenantId.toLowerCase() ||
        context.issuer !== `https://login.microsoftonline.com/${context.tenantId.toLowerCase()}/v2.0` ||
        !Number.isFinite(context.expiresAtMs) || typeof transport !== 'function' || typeof now !== 'function' ||
        !Array.isArray(configuration.groupIds) || configuration.groupIds.length > maxGroups ||
        !configuration.groupIds.every(isObjectId)) return unavailable;

    const allowed = configuration.groupIds.map((id) => id.toLowerCase());
    if (new Set(allowed).size !== allowed.length) return unavailable;
    const { tenantId, subjectId, expiresAtMs } = context;
    const validTime = () => {
      const current = now();
      return Number.isFinite(current) && current < expiresAtMs;
    };
    if (!validTime()) return unavailable;

    // An empty allowlist cannot grant anything and needs no Graph call.
    if (allowed.length === 0) return { status: 'verified', tenantId, subjectId, expiresAtMs, groupIds: [] };

    const path = `/v1.0/users/${subjectId.toLowerCase()}/transitiveMemberOf`;
    let url = `${graphOrigin}${path}`;
    const visited = new Set<string>();
    const seenObjects = new Set<string>();
    const matches = new Set<string>();
    const allowedSet = new Set(allowed);
    for (let page = 0; page < maxPages; page++) {
      if (!validTime() || visited.has(url)) return unavailable;
      visited.add(url);
      const response = await transport({ url, method: 'GET', redirect: 'error', credentials: 'omit', cache: 'no-store' });
      if (!validTime() || !response || response.status !== 200 || !isRecord(response.body) ||
          !Array.isArray(response.body.value) || Object.hasOwn(response.body, '@odata.deltaLink')) return unavailable;
      for (const object of response.body.value) {
        if (!isRecord(object) || !isObjectId(object.id) || typeof object['@odata.type'] !== 'string' ||
            !objectTypes.has(object['@odata.type'])) return unavailable;
        const id = object.id.toLowerCase();
        if (seenObjects.has(id) || seenObjects.size >= maxObjects) return unavailable;
        seenObjects.add(id);
        if (object['@odata.type'] === '#microsoft.graph.group' && allowedSet.has(id)) matches.add(id);
      }
      if (!Object.hasOwn(response.body, '@odata.nextLink')) {
        if (!validTime()) return unavailable;
        return { status: 'verified', tenantId, subjectId, expiresAtMs, groupIds: allowed.filter((id) => matches.has(id)) };
      }
      const next = continuationUrl(response.body['@odata.nextLink'], path);
      if (!next) return unavailable;
      url = next;
    }
    return unavailable;
  } catch {
    // Do not log tokens, identifiers, Graph errors, or potentially sensitive URLs.
    return unavailable;
  }
}
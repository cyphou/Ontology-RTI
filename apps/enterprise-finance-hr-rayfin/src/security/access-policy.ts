/**
 * Policy calculation only: this module does not authenticate callers, resolve
 * groups, or enforce access. Never trust a browser-supplied context or policy.
 */
export const rolePermissions = {
  reader: ['page.overview', 'page.graph'],
  finance: ['page.finance', 'page.power-bi'],
  hr: ['page.workforce', 'page.exceptions'],
  planner: ['page.planning', 'page.model-inputs', 'proposal.read', 'proposal.create'],
  admin: [
    'page.overview', 'page.finance', 'page.workforce', 'page.planning', 'page.model-inputs',
    'page.exceptions', 'page.graph', 'page.power-bi', 'page.ask-fabric-iq', 'page.security-status',
    'page.administration', 'policy.manage',
  ],
} as const;

export type AccessRole = keyof typeof rolePermissions;
export type AccessPermission = (typeof rolePermissions)[AccessRole][number];

/** Produced only by a future trusted server adapter after authentication and complete group resolution. */
export type GroupResolution =
  | { status: 'unavailable' }
  | {
      status: 'verified';
      tenantId: string;
      subjectId: string;
      expiresAtMs: number;
      groupIds: readonly string[];
    };

/** Loaded from trusted server configuration, never from a browser request. */
export interface AccessPolicyConfiguration {
  tenantId: string;
  bindings: readonly { groupId: string; roles: readonly AccessRole[] }[];
}

export interface AccessDecision {
  roles: AccessRole[];
  permissions: AccessPermission[];
}

const objectIdPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const knownRoles = Object.keys(rolePermissions) as AccessRole[];

function isObjectId(value: unknown): value is string {
  return typeof value === 'string' && objectIdPattern.test(value);
}

function isAccessRole(value: unknown): value is AccessRole {
  return typeof value === 'string' && Object.hasOwn(rolePermissions, value);
}

/**
 * Unavailable, expired, malformed or tenant-mismatched inputs produce no grants.
 * Unknown groups grant nothing; multiple configured groups contribute a union.
 * There are no explicit deny rules or implicit administrator data permissions.
 * The caller must enforce every operation server-side after independently
 * establishing that both inputs are trusted and group resolution is complete.
 */
export function resolveAccessPolicy(
  context: GroupResolution | null | undefined,
  configuration: AccessPolicyConfiguration | null | undefined,
  nowMs = Date.now(),
): AccessDecision {
  const denied: AccessDecision = { roles: [], permissions: [] };
  if (!context || context.status !== 'verified' || !configuration ||
      !isObjectId(context.tenantId) || !isObjectId(context.subjectId) ||
      !isObjectId(configuration.tenantId) ||
      context.tenantId.toLowerCase() !== configuration.tenantId.toLowerCase() ||
      !Number.isFinite(nowMs) || !Number.isFinite(context.expiresAtMs) || context.expiresAtMs <= nowMs ||
      !Array.isArray(context.groupIds) || !context.groupIds.every(isObjectId) ||
      !Array.isArray(configuration.bindings) || !configuration.bindings.every((binding) =>
        binding && isObjectId(binding.groupId) && Array.isArray(binding.roles) && binding.roles.every(isAccessRole),
      )) return denied;

  const groups = new Set(context.groupIds.map((id) => id.toLowerCase()));
  const grantedRoles = new Set<AccessRole>();
  for (const binding of configuration.bindings) {
    if (groups.has(binding.groupId.toLowerCase())) {
      for (const role of binding.roles) grantedRoles.add(role);
    }
  }
  const roles = knownRoles.filter((role) => grantedRoles.has(role));
  const permissions = [...new Set<AccessPermission>(roles.flatMap((role) => [...rolePermissions[role]]))];
  return { roles, permissions };
}

/** Unknown or ungranted permissions are denied. */
export function isAccessPermitted(decision: AccessDecision, permission: string): boolean {
  return decision.permissions.some((granted) => granted === permission);
}
import { describe, expect, it } from 'vitest';
import { isAccessPermitted, resolveAccessPolicy, rolePermissions, type AccessPolicyConfiguration, type AccessRole, type GroupResolution } from './access-policy';

// Test-only identifiers; no tenant or groups are configured by this module.
const tenantId = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';
const subjectId = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb';
const readerGroup = 'cccccccc-cccc-cccc-cccc-cccccccccccc';
const financeGroup = 'dddddddd-dddd-dddd-dddd-dddddddddddd';
const adminGroup = 'eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee';
const unknownGroup = 'ffffffff-ffff-ffff-ffff-ffffffffffff';
const now = 1000;
const context = (groupIds: string[]): GroupResolution => ({ status: 'verified', tenantId, subjectId, expiresAtMs: 2000, groupIds });
const config: AccessPolicyConfiguration = {
  tenantId,
  bindings: [
    { groupId: readerGroup, roles: ['reader'] },
    { groupId: financeGroup, roles: ['finance', 'planner'] },
    { groupId: adminGroup, roles: ['admin'] },
  ],
};
const denied = { roles: [], permissions: [] };

describe('isolated access policy calculation', () => {
  it('fails closed without verified context or configuration', () => {
    expect(resolveAccessPolicy(undefined, config, now)).toEqual(denied);
    expect(resolveAccessPolicy(null, config, now)).toEqual(denied);
    expect(resolveAccessPolicy({ status: 'unavailable' }, config, now)).toEqual(denied);
    expect(resolveAccessPolicy(context([readerGroup]), null, now)).toEqual(denied);
    expect(resolveAccessPolicy(context([readerGroup]), { tenantId, bindings: [] }, now)).toEqual(denied);
  });

  it('denies empty and unknown groups and unknown permissions', () => {
    expect(resolveAccessPolicy(context([]), config, now)).toEqual(denied);
    expect(resolveAccessPolicy(context([unknownGroup]), config, now)).toEqual(denied);
    const decision = resolveAccessPolicy(context([readerGroup, unknownGroup]), config, now);
    expect(decision.roles).toEqual(['reader']);
    expect(isAccessPermitted(decision, 'page.overview')).toBe(true);
    expect(isAccessPermitted(decision, 'page.finance')).toBe(false);
    expect(isAccessPermitted(decision, 'page.not-real')).toBe(false);
  });

  it.each(Object.keys(rolePermissions) as AccessRole[])('grants only the declared permissions for %s', (role) => {
    const policy: AccessPolicyConfiguration = { tenantId: tenantId.toUpperCase(), bindings: [{ groupId: readerGroup, roles: [role] }] };
    const decision = resolveAccessPolicy(context([readerGroup]), policy, now);
    expect(decision.roles).toEqual([role]);
    expect(decision.permissions).toEqual([...rolePermissions[role]]);
    for (const [otherRole, permissions] of Object.entries(rolePermissions)) {
      if (otherRole !== role && role !== 'admin') {
        for (const permission of permissions) {
          if (otherRole === 'admin' && permission.startsWith('page.')) continue;
          expect(isAccessPermitted(decision, permission)).toBe(false);
        }
      }
    }
  });

  it('unions multiple groups and roles without duplicate grants', () => {
    const duplicateConfig: AccessPolicyConfiguration = { ...config, bindings: [...config.bindings, { groupId: readerGroup, roles: ['reader', 'finance'] }] };
    const decision = resolveAccessPolicy(context([readerGroup.toUpperCase(), financeGroup, financeGroup]), duplicateConfig, now);
    expect(decision.roles).toEqual(['reader', 'finance', 'planner']);
    expect(decision.permissions).toEqual([...rolePermissions.reader, ...rolePermissions.finance, ...rolePermissions.planner]);
    expect(isAccessPermitted(decision, 'proposal.create')).toBe(true);
    expect(isAccessPermitted(decision, 'policy.manage')).toBe(false);
  });

  it('gives the app-admin role full page visibility, but no implicit proposal or review data rights', () => {
    const decision = resolveAccessPolicy(context([adminGroup]), config, now);
    expect(decision.roles).toEqual(['admin']);
    for (const permission of [
      'page.overview', 'page.finance', 'page.workforce', 'page.planning', 'page.model-inputs',
      'page.exceptions', 'page.graph', 'page.power-bi', 'page.ask-fabric-iq', 'page.security-status',
      'page.administration', 'policy.manage',
    ]) expect(isAccessPermitted(decision, permission)).toBe(true);
    for (const permission of ['proposal.read', 'proposal.create', 'proposal.delete', 'review.approve']) {
      expect(isAccessPermitted(decision, permission)).toBe(false);
    }
  });

  it('denies expired, mismatched and malformed contexts', () => {
    const valid = context([readerGroup]);
    if (valid.status !== 'verified') throw new Error('test setup');
    expect(resolveAccessPolicy({ ...valid, expiresAtMs: now }, config, now)).toEqual(denied);
    expect(resolveAccessPolicy({ ...valid, expiresAtMs: Number.NaN }, config, now)).toEqual(denied);
    expect(resolveAccessPolicy(valid, config, Number.NaN)).toEqual(denied);
    expect(resolveAccessPolicy({ ...valid, tenantId: unknownGroup }, config, now)).toEqual(denied);
    expect(resolveAccessPolicy({ ...valid, subjectId: '' }, config, now)).toEqual(denied);
    expect(resolveAccessPolicy({ ...valid, groupIds: [readerGroup, 'invalid'] }, config, now)).toEqual(denied);
    expect(resolveAccessPolicy({ ...valid, groupIds: null } as unknown as GroupResolution, config, now)).toEqual(denied);
  });

  it('fails the whole decision closed for malformed configuration, including unknown roles', () => {
    for (const invalid of [
      { tenantId: '', bindings: config.bindings },
      { tenantId, bindings: null },
      { tenantId, bindings: [{ groupId: 'invalid', roles: ['reader'] }] },
      { tenantId, bindings: [{ groupId: readerGroup, roles: null }] },
      { tenantId, bindings: [{ groupId: readerGroup, roles: ['reader', 'superuser'] }] },
      { tenantId, bindings: [...config.bindings, { groupId: unknownGroup, roles: ['superuser'] }] },
    ]) {
      expect(resolveAccessPolicy(context([readerGroup]), invalid as unknown as AccessPolicyConfiguration, now)).toEqual(denied);
    }
  });

  it('keeps assistant access and undefined operations ungranted for every role', () => {
    const decision = resolveAccessPolicy(context([readerGroup, financeGroup, adminGroup]), config, now);
    // The app admin can see every page, but page visibility does not grant data CRUD.
    expect(isAccessPermitted(decision, 'page.ask-fabric-iq')).toBe(true);
    expect(isAccessPermitted(decision, 'proposal.delete')).toBe(false);
    expect(isAccessPermitted(decision, 'review.approve')).toBe(false);
  });
});
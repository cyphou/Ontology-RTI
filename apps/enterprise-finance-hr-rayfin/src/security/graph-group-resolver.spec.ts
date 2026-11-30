import { describe, expect, it, vi } from 'vitest';
import { resolveAccessPolicy } from './access-policy';
import { resolveGraphGroups, type GraphTransport, type VerifiedUserContext } from '../../server/security/graph-group-resolver';

const tenantId = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';
const subjectId = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb';
const groupA = 'cccccccc-cccc-cccc-cccc-cccccccccccc';
const groupB = 'dddddddd-dddd-dddd-dddd-dddddddddddd';
const otherId = 'eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee';
const context: VerifiedUserContext = { verified: true, tenantId, subjectId, issuer: `https://login.microsoftonline.com/${tenantId}/v2.0`, expiresAtMs: 2000 };
const config = { tenantId, groupIds: [groupA, groupB] };
const path = `/v1.0/users/${subjectId}/transitiveMemberOf`;
const url = `https://graph.microsoft.com${path}`;
const next = `${url}?$skiptoken=next`;
const now = () => 1000;
const unavailable = { status: 'unavailable' };
const group = (id: string) => ({ id, '@odata.type': '#microsoft.graph.group' });
const reply = (value: unknown[], link?: string) => ({ status: 200, body: { value, ...(link === undefined ? {} : { '@odata.nextLink': link }) } });
const call = (transport: GraphTransport, ctx = context, cfg = config, clock = now) => resolveGraphGroups(ctx, cfg, transport, clock);

describe('isolated Graph transitive group resolver', () => {
  it('enumerates all pages, accepts limited objects, and returns only allowed groups', async () => {
    const transport = vi.fn<GraphTransport>()
      .mockResolvedValueOnce(reply([group(groupB.toUpperCase()), { id: otherId, '@odata.type': '#microsoft.graph.directoryRole' }], next))
      .mockResolvedValueOnce(reply([group(groupA), { id: 'ffffffff-ffff-ffff-ffff-ffffffffffff', '@odata.type': '#microsoft.graph.administrativeUnit' }]));
    const result = await call(transport);
    expect(result).toEqual({ status: 'verified', tenantId, subjectId, expiresAtMs: 2000, groupIds: [groupA, groupB] });
    expect(transport.mock.calls).toEqual([
      [{ url, method: 'GET', redirect: 'error', credentials: 'omit', cache: 'no-store' }],
      [{ url: next, method: 'GET', redirect: 'error', credentials: 'omit', cache: 'no-store' }],
    ]);
    expect(resolveAccessPolicy(result, { tenantId, bindings: [{ groupId: groupA, roles: ['reader'] }] }, 1000).roles).toEqual(['reader']);
  });

  it('returns no matches for unknown groups and handles an empty allowlist without network', async () => {
    const transport = vi.fn<GraphTransport>().mockResolvedValue(reply([group(otherId), { id: groupA, '@odata.type': '#microsoft.graph.directoryRole' }]));
    expect((await call(transport))).toMatchObject({ status: 'verified', groupIds: [] });
    transport.mockClear();
    expect(await call(transport, context, { tenantId, groupIds: [] })).toMatchObject({ status: 'verified', groupIds: [] });
    expect(transport).not.toHaveBeenCalled();
  });

  it('refuses browser execution and clock failures without making a request', async () => {
    const transport = vi.fn<GraphTransport>();
    vi.stubGlobal('window', {});
    try {
      expect(await call(transport)).toEqual(unavailable);
    } finally {
      vi.unstubAllGlobals();
    }
    expect(await call(transport, context, config, () => { throw new Error('clock'); })).toEqual(unavailable);
    expect(transport).not.toHaveBeenCalled();
  });

  it('rejects missing, unverified, malformed, mismatched and expired inputs before network', async () => {
    const transport = vi.fn<GraphTransport>();
    const invalidContexts: unknown[] = [null, undefined, {}, { ...context, verified: false }, { ...context, tenantId: otherId },
      { ...context, subjectId: 'rayfin-subject' }, { ...context, issuer: `https://evil.example/${tenantId}/v2.0` },
      { ...context, issuer: `https://login.microsoftonline.com/${otherId}/v2.0` }, { ...context, expiresAtMs: 1000 },
      { ...context, expiresAtMs: NaN }];
    for (const input of invalidContexts) expect(await resolveGraphGroups(input as VerifiedUserContext, config, transport, now)).toEqual(unavailable);
    for (const input of [null, {}, { tenantId: otherId, groupIds: [] }, { tenantId, groupIds: [groupA, groupA.toUpperCase()] },
      { tenantId, groupIds: [groupA, 'bad'] }, { tenantId, groupIds: null }, { tenantId, groupIds: Array(1001).fill(groupA) }]) {
      expect(await call(transport, context, input as typeof config)).toEqual(unavailable);
    }
    expect(await call(transport, context, config, () => NaN)).toEqual(unavailable);
    expect(transport).not.toHaveBeenCalled();
  });

  it('denies the entire result when later pages fail or the identity expires', async () => {
    for (const failure of [{ status: 401, body: {} }, { status: 403, body: {} }, { status: 429, body: {} },
      { status: 500, body: {} }, { status: 302, body: {} }, { status: 200, body: {} }]) {
      const transport = vi.fn<GraphTransport>().mockResolvedValueOnce(reply([group(groupA)], next)).mockResolvedValueOnce(failure);
      const result = await call(transport);
      expect(result).toEqual(unavailable);
      expect(resolveAccessPolicy(result, { tenantId, bindings: [{ groupId: groupA, roles: ['reader'] }] }, 1000).roles).toEqual([]);
    }
    const throws = vi.fn<GraphTransport>().mockResolvedValueOnce(reply([group(groupA)], next)).mockRejectedValueOnce(new Error('network'));
    expect(await call(throws)).toEqual(unavailable);
    const expires = vi.fn<GraphTransport>().mockImplementation(async () => { time = 2000; return reply([group(groupA)]); });
    let time = 1000;
    expect(await call(expires, context, config, () => time)).toEqual(unavailable);
  });

  it('snapshots identity and expiry before awaiting the transport', async () => {
    const mutable = { ...context };
    const transport: GraphTransport = async () => {
      mutable.subjectId = otherId;
      mutable.tenantId = otherId;
      mutable.expiresAtMs = 9000;
      return reply([group(groupA)]);
    };
    expect(await call(transport, mutable)).toEqual({ status: 'verified', tenantId, subjectId, expiresAtMs: 2000, groupIds: [groupA] });
  });

  it('rejects malformed, duplicate or incomplete response objects', async () => {
    const responses: unknown[] = [null, [], {}, { value: null }, { value: [null] }, { value: [{ id: groupA }] },
      { value: [{ id: 'bad', '@odata.type': '#microsoft.graph.group' }] },
      { value: [{ id: groupA, '@odata.type': '#microsoft.graph.unknown' }] },
      { value: [group(groupA), group(groupA.toUpperCase())] }, { value: [], '@odata.deltaLink': url },
      { value: [], '@odata.nextLink': null }, { value: [], '@odata.nextLink': '' }];
    for (const body of responses) expect(await call(async () => ({ status: 200, body }))).toEqual(unavailable);
    const duplicateAcrossPages = vi.fn<GraphTransport>().mockResolvedValueOnce(reply([group(groupA)], next)).mockResolvedValueOnce(reply([group(groupA)]));
    expect(await call(duplicateAcrossPages)).toEqual(unavailable);
  });

  it('rejects untrusted, unexpected, malformed or cyclic continuation URLs without fetching them', async () => {
    const links = [`https://graph.microsoft.com.evil.example${path}?$skiptoken=x`, `http://graph.microsoft.com${path}?$skiptoken=x`,
      `https://user@graph.microsoft.com${path}?$skiptoken=x`, `https://graph.microsoft.com:444${path}?$skiptoken=x`,
      `https://graph.microsoft.com/v1.0/users/${otherId}/transitiveMemberOf?$skiptoken=x`, `${url}?$skiptoken=x&extra=y`,
      `${url}?$skiptoken=x&$skiptoken=y`, `${url}?$skiptoken=`, `${url}?$skiptoken=x#fragment`, '/relative', 'x'.repeat(8193)];
    for (const link of links) {
      const transport = vi.fn<GraphTransport>().mockResolvedValue(reply([group(groupA)], link));
      expect(await call(transport)).toEqual(unavailable);
      expect(transport).toHaveBeenCalledTimes(1);
    }
    const cycle = vi.fn<GraphTransport>().mockResolvedValueOnce(reply([], next)).mockResolvedValueOnce(reply([], next));
    expect(await call(cycle)).toEqual(unavailable);
    expect(cycle).toHaveBeenCalledTimes(2);
  });

  it('fails closed at page and object limits', async () => {
    let page = 0;
    const paged: GraphTransport = async () => reply([], `${url}?$skiptoken=${++page}`);
    expect(await call(paged)).toEqual(unavailable);
    expect(page).toBe(100);
    const objects = Array.from({ length: 10001 }, (_, i) => group(`${i.toString(16).padStart(8, '0')}-0000-0000-0000-000000000000`));
    expect(await call(async () => reply(objects))).toEqual(unavailable);
  });
});
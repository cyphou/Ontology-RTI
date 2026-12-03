import { describe, expect, it, vi } from 'vitest';
import { syntheticPlanningMetrics } from './planning-metrics.service';
import type { PlanningWritebackClient } from './planning-writeback.service';
import { buildKpiSnapshots, loadKpiReviewComments, saveKpiReviewComment, validateKpiReviewInput } from './kpi-review.service';

const snapshots = buildKpiSnapshots(syntheticPlanningMetrics, 'live');

describe('KPI review comments', () => {
  it('creates only snapshots of the supported aggregate model metrics', () => {
    expect(snapshots.map((snapshot) => snapshot.key)).toEqual(['budget', 'actual', 'forecast', 'variance', 'variancePercent', 'headcount', 'fte']);
    expect(snapshots.every((snapshot) => snapshot.scopeLabel === 'enterprise · all periods')).toBe(true);
    expect(buildKpiSnapshots(syntheticPlanningMetrics, 'fallback')[0].sourceState).toBe('fallback');
  });

  it('rejects unknown KPIs, non-finite numbers, invalid status and empty or oversized comments', () => {
    expect(validateKpiReviewInput({ metricKey: 'employeeSalary', observedValue: 1, disposition: 'Confirmed', comment: 'ok' })).toContain('supported');
    expect(validateKpiReviewInput({ metricKey: 'budget', observedValue: Infinity, disposition: 'Confirmed', comment: 'ok' })).toContain('invalid');
    expect(validateKpiReviewInput({ metricKey: 'budget', observedValue: 1, disposition: 'Approved', comment: 'ok' })).toContain('status');
    expect(validateKpiReviewInput({ metricKey: 'budget', observedValue: 1, disposition: 'Confirmed', comment: '  ' })).toContain('comment');
    expect(validateKpiReviewInput({ metricKey: 'budget', observedValue: 1, disposition: 'Confirmed', comment: 'x'.repeat(1001) })).toContain('comment');
  });

  it('requires an authenticated Rayfin session and writes a comment snapshot, never source facts', async () => {
    const create = vi.fn().mockResolvedValue({ id: 'review-id' });
    const client = { auth: { getSession: () => ({ isAuthenticated: true, user: { id: 'user-id' } }) }, data: { KpiReviewComment: { create } } } as unknown as PlanningWritebackClient;
    await saveKpiReviewComment(client, snapshots[0], 'Needs review', 'Please verify the aggregate budget source.');
    expect(create).toHaveBeenCalledWith(expect.objectContaining({
      metricKey: 'budget', metricLabel: 'Budget', observedValue: syntheticPlanningMetrics.budget,
      sourceState: 'live', scopeLabel: 'enterprise · all periods', disposition: 'Needs review',
      comment: 'Please verify the aggregate budget source.', reviewerId: 'user-id', createdAt: expect.any(Date),
    }));
    expect(Object.keys(create.mock.calls[0][0])).not.toContain('BudgetAmount');
    const signedOut = { auth: { getSession: () => ({ isAuthenticated: false, user: null }) }, data: { KpiReviewComment: { create } } } as unknown as PlanningWritebackClient;
    await expect(saveKpiReviewComment(signedOut, snapshots[0], 'Confirmed', 'Checked.')).rejects.toThrow('identity is unavailable');
    expect(create).toHaveBeenCalledTimes(1);
  });

  it('filters comments by KPI and limits history to the newest fifty', async () => {
    const execute = vi.fn().mockResolvedValue([]);
    const first = vi.fn().mockReturnValue({ execute });
    const orderBy = vi.fn().mockReturnValue({ first });
    const where = vi.fn().mockReturnValue({ orderBy });
    const select = vi.fn().mockReturnValue({ where });
    const client = { data: { KpiReviewComment: { select } } } as unknown as PlanningWritebackClient;
    await loadKpiReviewComments(client, 'actual');
    expect(where).toHaveBeenCalledWith({ metricKey: { eq: 'actual' } });
    expect(orderBy).toHaveBeenCalledWith({ createdAt: 'desc' });
    expect(first).toHaveBeenCalledWith(50);
  });
});

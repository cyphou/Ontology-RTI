import { describe, expect, it, vi } from 'vitest';
import { intermediateProposal, loadModelInputProposals, parseModelInput, saveModelInputDraft } from './model-inputs.service';
import { syntheticPlanningMetrics } from './planning-metrics.service';
import type { PlanningWritebackClient } from './planning-writeback.service';

describe('model input drafts', () => {
  it('rejects empty, non-finite, negative and out-of-range values', () => {
    for (const value of ['', ' ', '-1', 'Infinity', '100001']) expect(parseModelInput(value, 100000)).toBeUndefined();
    expect(parseModelInput('0', 100000)).toBe(0);
    expect(parseModelInput('12.5', 100000)).toBe(12.5);
  });
  it('calculates intermediate scenarios from baseline to target', () => {
    const baseline = { budget: 100, fte: 10 };
    const target = { budget: 200, fte: 14 };
    expect(intermediateProposal(baseline, target, 0.25)).toEqual({ budget: 125, fte: 11 });
    expect(intermediateProposal(baseline, target, 0.5)).toEqual({ budget: 150, fte: 12 });
    expect(intermediateProposal(baseline, target, 1)).toEqual(target);
    expect(() => intermediateProposal(baseline, target, -1)).toThrow();
  });
  it('loads the latest twenty SQL proposals', async () => {
    const execute = vi.fn().mockResolvedValue([{ proposalId: 'p1' }]);
    const first = vi.fn().mockReturnValue({ execute });
    const orderBy = vi.fn().mockReturnValue({ first });
    const select = vi.fn().mockReturnValue({ orderBy });
    const client = { data: { ModelInputProposal: { select } } } as unknown as PlanningWritebackClient;
    expect(await loadModelInputProposals(client)).toEqual([{ proposalId: 'p1' }]);
    expect(orderBy).toHaveBeenCalledWith({ createdAt: 'desc' });
    expect(first).toHaveBeenCalledWith(20);
  });
  it('saves a numeric proposal without updating model sources', async () => {
    const create = vi.fn().mockResolvedValue({});
    const client = { data: { ModelInputProposal: { create } } } as unknown as PlanningWritebackClient;
    const data = { state: 'fallback' as const, metrics: syntheticPlanningMetrics, message: 'Synthetic' };
    await saveModelInputDraft(client, data, 1500000, 150);
    const payload = create.mock.calls[0][0];
    expect(payload.baselineSource).toBe('synthetic fallback');
    expect(payload).toMatchObject({ proposedBudget: 1500000, proposedFte: 150 });
    await expect(saveModelInputDraft(client, data, -1, 150)).rejects.toThrow('Invalid aggregate input');
    expect(create).toHaveBeenCalledTimes(1);
  });
});
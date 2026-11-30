import type { PlanningMetricsResult } from './planning-metrics.service';
import type { PlanningWritebackClient } from './planning-writeback.service';
import type { ModelInputProposal } from '../../rayfin/data/ModelInputProposal';

export function parseModelInput(value: string, maximum: number): number | undefined {
  if (!value.trim()) return undefined;
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed >= 0 && parsed <= maximum ? parsed : undefined;
}

export async function saveModelInputDraft(client: PlanningWritebackClient, data: PlanningMetricsResult, budget: number, fte: number) {
  if (!Number.isFinite(budget) || budget < 0 || budget > 1e15 || !Number.isFinite(fte) || fte < 0 || fte > 100000) throw new Error('Invalid aggregate input.');
  const proposalId = `model-input-${crypto.randomUUID()}`;
  await client.data.ModelInputProposal.create({
    proposalId,
    createdAt: new Date(),
    baselineSource: data.state === 'live' ? 'live' : 'synthetic fallback',
    proposedBudget: Math.round(budget * 100) / 100,
    proposedFte: Math.round(fte * 100) / 100,
  });
  return proposalId;
}

export function intermediateProposal(baseline: { budget: number; fte: number }, target: { budget: number; fte: number }, fraction: number) {
  if (!Number.isFinite(fraction) || fraction < 0 || fraction > 1) throw new Error('Invalid scenario fraction.');
  return {
    budget: Math.round((baseline.budget + (target.budget - baseline.budget) * fraction) * 100) / 100,
    fte: Math.round((baseline.fte + (target.fte - baseline.fte) * fraction) * 100) / 100,
  };
}

export async function loadModelInputProposals(client: PlanningWritebackClient): Promise<ModelInputProposal[]> {
  return client.data.ModelInputProposal
    .select(['id', 'proposalId', 'createdAt', 'baselineSource', 'proposedBudget', 'proposedFte'])
    .orderBy({ createdAt: 'desc' })
    .first(20)
    .execute();
}
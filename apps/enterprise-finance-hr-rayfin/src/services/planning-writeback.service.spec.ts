import { describe, expect, it, vi } from 'vitest';
import { syntheticPlanningMetrics } from './planning-metrics.service';
import { evaluatePlanningScenario, planningDemoScenarios } from './planning-demo.service';
import { buildAggregateAssumptions, recordPlanningReview, savePlanningScenario, type PlanningWritebackClient } from './planning-writeback.service';

describe('planning writeback payload', () => {
  it('stores only synthetic aggregate assumptions and projection values', () => {
    const scenario = planningDemoScenarios.find((item) => item.id === 'capacity')!;
    const outcome = evaluatePlanningScenario(syntheticPlanningMetrics, scenario);
    const proposedOutcome = { ...outcome, projectedFte: 148.2, projectedVariance: outcome.projectedSpend - 1_300_000 };
    const payload = JSON.parse(buildAggregateAssumptions({
      decisionId: 'capacity',
      scopeLabel: 'Delivery capacity portfolio',
      evidence: ['FTE 145.7', 'Overtime 1.2%'],
      metrics: syntheticPlanningMetrics,
      scenario,
      outcome: proposedOutcome,
      proposedBudget: 1_300_000,
      proposedFte: 148.2,
      planningNote: 'Portfolio-level capacity scenario',
    }));

    expect(payload.dataClassification).toBe('synthetic-aggregate-only');
    expect(payload.decisionId).toBe('capacity');
    expect(payload.baseline).toEqual({ budget: syntheticPlanningMetrics.budget, fte: syntheticPlanningMetrics.fte });
    expect(payload.proposed).toEqual({ budget: 1_300_000, fte: 148.2 });
    expect(payload.planningNote).toBe('Portfolio-level capacity scenario');
    expect(payload.projection).toEqual({ spend: proposedOutcome.projectedSpend, fte: 148.2 });
    expect(JSON.stringify(payload)).not.toMatch(/employeeId|candidateId|salary|email/i);
  });

  it('creates an aggregate draft without marking it reviewed', async () => {
    const create = vi.fn().mockResolvedValue({ id: 'scenario-1', scenarioId: 'draft-1', status: 'Draft' });
    const client = {
      data: {
        PlanningScenario: { findFirst: vi.fn().mockResolvedValue(null), create },
      },
    } as unknown as PlanningWritebackClient;
    const scenario = planningDemoScenarios[0];
    const outcome = evaluatePlanningScenario(syntheticPlanningMetrics, scenario);

    await savePlanningScenario(client, {
      scenarioId: 'draft-1', status: 'Draft', decisionId: 'spend', scopeLabel: 'Finance portfolio',
      evidence: ['Aggregate variance only'], metrics: syntheticPlanningMetrics, scenario, outcome,
      proposedBudget: 1_300_000, proposedFte: 148.2, planningNote: 'Aggregate planning draft',
    });

    expect(create).toHaveBeenCalledWith(expect.objectContaining({ status: 'Draft', scenarioId: 'draft-1' }));
  });

  it('records a planning disposition and note against the scenario', async () => {
    const create = vi.fn().mockResolvedValue({ id: 'review-1' });
    const client = {
      data: {
        PlanningReview: { findFirst: vi.fn().mockResolvedValue(null), create },
      },
    } as unknown as PlanningWritebackClient;

    await recordPlanningReview(client, { scenarioId: 'draft-1', disposition: 'Revise', rationale: 'Revisit the aggregate forecast.' });

    expect(create).toHaveBeenCalledWith(expect.objectContaining({
      scenarioId: 'draft-1',
      decision: 'Revise',
      rationale: 'Revisit the aggregate forecast.',
    }));
  });
});

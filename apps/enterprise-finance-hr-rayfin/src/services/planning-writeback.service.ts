import { initEmbeddedAuth } from '@microsoft/rayfin-auth-provider-fabric';
import { RayfinClient } from '@microsoft/rayfin-client';
import type { PlanningReview } from '../../rayfin/data/PlanningReview';
import type { PlanningScenario } from '../../rayfin/data/PlanningScenario';
import type { DataAppSchema } from '../../rayfin/data/schema';
import type { PlanningDecision } from './planning-decision.service';
import type { PlanningMetrics } from './planning-metrics.service';
import type { PlanningDemoOutcome, PlanningDemoScenario } from './planning-demo.service';

export type PlanningWritebackClient = RayfinClient<DataAppSchema>;

export interface PlanningWritebackState {
  decisionStatus: Partial<Record<PlanningDecision['id'], 'new' | 'in-review' | 'reviewed'>>;
  scenarioIds: Partial<Record<PlanningDecision['id'], string>>;
}

export type PlanningDisposition = 'Proceed' | 'Revise' | 'Defer';

const decisionIds: PlanningDecision['id'][] = ['spend', 'capacity', 'absence', 'recruitment'];

/** Initializes Fabric-hosted authentication; standalone local previews remain read-only. */
export async function connectPlanningWriteback(): Promise<PlanningWritebackClient | undefined> {
  const { VITE_RAYFIN_API_URL, VITE_RAYFIN_PUBLISHABLE_KEY, VITE_FABRIC_WORKSPACE_ID, VITE_FABRIC_ITEM_ID, VITE_FABRIC_PORTAL_URL } = import.meta.env;
  if (!VITE_RAYFIN_API_URL || !VITE_RAYFIN_PUBLISHABLE_KEY || !VITE_FABRIC_WORKSPACE_ID || !VITE_FABRIC_ITEM_ID || !VITE_FABRIC_PORTAL_URL) {
    return undefined;
  }

  const client = new RayfinClient<DataAppSchema>({
    baseUrl: VITE_RAYFIN_API_URL,
    publishableKey: VITE_RAYFIN_PUBLISHABLE_KEY,
    authStorage: true,
  });
  const session = await initEmbeddedAuth(client.auth, {
    workspaceId: VITE_FABRIC_WORKSPACE_ID,
    projectId: VITE_FABRIC_ITEM_ID,
    fabricPortalUrl: VITE_FABRIC_PORTAL_URL,
    returnOrigin: window.location.origin,
  });
  return session ? client : undefined;
}

export function buildAggregateAssumptions(input: {
  decisionId: PlanningDecision['id'];
  scopeLabel: string;
  evidence: string[];
  metrics: PlanningMetrics;
  scenario: PlanningDemoScenario;
  outcome: PlanningDemoOutcome;
  proposedBudget: number;
  proposedFte: number;
  planningNote: string;
}): string {
  return JSON.stringify({
    dataClassification: 'synthetic-aggregate-only',
    decisionId: input.decisionId,
    scopeLabel: input.scopeLabel,
    evidence: input.evidence,
    baseline: { budget: input.metrics.budget, fte: input.metrics.fte },
    proposed: { budget: input.proposedBudget, fte: input.proposedFte },
    planningNote: input.planningNote,
    scenario: { name: input.scenario.label, rationale: input.scenario.rationale },
    projection: { spend: input.outcome.projectedSpend, fte: input.outcome.projectedFte },
  });
}

export async function savePlanningScenario(
  client: PlanningWritebackClient,
  input: {
    scenarioId: string;
    status: 'Draft' | 'In review';
    decisionId: PlanningDecision['id'];
    scopeLabel: string;
    evidence: string[];
    metrics: PlanningMetrics;
    scenario: PlanningDemoScenario;
    outcome: PlanningDemoOutcome;
    proposedBudget: number;
    proposedFte: number;
    planningNote: string;
  },
): Promise<PlanningScenario> {
  const existing = await client.data.PlanningScenario.findFirst({ scenarioId: { eq: input.scenarioId } });
  if (existing) {
    if (existing.status === 'Reviewed') return existing;
    return client.data.PlanningScenario.update({ id: existing.id }, {
      name: `Aggregate review · ${input.scopeLabel}`,
      status: input.status,
      baselineSource: 'EnterpriseFinanceHRModel',
      aggregateAssumptions: buildAggregateAssumptions(input),
    });
  }
  return client.data.PlanningScenario.create({
    scenarioId: input.scenarioId,
    name: `Aggregate review · ${input.scopeLabel}`,
    status: input.status,
    baselineSource: 'EnterpriseFinanceHRModel',
    createdBy: 'Authenticated Fabric session; identity not captured',
    createdAt: new Date(),
    aggregateAssumptions: buildAggregateAssumptions(input),
  });
}

export async function recordPlanningReview(
  client: PlanningWritebackClient,
  input: { scenarioId: string; disposition: PlanningDisposition; rationale: string },
): Promise<PlanningReview> {
  const existing = await client.data.PlanningReview.findFirst({ scenarioId: { eq: input.scenarioId } });
  if (existing) return existing;
  return client.data.PlanningReview.create({
    scenarioId: input.scenarioId,
    decision: input.disposition,
    rationale: input.rationale,
    reviewedBy: 'Authenticated Fabric session; identity not captured',
    reviewedAt: new Date(),
  });
}

export async function loadPlanningWritebackState(client: PlanningWritebackClient): Promise<PlanningWritebackState> {
  const scenarios = await client.data.PlanningScenario
    .select(['id', 'scenarioId', 'name', 'status', 'baselineSource', 'createdBy', 'createdAt', 'aggregateAssumptions'])
    .orderBy({ createdAt: 'desc' })
    .first(100)
    .execute();
  const reviews = await client.data.PlanningReview
    .select(['id', 'scenarioId', 'decision', 'rationale', 'reviewedBy', 'reviewedAt'])
    .orderBy({ reviewedAt: 'desc' })
    .first(100)
    .execute();

  const decisionStatus: PlanningWritebackState['decisionStatus'] = {};
  const scenarioIds: PlanningWritebackState['scenarioIds'] = {};
  const reviewedScenarioIds = new Set(reviews.map((review) => review.scenarioId));
  for (const row of scenarios) {
    let decisionId: PlanningDecision['id'] | undefined;
    try {
      const assumptions = JSON.parse(row.aggregateAssumptions) as { decisionId?: PlanningDecision['id'] };
      if (assumptions.decisionId && decisionIds.includes(assumptions.decisionId)) decisionId = assumptions.decisionId;
    } catch {
      continue;
    }
    if (!decisionId || scenarioIds[decisionId]) continue;
    scenarioIds[decisionId] = row.scenarioId;
    if (row.status === 'Reviewed' || reviewedScenarioIds.has(row.scenarioId)) decisionStatus[decisionId] = 'reviewed';
    else if (row.status === 'In review') decisionStatus[decisionId] = 'in-review';
    else if (row.status === 'Draft') decisionStatus[decisionId] = 'new';
  }
  return { decisionStatus, scenarioIds };
}

export async function markPlanningScenarioReviewed(client: PlanningWritebackClient, scenarioId: string): Promise<void> {
  const scenario = await client.data.PlanningScenario.findFirst({ scenarioId: { eq: scenarioId } });
  if (scenario) await client.data.PlanningScenario.update({ id: scenario.id }, { status: 'Reviewed' });
}

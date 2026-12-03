import type { KpiReviewComment } from '../../rayfin/data/KpiReviewComment';
import type { PlanningWritebackClient } from './planning-writeback.service';
import type { PlanningMetrics } from './planning-metrics.service';

export type ReviewableMetricKey = 'budget' | 'actual' | 'forecast' | 'variance' | 'variancePercent' | 'headcount' | 'fte';
export type KpiReviewDisposition = 'Confirmed' | 'Needs review' | 'Correction suggested';

export interface KpiSnapshot {
  key: ReviewableMetricKey;
  label: string;
  value: number;
  unit: 'currency' | 'number' | 'percent';
  sourceState: 'live' | 'fallback' | 'error';
  scopeLabel: 'enterprise · all periods';
}

const metricLabels: Record<ReviewableMetricKey, string> = {
  budget: 'Budget',
  actual: 'Actual spend',
  forecast: 'Forecast',
  variance: 'Variance',
  variancePercent: 'Variance percentage',
  headcount: 'Headcount snapshots',
  fte: 'FTE snapshots',
};

export function buildKpiSnapshots(metrics: PlanningMetrics, sourceState: KpiSnapshot['sourceState']): KpiSnapshot[] {
  const entries: Array<[ReviewableMetricKey, number, KpiSnapshot['unit']]> = [
    ['budget', metrics.budget, 'currency'],
    ['actual', metrics.actual, 'currency'],
    ['forecast', metrics.forecast, 'currency'],
    ['variance', metrics.variance, 'currency'],
    ['variancePercent', metrics.variancePercent, 'percent'],
    ['headcount', metrics.headcount, 'number'],
    ['fte', metrics.fte, 'number'],
  ];
  return entries.map(([key, value, unit]) => ({
    key,
    label: metricLabels[key],
    value,
    unit,
    sourceState,
    scopeLabel: 'enterprise · all periods',
  }));
}

export function validateKpiReviewInput(input: {
  metricKey: string;
  observedValue: number;
  disposition: string;
  comment: string;
}): string | undefined {
  if (!Object.hasOwn(metricLabels, input.metricKey)) return 'Choose a supported aggregate KPI.';
  if (!Number.isFinite(input.observedValue) || Math.abs(input.observedValue) > 1e15) return 'The captured KPI value is invalid.';
  if (!['Confirmed', 'Needs review', 'Correction suggested'].includes(input.disposition)) return 'Choose a valid review status.';
  if (!input.comment.trim() || input.comment.trim().length > 1000) return 'Add an aggregate-only comment of 1–1000 characters.';
  return undefined;
}

export async function saveKpiReviewComment(
  client: PlanningWritebackClient,
  snapshot: KpiSnapshot,
  disposition: KpiReviewDisposition,
  comment: string,
): Promise<KpiReviewComment> {
  const validation = validateKpiReviewInput({ metricKey: snapshot.key, observedValue: snapshot.value, disposition, comment });
  if (validation) throw new Error(validation);

  const session = client.auth.getSession();
  const reviewerId = session.isAuthenticated ? session.user?.id : undefined;
  if (!reviewerId || reviewerId.length > 96) throw new Error('Authenticated reviewer identity is unavailable.');

  return client.data.KpiReviewComment.create({
    id: crypto.randomUUID(),
    reviewId: `kpi-review-${crypto.randomUUID()}`,
    metricKey: snapshot.key,
    metricLabel: snapshot.label,
    observedValue: Math.round(snapshot.value * 100) / 100,
    sourceState: snapshot.sourceState,
    scopeLabel: snapshot.scopeLabel,
    disposition,
    comment: comment.trim(),
    reviewerId,
    createdAt: new Date(),
  });
}

export async function loadKpiReviewComments(client: PlanningWritebackClient, metricKey: ReviewableMetricKey): Promise<KpiReviewComment[]> {
  return client.data.KpiReviewComment
    .select(['id', 'metricKey', 'metricLabel', 'observedValue', 'sourceState', 'scopeLabel', 'disposition', 'comment', 'reviewerId', 'createdAt'])
    .where({ metricKey: { eq: metricKey } })
    .orderBy({ createdAt: 'desc' })
    .first(50)
    .execute();
}

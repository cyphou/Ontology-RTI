import type { CompensationMetrics } from './compensation.service';

export const HR_MINIMUM_GROUP_SIZE = 5;

export interface AggregateDistributionBucket {
  label: string;
  count: number;
}

export interface AggregateHRInsights {
  employeeCount: number;
  averageBaseSalaryPerFte: number;
  ageBands: AggregateDistributionBucket[];
  sexDistribution: AggregateDistributionBucket[];
  socioProfessionalCategories: AggregateDistributionBucket[];
  suppressedGroups: number;
  sourceLabel: 'synthetic illustration';
}

// Fictional aggregate demo data only: the source employee table has no age or sex columns.
const syntheticAgeBands: AggregateDistributionBucket[] = [
  { label: '18–29', count: 188 },
  { label: '30–39', count: 378 },
  { label: '40–49', count: 315 },
  { label: '50–59', count: 252 },
  { label: '60+', count: 127 },
];

const syntheticSexDistribution: AggregateDistributionBucket[] = [
  { label: 'Femmes', count: 617 },
  { label: 'Hommes', count: 601 },
  { label: 'Autre / non renseigné', count: 42 },
];

const syntheticCspDistribution: AggregateDistributionBucket[] = [
  { label: 'Cadres', count: 390 },
  { label: 'Professions intermédiaires', count: 365 },
  { label: 'Employés', count: 288 },
  { label: 'Opérations', count: 217 },
];

function filterSmallGroups(buckets: AggregateDistributionBucket[]): { visible: AggregateDistributionBucket[]; suppressed: number } {
  const visible = buckets.filter((bucket) => bucket.count >= HR_MINIMUM_GROUP_SIZE);
  return { visible, suppressed: buckets.length - visible.length };
}

export function aggregateHRInsights(
  compensation: CompensationMetrics,
  employeeCount: number,
): AggregateHRInsights {
  const age = filterSmallGroups(syntheticAgeBands);
  const sex = filterSmallGroups(syntheticSexDistribution);
  const csp = filterSmallGroups(syntheticCspDistribution);

  return {
    employeeCount,
    averageBaseSalaryPerFte: compensation.fte > 0 ? compensation.base / compensation.fte : 0,
    ageBands: age.visible,
    sexDistribution: sex.visible,
    socioProfessionalCategories: csp.visible,
    suppressedGroups: age.suppressed + sex.suppressed + csp.suppressed,
    sourceLabel: 'synthetic illustration',
  };
}

export function distributionMaximum(buckets: AggregateDistributionBucket[]): number {
  return Math.max(1, ...buckets.map((bucket) => bucket.count));
}

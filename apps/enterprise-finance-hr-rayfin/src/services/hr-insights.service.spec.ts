import { describe, expect, it } from 'vitest';
import { syntheticCompensation } from './compensation.service';
import { aggregateHRInsights, HR_MINIMUM_GROUP_SIZE } from './hr-insights.service';

describe('aggregate HR insights', () => {
  it('provides synthetic aggregates and suppresses groups below the minimum', () => {
    const insights = aggregateHRInsights(syntheticCompensation, 1260);

    expect(insights.sourceLabel).toBe('synthetic illustration');
    expect(insights.employeeCount).toBe(1260);
    expect(insights.averageBaseSalaryPerFte).toBeCloseTo(syntheticCompensation.base / syntheticCompensation.fte);
    expect([...insights.ageBands, ...insights.sexDistribution, ...insights.socioProfessionalCategories].every((item) => item.count >= HR_MINIMUM_GROUP_SIZE)).toBe(true);
    expect(insights.ageBands.reduce((sum, item) => sum + item.count, 0)).toBe(1260);
    expect(insights.sexDistribution.reduce((sum, item) => sum + item.count, 0)).toBe(1260);
    expect(insights.socioProfessionalCategories.reduce((sum, item) => sum + item.count, 0)).toBe(1260);
  });
});

import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { KpiReviewPanel } from './KpiReviewPanel';
import { syntheticPlanningMetrics } from '../services/planning-metrics.service';
import type { PlanningMetricsResult } from '../services/planning-metrics.service';

const data: PlanningMetricsResult = { metrics: syntheticPlanningMetrics, state: 'fallback', message: 'Synthetic preview' };

describe('KPI validation panel', () => {
  it('labels SQL comments as separate from semantic model and Power BI', () => {
    const html = renderToStaticMarkup(createElement(KpiReviewPanel, { data }));
    expect(html).toContain('Commentaires &amp; validation des KPI');
    expect(html).toContain('ne modifient ni les faits Lakehouse, ni le modèle sémantique, ni le rapport Power BI');
    expect(html).toContain('Write-back séparé, pas dans le modèle.');
  });

  it('offers aggregate KPI snapshots and requires authenticated writeback', () => {
    const html = renderToStaticMarkup(createElement(KpiReviewPanel, { data }));
    for (const kpi of ['Budget', 'Actual spend', 'Forecast', 'Variance', 'Variance percentage', 'Headcount snapshots', 'FTE snapshots']) {
      expect(html).toContain(kpi);
    }
    expect(html).toContain('Correction proposée');
    expect(html).toContain('Reviewer lié à l’ID de session Rayfin');
    expect(html).toContain('Ouvrez l’application via Fabric avec une session authentifiée');
    expect(html).toContain('Aucun commentaire enregistré pour ce KPI.');
  });
});

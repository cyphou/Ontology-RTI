// @vitest-environment jsdom
import { act, createElement } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { KpiReviewPanel } from './KpiReviewPanel';
import type { KpiReviewComment } from '../../rayfin/data/KpiReviewComment';
import type { PlanningWritebackClient } from '../services/planning-writeback.service';
import { syntheticPlanningMetrics } from '../services/planning-metrics.service';
import { loadKpiReviewComments, saveKpiReviewComment } from '../services/kpi-review.service';

vi.mock('../services/kpi-review.service', async (importOriginal) => ({
  ...await importOriginal<typeof import('../services/kpi-review.service')>(),
  loadKpiReviewComments: vi.fn(),
  saveKpiReviewComment: vi.fn(),
}));

describe('KPI review interactions', () => {
  let container: HTMLDivElement;
  let root: Root;
  const client = {} as PlanningWritebackClient;
  const row = (comment: string): KpiReviewComment => ({
    id: comment, reviewId: comment, metricKey: 'budget', metricLabel: 'Budget', observedValue: 100,
    sourceState: 'fallback', scopeLabel: 'enterprise · all periods', disposition: 'Confirmed',
    comment, reviewerId: 'session-user', createdAt: new Date(),
  });
  beforeEach(() => {
    Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true });
    vi.resetAllMocks();
    vi.mocked(loadKpiReviewComments).mockResolvedValue([]);
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(async () => {
    await act(async () => root.unmount());
    container.remove();
  });
  async function mount() {
    await act(async () => root.render(createElement(KpiReviewPanel, {
      data: { metrics: syntheticPlanningMetrics, state: 'fallback', message: 'Synthetic preview' }, client,
    })));
  }
  async function enterComment() {
    const field = container.querySelector('textarea')!;
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value')!.set!.call(field, 'Aggregate checked');
      field.dispatchEvent(new Event('input', { bubbles: true }));
    });
  }
  async function click(selector: string) {
    await act(async () => container.querySelector<HTMLButtonElement>(selector)!.click());
  }

  it('keeps the save confirmation after reloading history and prevents duplicate submissions', async () => {
    let finish!: (value: KpiReviewComment) => void;
    vi.mocked(saveKpiReviewComment).mockReturnValue(new Promise((resolve) => { finish = resolve; }));
    await mount();
    await enterComment();
    await click('.kpi-review-actions button');
    expect(container.querySelector<HTMLTextAreaElement>('textarea')!.disabled).toBe(true);
    expect([...container.querySelectorAll<HTMLButtonElement>('.kpi-choice')].every((button) => button.disabled)).toBe(true);
    await click('.kpi-review-actions button');
    expect(saveKpiReviewComment).toHaveBeenCalledTimes(1);
    vi.mocked(loadKpiReviewComments).mockResolvedValue([row('Persisted review')]);
    await act(async () => finish(row('Persisted review')));
    expect(container.textContent).toContain('Validation enregistrée dans la table SQL');
    expect(container.textContent).toContain('Persisted review');
    expect(container.querySelector('textarea')!.value).toBe('');
    expect(saveKpiReviewComment).toHaveBeenCalledWith(client, expect.objectContaining({ key: 'budget', sourceState: 'fallback' }), 'Confirmed', 'Aggregate checked');
  });

  it('does not present a history failure as a failed write or invite resubmission', async () => {
    await mount();
    vi.mocked(saveKpiReviewComment).mockResolvedValue(row('Saved'));
    vi.mocked(loadKpiReviewComments).mockRejectedValue(new Error('Read unavailable'));
    await enterComment();
    await click('.kpi-review-actions button');
    expect(container.textContent).toContain('Validation enregistrée');
    expect(container.querySelector('[role="alert"]')!.textContent).toContain('sans renvoyer le commentaire');
    expect(container.textContent).not.toContain('Validation non enregistrée');
    expect(container.textContent).not.toContain('Aucun commentaire enregistré');
  });

  it('preserves the draft when the backend refuses a write', async () => {
    vi.mocked(saveKpiReviewComment).mockRejectedValue(new Error('Access denied'));
    await mount();
    await enterComment();
    await click('.kpi-review-actions button');
    expect(container.textContent).toContain('Validation non enregistrée : Access denied');
    expect(container.querySelector('textarea')!.value).toBe('Aggregate checked');
    expect(container.querySelector<HTMLButtonElement>('.kpi-review-actions button')!.disabled).toBe(false);
  });

  it('ignores a manual refresh response after switching to another KPI', async () => {
    await mount();
    let finish!: (value: KpiReviewComment[]) => void;
    vi.mocked(loadKpiReviewComments).mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; }));
    await click('.kpi-history-heading button');
    vi.mocked(loadKpiReviewComments).mockResolvedValue([row('Actual history')]);
    await act(async () => container.querySelectorAll<HTMLButtonElement>('.kpi-choice')[1].click());
    await act(async () => finish([row('Stale budget history')]));
    expect(container.querySelector('#kpi-history-title')!.textContent).toContain('Actual spend');
    expect(container.textContent).toContain('Actual history');
    expect(container.textContent).not.toContain('Stale budget history');
  });
});
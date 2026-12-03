import { afterEach, describe, expect, it, vi } from 'vitest';
import { defaultViewLayout, loadProfileLayouts, moveVisibleTab, normalizeViewLayout, planningViews, saveProfileLayouts } from './view-customization.service';

describe('local profile layouts', () => {
  afterEach(() => vi.unstubAllGlobals());

  it('provides focused presets without mutating defaults', () => {
    expect(defaultViewLayout('hr').hiddenTabs).toContain('Finance');
    expect(defaultViewLayout('finance').hiddenTabs).toContain('Workforce');
    expect(defaultViewLayout('admin').hiddenTabs).toEqual([]);
    const first = defaultViewLayout('hr');
    first.hiddenTabs.length = 0;
    first.visuals.metrics = false;
    expect(defaultViewLayout('hr').hiddenTabs).toContain('Finance');
    expect(defaultViewLayout('hr').visuals.metrics).toBe(true);
  });

  it('normalizes malformed preferences and cannot hide the recovery page', () => {
    expect(normalizeViewLayout(null, 'hr')).toEqual(defaultViewLayout('hr'));
    expect(normalizeViewLayout({ hiddenTabs: ['Enterprise Overview', 'Finance', 'Finance', 'unknown'], visuals: { metrics: false, trend: 'false' }, trendMode: 'script' }, 'overview')).toEqual({
      ...defaultViewLayout('overview'),
      hiddenTabs: ['Finance'], visuals: { metrics: false, signals: true, trend: true, map: true }, trendMode: 'bars',
    });
  });

  it('migrates older layouts and bounds new presentation controls', () => {
    expect(normalizeViewLayout({ hiddenTabs: ['Finance'], trendMode: 'table' }, 'overview')).toEqual({ ...defaultViewLayout('overview'), hiddenTabs: ['Finance'], trendMode: 'table' });
    expect(normalizeViewLayout({ chartHeight: Infinity, kpiColumns: '50', cardStyle: 'url(evil)', showMetricIcons: 'false' }, 'overview')).toEqual(defaultViewLayout('overview'));
    expect(normalizeViewLayout({ chartHeight: -20, kpiColumns: '2', cardStyle: 'minimal', showMetricIcons: false }, 'hr')).toEqual({ ...defaultViewLayout('hr'), chartHeight: 150, kpiColumns: '2', cardStyle: 'minimal', showMetricIcons: false });
    expect(normalizeViewLayout({ chartHeight: 9999, kpiColumns: '4' }, 'overview').chartHeight).toBe(350);
    expect(normalizeViewLayout({ chartHeight: 205.7 }, 'overview').chartHeight).toBe(206);
  });

  it('round-trips layouts and ignores unknown profiles and properties', () => {
    let value: string | null = null;
    const setItem = vi.fn((_key: string, next: string) => { value = next; });
    vi.stubGlobal('window', { localStorage: { getItem: () => value, setItem } });
    const hr = { ...defaultViewLayout('hr'), trendMode: 'table' as const, chartHeight: 250, kpiColumns: '2' as const, cardStyle: 'minimal' as const, showMetricIcons: false };
    expect(saveProfileLayouts({ hr })).toBe(true);
    expect(loadProfileLayouts()).toEqual({ layouts: { hr }, storageAvailable: true });
    value = '{"superadmin":{"hiddenTabs":[]},"hr":{"hiddenTabs":[],"role":"Admin"}}';
    expect(loadProfileLayouts().layouts).toEqual({ hr: { ...defaultViewLayout('hr'), hiddenTabs: [] } });
    value = '{bad';
    expect(loadProfileLayouts()).toEqual({ layouts: {}, storageAvailable: true });
  });

  it('survives missing and denied browser storage', () => {
    vi.stubGlobal('window', undefined);
    expect(loadProfileLayouts()).toEqual({ layouts: {}, storageAvailable: false });
    expect(saveProfileLayouts({})).toBe(false);
    vi.stubGlobal('window', { get localStorage() { throw new Error('denied'); } });
    expect(loadProfileLayouts()).toEqual({ layouts: {}, storageAvailable: false });
    expect(saveProfileLayouts({})).toBe(false);
  });

  it('deduplicates imported order, rejects unknown tabs and appends missing tabs', () => {
    expect(normalizeViewLayout({ tabOrder: ['Power BI', 'Power BI', 'unknown', 123, 'Finance'] }, 'hr').tabOrder).toEqual(['Power BI', 'Finance', ...planningViews.filter((tab) => tab !== 'Power BI' && tab !== 'Finance')]);
    expect(normalizeViewLayout({ tabOrder: null }, 'hr').tabOrder).toEqual([...planningViews]);
    const first = defaultViewLayout('hr');
    first.tabOrder.reverse();
    expect(defaultViewLayout('hr').tabOrder).toEqual([...planningViews]);
  });

  it('moves only visible neighbors without losing hidden tabs or mutating the layout', () => {
    const layout = defaultViewLayout('hr');
    const moved = moveVisibleTab(layout, 'Workforce', -1);
    expect(moved.tabOrder.filter((tab) => !moved.hiddenTabs.includes(tab)).slice(0, 2)).toEqual(['Workforce', 'Enterprise Overview']);
    expect(moved.tabOrder.indexOf('Finance')).toBe(layout.tabOrder.indexOf('Finance'));
    expect(moved.hiddenTabs).toEqual(layout.hiddenTabs);
    expect(layout.tabOrder).toEqual([...planningViews]);
    expect(moveVisibleTab(layout, 'Finance', 1)).toBe(layout);
    expect(moveVisibleTab(layout, 'Enterprise Overview', -1)).toBe(layout);
    expect(moveVisibleTab(layout, 'Security status', 1)).toBe(layout);
    expect(moveVisibleTab(moved, 'Workforce', 1)).toEqual(layout);
  });

  it('migrates profile home pages and rejects hidden or unsupported destinations', () => {
    expect(defaultViewLayout('hr').startView).toBe('Workforce');
    expect(defaultViewLayout('finance').startView).toBe('Finance');
    expect(normalizeViewLayout({}, 'planning').startView).toBe('Planning');
    expect(normalizeViewLayout({ startView: 'KPI review' }, 'finance').startView).toBe('KPI review');
    expect(normalizeViewLayout({ startView: 'Workforce' }, 'finance').startView).toBe('Enterprise Overview');
    expect(normalizeViewLayout({ startView: 'unknown' }, 'hr').startView).toBe('Workforce');
    expect(normalizeViewLayout({ startView: 'Finance', hiddenTabs: ['Finance'] }, 'finance').startView).toBe('Enterprise Overview');
    expect(normalizeViewLayout({ hiddenTabs: ['Workforce'] }, 'hr').startView).toBe('Enterprise Overview');
  });
});
import { getDemoProfileStartView, type DemoProfile } from './appearance-preferences.service';

export const planningViews = ['Enterprise Overview', 'Finance', 'Workforce', 'Planning', 'KPI review', 'Model inputs', 'Exceptions', 'Graph', 'Power BI', 'Ask Fabric IQ', 'Security status', 'Administration'] as const;
export type PlanningView = typeof planningViews[number];
export const visualSections = [
  { key: 'metrics', label: 'Cartes KPI de synthèse' },
  { key: 'signals', label: 'Signaux de la vue d’ensemble' },
  { key: 'trend', label: 'Tendance budget / réalisé / prévision' },
  { key: 'map', label: 'Carte du contexte de planification' },
] as const;
export type ViewLayout = {
  hiddenTabs: PlanningView[];
  tabOrder: PlanningView[];
  startView: PlanningView;
  visuals: Record<typeof visualSections[number]['key'], boolean>;
  trendMode: 'bars' | 'table';
  kpiColumns: 'auto' | '2' | '4';
  cardStyle: 'accent' | 'minimal';
  showMetricIcons: boolean;
  chartHeight: number;
};
export type ProfileLayouts = Partial<Record<DemoProfile, ViewLayout>>;
const storageKey = 'northstar-planning.views.v1';
const profiles: DemoProfile[] = ['overview', 'hr', 'finance', 'planning', 'admin'];

export function defaultViewLayout(profile: DemoProfile): ViewLayout {
  const hidden: Record<DemoProfile, PlanningView[]> = {
    overview: [], admin: [],
    hr: ['Finance', 'Planning', 'Model inputs', 'Graph', 'Administration'],
    finance: ['Workforce', 'Exceptions', 'Graph', 'Administration'],
    planning: ['Workforce', 'Exceptions', 'Administration'],
  };
  return { hiddenTabs: [...hidden[profile]], tabOrder: [...planningViews], startView: getDemoProfileStartView(profile) as PlanningView, visuals: { metrics: true, signals: true, trend: true, map: true }, trendMode: 'bars', kpiColumns: 'auto', cardStyle: 'accent', showMetricIcons: true, chartHeight: 190 };
}

export function normalizeViewLayout(value: unknown, profile: DemoProfile): ViewLayout {
  const defaults = defaultViewLayout(profile);
  if (!value || typeof value !== 'object' || Array.isArray(value)) return defaults;
  const record = value as Record<string, unknown>;
  const visuals = record.visuals && typeof record.visuals === 'object' ? record.visuals as Record<string, unknown> : {};
  const requestedOrder = Array.isArray(record.tabOrder) ? record.tabOrder.filter((tab): tab is PlanningView => planningViews.includes(tab as PlanningView)) : [];
  const hiddenTabs = Array.isArray(record.hiddenTabs)
    ? planningViews.filter((tab) => tab !== 'Enterprise Overview' && (record.hiddenTabs as unknown[]).includes(tab)) : defaults.hiddenTabs;
  const requestedStart = planningViews.includes(record.startView as PlanningView) ? record.startView as PlanningView : defaults.startView;
  return {
    startView: hiddenTabs.includes(requestedStart) ? 'Enterprise Overview' : requestedStart,
    tabOrder: [...new Set([...requestedOrder, ...planningViews])],
    hiddenTabs,
    visuals: Object.fromEntries(visualSections.map(({ key }) => [key, typeof visuals[key] === 'boolean' ? visuals[key] : true])) as ViewLayout['visuals'],
    trendMode: record.trendMode === 'table' ? 'table' : 'bars',
    kpiColumns: record.kpiColumns === '2' || record.kpiColumns === '4' ? record.kpiColumns : 'auto',
    cardStyle: record.cardStyle === 'minimal' ? 'minimal' : 'accent',
    showMetricIcons: record.showMetricIcons !== false,
    chartHeight: typeof record.chartHeight === 'number' && Number.isFinite(record.chartHeight) ? Math.round(Math.max(150, Math.min(350, record.chartHeight))) : 190,
  };
}

export function moveVisibleTab(layout: ViewLayout, tab: PlanningView, direction: -1 | 1): ViewLayout {
  const visible = layout.tabOrder.filter((item) => !layout.hiddenTabs.includes(item));
  const from = visible.indexOf(tab);
  const target = from + direction;
  if (from < 0 || target < 0 || target >= visible.length) return layout;
  const order = [...layout.tabOrder];
  const first = order.indexOf(tab);
  const second = order.indexOf(visible[target]);
  [order[first], order[second]] = [order[second], order[first]];
  return { ...layout, tabOrder: order };
}

export function loadProfileLayouts(): { layouts: ProfileLayouts; storageAvailable: boolean } {
  try {
    if (typeof window === 'undefined') return { layouts: {}, storageAvailable: false };
    const raw = window.localStorage.getItem(storageKey);
    let value: unknown;
    try { value = raw ? JSON.parse(raw) : {}; } catch { value = {}; }
    const record = value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {};
    return { layouts: Object.fromEntries(profiles.filter((profile) => Object.hasOwn(record, profile)).map((profile) => [profile, normalizeViewLayout(record[profile], profile)])), storageAvailable: true };
  } catch { return { layouts: {}, storageAvailable: false }; }
}

export function saveProfileLayouts(layouts: ProfileLayouts): boolean {
  try {
    if (typeof window === 'undefined') return false;
    const safe = Object.fromEntries(profiles.filter((profile) => Object.hasOwn(layouts, profile)).map((profile) => [profile, normalizeViewLayout(layouts[profile], profile)]));
    window.localStorage.setItem(storageKey, JSON.stringify(safe));
    return true;
  } catch { return false; }
}
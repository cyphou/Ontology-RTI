export type AppearancePreferences = {
  palette: 'northstar' | 'ocean' | 'plum';
  density: 'comfortable' | 'compact';
  reducedMotion: boolean;
  demoProfile: DemoProfile;
  spacing: number;
  rounding: number;
};

export type DemoProfile = 'overview' | 'hr' | 'finance' | 'planning' | 'admin';

export const demoProfiles: Array<{ id: DemoProfile; label: string; startView: string }> = [
  { id: 'overview', label: 'Vue d’ensemble', startView: 'Enterprise Overview' },
  { id: 'hr', label: 'Vue RH', startView: 'Workforce' },
  { id: 'finance', label: 'Vue Finance', startView: 'Finance' },
  { id: 'planning', label: 'Vue Planification', startView: 'Planning' },
  { id: 'admin', label: 'Vue Admin · démonstration', startView: 'Administration' },
];

export function getDemoProfileStartView(profile: DemoProfile): string {
  return demoProfiles.find((item) => item.id === profile)?.startView ?? 'Enterprise Overview';
}

export const defaultAppearancePreferences: AppearancePreferences = {
  palette: 'northstar',
  density: 'comfortable',
  reducedMotion: false,
  demoProfile: 'overview',
  spacing: 100,
  rounding: 16,
};

const storageKey = 'northstar-planning.appearance.v1';

function boundedNumber(value: unknown, min: number, max: number, fallback: number): number {
  return typeof value === 'number' && Number.isFinite(value) ? Math.round(Math.max(min, Math.min(max, value))) : fallback;
}

export function normalizeAppearancePreferences(value: unknown): AppearancePreferences {
  const record = value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {};
  return {
    palette: record.palette === 'ocean' || record.palette === 'plum' ? record.palette : 'northstar',
    density: record.density === 'compact' ? 'compact' : 'comfortable',
    reducedMotion: record.reducedMotion === true,
    demoProfile: record.demoProfile === 'hr' || record.demoProfile === 'finance' || record.demoProfile === 'planning' || record.demoProfile === 'admin' ? record.demoProfile : 'overview',
    spacing: boundedNumber(record.spacing, 80, 140, 100),
    rounding: boundedNumber(record.rounding, 4, 24, 16),
  };
}

function browserStorage(): Storage | undefined {
  return typeof window === 'undefined' ? undefined : window.localStorage;
}

export function loadAppearancePreferences(): { preferences: AppearancePreferences; storageAvailable: boolean } {
  try {
    const storage = browserStorage();
    if (!storage) return { preferences: { ...defaultAppearancePreferences }, storageAvailable: false };
    const raw = storage.getItem(storageKey);
    if (!raw) return { preferences: { ...defaultAppearancePreferences }, storageAvailable: true };
    let value: unknown;
    try { value = JSON.parse(raw); } catch { value = null; }
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      return { preferences: { ...defaultAppearancePreferences }, storageAvailable: true };
    }
    return {
      preferences: normalizeAppearancePreferences(value),
      storageAvailable: true,
    };
  } catch {
    return { preferences: { ...defaultAppearancePreferences }, storageAvailable: false };
  }
}

export function saveAppearancePreferences(preferences: AppearancePreferences): boolean {
  try {
    const storage = browserStorage();
    if (!storage) return false;
    storage.setItem(storageKey, JSON.stringify(normalizeAppearancePreferences(preferences)));
    return true;
  } catch { return false; }
}

export function resetAppearancePreferences(): boolean {
  try {
    const storage = browserStorage();
    if (!storage) return false;
    storage.removeItem(storageKey);
    return true;
  } catch { return false; }
}
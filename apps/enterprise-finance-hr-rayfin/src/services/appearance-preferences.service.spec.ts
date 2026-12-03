import { afterEach, describe, expect, it, vi } from 'vitest';
import { defaultAppearancePreferences, loadAppearancePreferences, resetAppearancePreferences, saveAppearancePreferences } from './appearance-preferences.service';

describe('browser appearance storage', () => {
  afterEach(() => vi.unstubAllGlobals());

  function useStorage(initial: string | null = null) {
    let value = initial;
    const storage = {
      getItem: vi.fn(() => value),
      setItem: vi.fn((_key: string, next: string) => { value = next; }),
      removeItem: vi.fn(() => { value = null; }),
    };
    vi.stubGlobal('window', { localStorage: storage });
    return storage;
  }

  it('round-trips only display choices and removes them on reset', () => {
    const storage = useStorage();
    const preferences = { palette: 'plum', density: 'compact', reducedMotion: true, demoProfile: 'finance', spacing: 125, rounding: 20 } as const;
    expect(saveAppearancePreferences(preferences)).toBe(true);
    expect(JSON.parse(storage.setItem.mock.calls[0][1])).toEqual(preferences);
    expect(loadAppearancePreferences()).toEqual({ preferences, storageAvailable: true });
    expect(resetAppearancePreferences()).toBe(true);
    expect(loadAppearancePreferences().preferences).toEqual(defaultAppearancePreferences);
  });

  it('falls back safely for malformed JSON, unexpected types and unsupported values', () => {
    for (const raw of ['{', 'null', '[]', '42', '"plum"']) {
      useStorage(raw);
      expect(loadAppearancePreferences()).toEqual({ preferences: defaultAppearancePreferences, storageAvailable: true });
    }
    useStorage('{"palette":"url(evil)","density":"wide","reducedMotion":"true"}');
    expect(loadAppearancePreferences().preferences).toEqual(defaultAppearancePreferences);
    useStorage('{"palette":"ocean","density":"compact","reducedMotion":true,"demoProfile":"finance","spacing":125,"rounding":20,"identity":"ignored"}');
    expect(loadAppearancePreferences().preferences).toEqual({ palette: 'ocean', density: 'compact', reducedMotion: true, demoProfile: 'finance', spacing: 125, rounding: 20 });
    useStorage('{"demoProfile":"superadmin","spacing":100000,"rounding":-10}');
    expect(loadAppearancePreferences().preferences).toEqual({ ...defaultAppearancePreferences, spacing: 140, rounding: 4 });
  });

  it('survives denied storage access and read, write and remove failures', () => {
    vi.stubGlobal('window', { get localStorage() { throw new Error('denied'); } });
    expect(loadAppearancePreferences()).toEqual({ preferences: defaultAppearancePreferences, storageAvailable: false });
    expect(saveAppearancePreferences(defaultAppearancePreferences)).toBe(false);
    expect(resetAppearancePreferences()).toBe(false);
    vi.stubGlobal('window', { localStorage: {
      getItem: () => { throw new Error('read'); },
      setItem: () => { throw new Error('quota'); },
      removeItem: () => { throw new Error('remove'); },
    } });
    expect(loadAppearancePreferences().storageAvailable).toBe(false);
    expect(saveAppearancePreferences(defaultAppearancePreferences)).toBe(false);
    expect(resetAppearancePreferences()).toBe(false);
  });

  it('works without a browser', () => {
    vi.stubGlobal('window', undefined);
    expect(loadAppearancePreferences().preferences).toEqual(defaultAppearancePreferences);
    expect(saveAppearancePreferences(defaultAppearancePreferences)).toBe(false);
    expect(resetAppearancePreferences()).toBe(false);
  });
});
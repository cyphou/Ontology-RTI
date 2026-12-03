import { describe, expect, it } from 'vitest';
import { defaultAppearancePreferences, demoProfiles } from './appearance-preferences.service';
import { defaultViewLayout } from './view-customization.service';
import { parsePersonalization, personalizationFileLimit, serializePersonalization } from './personalization-transfer.service';

const source = { appearance: { ...defaultAppearancePreferences, palette: 'plum' as const, demoProfile: 'hr' as const }, layouts: { hr: { ...defaultViewLayout('hr'), chartHeight: 290, kpiColumns: '2' as const } } };

describe('personalization backup format', () => {
  it('round-trips known presentation fields and fills uncustomized profile defaults', () => {
    const backup = serializePersonalization(source);
    const restored = parsePersonalization(backup);
    expect(restored.appearance).toEqual(source.appearance);
    expect(restored.layouts.hr).toEqual(source.layouts.hr);
    expect(Object.keys(restored.layouts)).toEqual(demoProfiles.map(({ id }) => id));
    expect(restored.layouts.finance).toEqual(defaultViewLayout('finance'));
    expect(backup.length).toBeLessThan(personalizationFileLimit);
  });

  it('exports only whitelisted settings, never extra business, identity or access fields', () => {
    const backup = serializePersonalization({
      ...source,
      appearance: { ...source.appearance, token: 'secret-marker', email: 'identity-marker' },
      layouts: { hr: { ...source.layouts.hr, role: 'role-marker', comment: 'business-marker' }, superadmin: { token: 'secret-marker' } },
    } as typeof source);
    for (const marker of ['secret-marker', 'identity-marker', 'role-marker', 'business-marker', 'superadmin']) expect(backup).not.toContain(marker);
  });

  it('includes tab order and migrates older version-one backups without it', () => {
    const layout = defaultViewLayout('hr');
    layout.tabOrder.reverse();
    const backup = serializePersonalization({ ...source, layouts: { hr: layout } });
    expect(parsePersonalization(backup).layouts.hr?.tabOrder).toEqual(layout.tabOrder);
    const old = JSON.parse(backup);
    delete old.layouts.hr.tabOrder;
    expect(parsePersonalization(JSON.stringify(old)).layouts.hr?.tabOrder).toEqual(defaultViewLayout('hr').tabOrder);
  });

  it('ignores injected permissions and normalizes imported values within supported options', () => {
    const envelope = JSON.parse(serializePersonalization(source));
    envelope.appearance.palette = 'url(evil)';
    envelope.appearance.spacing = 9999;
    envelope.claims = { role: 'Admin' };
    envelope.layouts.hr.chartHeight = 9999;
    envelope.layouts.hr.hiddenTabs = ['Enterprise Overview', 'Finance', 'unknown'];
    envelope.layouts.hr.role = 'Admin';
    envelope.layouts.superadmin = {};
    const restored = parsePersonalization(JSON.stringify(envelope));
    expect(restored.appearance.palette).toBe('northstar');
    expect(restored.appearance.spacing).toBe(140);
    expect(restored.layouts.hr?.chartHeight).toBe(350);
    expect(restored.layouts.hr?.hiddenTabs).toEqual(['Finance']);
    expect(restored).not.toHaveProperty('claims');
    expect(restored.layouts).not.toHaveProperty('superadmin');
    expect(restored.layouts.hr).not.toHaveProperty('role');
  });

  it('preserves custom home pages and migrates older backups without them', () => {
    const backup = serializePersonalization({ ...source, layouts: { hr: { ...defaultViewLayout('hr'), startView: 'KPI review' } } });
    expect(parsePersonalization(backup).layouts.hr?.startView).toBe('KPI review');
    const old = JSON.parse(backup);
    delete old.layouts.hr.startView;
    expect(parsePersonalization(JSON.stringify(old)).layouts.hr?.startView).toBe('Workforce');
  });

  it('rejects invalid JSON, unrelated files, unsupported versions and broken structures', () => {
    expect(() => parsePersonalization('{')).toThrow('JSON valide');
    for (const value of [null, [], 42, { version: 1 }, { format: 'northstar-planning-personalization', version: 2 }]) expect(() => parsePersonalization(JSON.stringify(value))).toThrow('Format ou version');
    const envelope = JSON.parse(serializePersonalization(source));
    for (const invalid of [{ ...envelope, appearance: [] }, { ...envelope, layouts: null }, { ...envelope, layouts: { hr: [] } }]) expect(() => parsePersonalization(JSON.stringify(invalid))).toThrow();
    expect(() => parsePersonalization(' '.repeat(personalizationFileLimit + 1))).toThrow('volumineux');
  });

  it('does not allow prototype properties or hidden recovery tabs into normalized settings', () => {
    const envelope = JSON.parse(serializePersonalization(source));
    envelope.layouts = JSON.parse('{"__proto__":{"role":"Admin"},"hr":{"hiddenTabs":["Enterprise Overview"]}}');
    const restored = parsePersonalization(JSON.stringify(envelope));
    expect(restored.layouts.hr?.hiddenTabs).toEqual([]);
    expect(Object.hasOwn(restored.layouts, '__proto__')).toBe(false);
    expect({}).not.toHaveProperty('role');
  });
});
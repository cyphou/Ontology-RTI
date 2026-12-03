import { demoProfiles, normalizeAppearancePreferences, type AppearancePreferences } from './appearance-preferences.service';
import { normalizeViewLayout, type ProfileLayouts } from './view-customization.service';

export const personalizationFileLimit = 64 * 1024;
export type PersonalizationSettings = { appearance: AppearancePreferences; layouts: ProfileLayouts };
const format = 'northstar-planning-personalization';

function isRecord(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

/** Whitelist presentation fields; never export browser storage, identities, claims or business data. */
function normalizeTransferSettings(appearance: unknown, layouts: Record<string, unknown>): PersonalizationSettings {
  return {
    appearance: normalizeAppearancePreferences(appearance),
    layouts: Object.fromEntries(demoProfiles.map(({ id }) => [id, normalizeViewLayout(layouts[id], id)])),
  };
}

export function serializePersonalization(settings: PersonalizationSettings): string {
  const safe = normalizeTransferSettings(settings.appearance, settings.layouts);
  return JSON.stringify({ format, version: 1, ...safe }, null, 2);
}

export function parsePersonalization(text: string): PersonalizationSettings {
  if (text.length > personalizationFileLimit) throw new Error('Fichier trop volumineux : maximum 64 Ko.');
  let value: unknown;
  try { value = JSON.parse(text); } catch { throw new Error('Le fichier ne contient pas un JSON valide.'); }
  if (!isRecord(value) || value.format !== format || value.version !== 1) throw new Error('Format ou version de sauvegarde non pris en charge.');
  if (!isRecord(value.appearance) || !isRecord(value.layouts)) throw new Error('Sauvegarde incomplète : apparence et vues requises.');
  for (const { id } of demoProfiles) {
    if (Object.hasOwn(value.layouts, id) && !isRecord(value.layouts[id])) throw new Error('Un profil de la sauvegarde est invalide.');
  }
  return normalizeTransferSettings(value.appearance, value.layouts);
}
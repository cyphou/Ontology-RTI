import type { AppearancePreferences } from '../services/appearance-preferences.service';

type Props = {
  preferences: AppearancePreferences;
  storageAvailable: boolean;
  onChange: (preferences: AppearancePreferences) => void;
  onReset: () => void;
};

export function AppearanceSettings({ preferences, storageAvailable, onChange, onReset }: Props) {
  return <details className="appearance-settings">
    <summary>Appearance</summary>
    <div className="appearance-panel">
      <h2>Appearance preferences</h2>
      <p>Saved only in this browser, shared by accounts using it, and not synchronized or tied to your identity.</p>
      {!storageAvailable && <p className="appearance-warning" role="status">Browser storage is unavailable. Changes apply for this session only and may not persist after reload.</p>}
      <div className="appearance-controls">
        <label>Color palette
          <select value={preferences.palette} onChange={(event) => onChange({ ...preferences, palette: event.target.value as AppearancePreferences['palette'] })}>
            <option value="northstar">Northstar teal</option><option value="ocean">Ocean blue</option><option value="plum">Plum</option>
          </select>
        </label>
        <label>Spacing
          <select value={preferences.density} onChange={(event) => onChange({ ...preferences, density: event.target.value as AppearancePreferences['density'] })}>
            <option value="comfortable">Comfortable</option><option value="compact">Compact</option>
          </select>
        </label>
        <label className="appearance-range">Espacement des cartes <output htmlFor="appearance-spacing">{preferences.spacing}%</output>
          <input id="appearance-spacing" type="range" min="80" max="140" step="5" value={preferences.spacing} onChange={(event) => onChange({ ...preferences, spacing: Number(event.target.value) })} />
        </label>
        <label className="appearance-range">Coins arrondis <output htmlFor="appearance-rounding">{preferences.rounding}px</output>
          <input id="appearance-rounding" type="range" min="4" max="24" step="2" value={preferences.rounding} onChange={(event) => onChange({ ...preferences, rounding: Number(event.target.value) })} />
        </label>
        <label className="appearance-motion"><input type="checkbox" checked={preferences.reducedMotion} onChange={(event) => onChange({ ...preferences, reducedMotion: event.target.checked })} /> Reduce animation</label>
      </div>
      <p>System reduced-motion settings are always respected. Embedded Power BI reports keep their own appearance.</p>
      <button type="button" onClick={onReset}>Reset appearance to defaults</button>
    </div>
  </details>;
}
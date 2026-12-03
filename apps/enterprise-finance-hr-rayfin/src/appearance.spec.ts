// @vitest-environment jsdom
import { act, createElement } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import App from './App';
import { defaultAppearancePreferences } from './services/appearance-preferences.service';
import { defaultViewLayout } from './services/view-customization.service';
import { serializePersonalization } from './services/personalization-transfer.service';

vi.mock('./services/planning-metrics.service', async (importOriginal) => {
  const original = await importOriginal<typeof import('./services/planning-metrics.service')>();
  return { ...original, loadPlanningMetrics: vi.fn(async () => ({ metrics: original.syntheticPlanningMetrics, state: 'fallback' as const, message: 'Synthetic preview' })) };
});
vi.mock('./services/planning-writeback.service', async (importOriginal) => {
  const original = await importOriginal<typeof import('./services/planning-writeback.service')>();
  return { ...original, connectPlanningWriteback: vi.fn(async () => undefined) };
});

describe('appearance controls', () => {
  let container: HTMLDivElement;
  let root: Root;
  beforeEach(async () => {
    Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true });
    localStorage.clear();
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
    await act(async () => { root.render(createElement(App)); });
  });
  afterEach(async () => {
    await act(async () => { root.unmount(); });
    container.remove();
    vi.restoreAllMocks();
  });

  function main() { return container.querySelector('main')!; }
  async function select(index: number, value: string) {
    const field = container.querySelectorAll<HTMLSelectElement>('.appearance-settings select')[index];
    await act(async () => { field.value = value; field.dispatchEvent(new Event('change', { bubbles: true })); });
  }
  async function setRange(id: string, value: string) {
    const field = container.querySelector<HTMLInputElement>(`#${id}`)!;
    await act(async () => { Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')?.set?.call(field, value); field.dispatchEvent(new Event('input', { bubbles: true })); field.dispatchEvent(new Event('change', { bubbles: true })); });
  }
  async function click(element: HTMLElement) {
    await act(async () => { element.click(); });
  }

  async function copyButton(text: string) {
    await click([...container.querySelectorAll<HTMLButtonElement>('.profile-layout-copy button')].find((button) => button.textContent === text)!);
  }

  it('copies only a confirmed source layout and preserves appearance and other profiles', async () => {
    await select(0, 'plum');
    await copyButton('Prévisualiser la copie');
    expect(container.querySelector('.profile-layout-copy')!.textContent).toContain('Vue RH → Vue d’ensemble');
    expect(container.querySelectorAll('.view-nav button')).toHaveLength(12);
    expect(localStorage.getItem('northstar-planning.views.v1')).toBeNull();
    await copyButton('Annuler la copie');
    expect(container.querySelector('.profile-layout-copy')!.textContent).toContain('aucun réglage modifié');
    await copyButton('Prévisualiser la copie');
    await copyButton('Confirmer la copie');
    expect(container.querySelectorAll('.view-nav button')).toHaveLength(7);
    expect(main().dataset).toMatchObject({ palette: 'plum', demoProfile: 'overview' });
    const saved = JSON.parse(localStorage.getItem('northstar-planning.views.v1')!);
    expect(Object.keys(saved)).toEqual(['overview']);
    expect(saved.overview).toEqual(defaultViewLayout('hr'));
    await act(async () => { root.unmount(); root = createRoot(container); root.render(createElement(App)); });
    expect(container.querySelector('[aria-label="Workforce view"]')).not.toBeNull();
    expect(main().dataset.palette).toBe('plum');
    await click(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet Finance"]')!);
    const profile = container.querySelector<HTMLSelectElement>('[aria-label="Profil de démonstration"]')!;
    await act(async () => { profile.value = 'hr'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelectorAll('.view-nav button')).toHaveLength(7);
    expect(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet Finance"]')!.checked).toBe(false);
  });

  it('discards a copy preview when changing source or destination', async () => {
    await copyButton('Prévisualiser la copie');
    const source = container.querySelector<HTMLSelectElement>('[aria-label="Profil source à copier"]')!;
    expect([...source.options].map((option) => option.value)).not.toContain('overview');
    await act(async () => { source.value = 'finance'; source.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('[aria-label="Aperçu de la copie du profil"]')).toBeNull();
    await copyButton('Prévisualiser la copie');
    const profile = container.querySelector<HTMLSelectElement>('[aria-label="Profil de démonstration"]')!;
    await act(async () => { profile.value = 'hr'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('[aria-label="Aperçu de la copie du profil"]')).toBeNull();
    expect(container.querySelector<HTMLSelectElement>('[aria-label="Profil source à copier"]')!.value).toBe('overview');
    expect(localStorage.getItem('northstar-planning.views.v1')).toBeNull();
  });

  it('copies in memory when storage fails and leaves a hidden current page safely', async () => {
    await click([...container.querySelectorAll<HTMLButtonElement>('.view-nav button')].find((button) => button.textContent === 'Finance')!);
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('denied'); });
    await copyButton('Prévisualiser la copie');
    await copyButton('Confirmer la copie');
    expect(container.querySelector('[aria-label="Enterprise Overview view"]')).not.toBeNull();
    expect(container.querySelectorAll('.view-nav button')).toHaveLength(7);
    expect(container.querySelector('.profile-layout-copy')!.textContent).toContain('cette session seulement');
    expect(localStorage.getItem('northstar-planning.views.v1')).toBeNull();
  });

  it('groups profile, appearance and views behind a top-right personalization button', async () => {
    const trigger = container.querySelector<HTMLButtonElement>('.app-header .personalization-trigger')!;
    const panel = container.querySelector<HTMLElement>('.personalization-panel')!;
    expect(panel.hidden).toBe(true);
    expect(trigger.getAttribute('aria-expanded')).toBe('false');
    expect(panel.querySelector('.profile-switcher')).not.toBeNull();
    expect(panel.querySelector('.appearance-settings')).not.toBeNull();
    expect(panel.querySelector('.view-customization')).not.toBeNull();
    await click(trigger);
    expect(panel.hidden).toBe(false);
    expect(trigger.getAttribute('aria-expanded')).toBe('true');
    expect(document.activeElement).toBe(panel.querySelector('[aria-label="Fermer la personnalisation"]'));
    await act(async () => { document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true })); });
    expect(panel.hidden).toBe(true);
    expect(document.activeElement).toBe(trigger);
    await click(trigger);
    await click(panel.querySelector<HTMLButtonElement>('[aria-label="Fermer la personnalisation"]')!);
    expect(panel.hidden).toBe(true);
    await click(trigger);
    await act(async () => { document.body.dispatchEvent(new Event('pointerdown', { bubbles: true })); });
    expect(panel.hidden).toBe(true);
  });

  it('applies, persists, restores and resets all choices across reloads and navigation', async () => {
    expect(container.textContent).toContain('shared by accounts using it');
    expect(container.textContent).toContain('not synchronized or tied to your identity');
    expect(container.textContent).toContain('aucun droit n’est modifié');
    expect(container.querySelector('summary')?.textContent).toBe('Appearance');
    await select(0, 'ocean');
    await select(1, 'compact');
    await click(container.querySelector<HTMLInputElement>('.appearance-motion input')!);
    expect(main().dataset).toMatchObject({ palette: 'ocean', density: 'compact', reducedMotion: 'true' });
    expect(JSON.parse(localStorage.getItem('northstar-planning.appearance.v1')!)).toEqual({
      palette: 'ocean', density: 'compact', reducedMotion: true, demoProfile: 'overview', spacing: 100, rounding: 16,
    });
    const finance = Array.from(container.querySelectorAll<HTMLButtonElement>('.view-nav button')).find((button) => button.textContent === 'Finance')!;
    await click(finance);
    expect(main().dataset.palette).toBe('ocean');
    expect(container.querySelector('[aria-label="Finance view"]')).not.toBeNull();
    await act(async () => { root.unmount(); root = createRoot(container); root.render(createElement(App)); });
    expect(main().dataset).toMatchObject({ palette: 'ocean', density: 'compact', reducedMotion: 'true' });
    await select(0, 'plum');
    expect(main().dataset.palette).toBe('plum');
    await click(container.querySelector<HTMLButtonElement>('.appearance-panel button')!);
    expect(main().dataset).toMatchObject({ palette: 'northstar', density: 'comfortable', reducedMotion: 'false' });
    expect(main().style.getPropertyValue('--appearance-gap')).toBe('12px');
    expect(main().style.getPropertyValue('--appearance-rounding')).toBe('16px');
    expect(localStorage.getItem('northstar-planning.appearance.v1')).toBeNull();
  });

  it('applies spacing and rounding sliders while preserving visible navigation', async () => {
    await setRange('appearance-spacing', '135');
    await setRange('appearance-rounding', '22');
    expect(main().style.getPropertyValue('--appearance-gap')).toBe('16.2px');
    expect(main().style.getPropertyValue('--appearance-rounding')).toBe('22px');
    expect(container.textContent).toContain('135%');
    expect(container.textContent).toContain('22px');
    expect(JSON.parse(localStorage.getItem('northstar-planning.appearance.v1')!).spacing).toBe(135);
  });

  it('uses profile-specific tabs without changing authorization and keeps customization reachable', async () => {
    const profile = container.querySelector<HTMLSelectElement>('[aria-label="Profil de démonstration"]')!;
    await act(async () => { profile.value = 'hr'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(main().dataset.demoProfile).toBe('hr');
    expect(container.querySelector('[aria-label="Workforce view"]')).not.toBeNull();
    expect(container.querySelectorAll('.view-nav button')).toHaveLength(7);
    expect([...container.querySelectorAll('.view-nav button')].map((button) => button.textContent)).not.toContain('Finance');
    expect(container.querySelector('.view-customization')).not.toBeNull();
    expect(container.querySelector('.profile-switcher small')?.textContent).toContain('aucun droit n’est modifié');
    expect(JSON.parse(localStorage.getItem('northstar-planning.appearance.v1')!).demoProfile).toBe('hr');

    await act(async () => { profile.value = 'admin'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('[aria-label="Administration view"]')).not.toBeNull();
    expect(container.querySelectorAll('.view-nav button')).toHaveLength(12);
    expect(container.querySelector('.access-admin-warning')?.textContent).toContain('aucune modification effective');
  });

  it('hides the current tab safely, persists it and restores all tabs on request', async () => {
    const finance = [...container.querySelectorAll<HTMLButtonElement>('.view-nav button')].find((button) => button.textContent === 'Finance')!;
    await click(finance);
    await click(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet Finance"]')!);
    expect(container.querySelector('[aria-label="Enterprise Overview view"]')).not.toBeNull();
    expect([...container.querySelectorAll('.view-nav button')].map((button) => button.textContent)).not.toContain('Finance');
    expect(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet Enterprise Overview"]')!.disabled).toBe(true);
    await act(async () => { root.unmount(); root = createRoot(container); root.render(createElement(App)); });
    expect(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet Finance"]')!.checked).toBe(false);
    await click([...container.querySelectorAll<HTMLButtonElement>('.view-customization-actions button')].find((button) => button.textContent === 'Tout afficher')!);
    expect(container.querySelectorAll('.view-nav button')).toHaveLength(12);
  });

  it('customizes visible visuals and trend representation independently for each profile', async () => {
    await click(container.querySelector<HTMLInputElement>('[aria-label="Cartes KPI de synthèse"]')!);
    await click(container.querySelector<HTMLInputElement>('[aria-label="Signaux de la vue d’ensemble"]')!);
    await click(container.querySelector<HTMLInputElement>('[aria-label="Carte du contexte de planification"]')!);
    const mode = container.querySelector<HTMLSelectElement>('[aria-label="Présentation de la tendance"]')!;
    await act(async () => { mode.value = 'table'; mode.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('.metrics')).toBeNull();
    expect(container.querySelector('.signal-grid')).toBeNull();
    expect(container.querySelector('.planning-map')).toBeNull();
    expect(container.querySelector('.pulse-chart')).toBeNull();
    expect(container.querySelector('.planning-trend-table tbody tr')).not.toBeNull();
    const savedBudget = container.querySelector('.planning-trend-table tbody td')!.textContent;
    const profile = container.querySelector<HTMLSelectElement>('[aria-label="Profil de démonstration"]')!;
    await act(async () => { profile.value = 'finance'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('.metrics')).not.toBeNull();
    expect(container.querySelector('.pulse-chart')).not.toBeNull();
    await act(async () => { profile.value = 'overview'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('.metrics')).toBeNull();
    expect(container.querySelector('.planning-trend-table tbody td')!.textContent).toBe(savedBudget);
    await click(container.querySelector<HTMLInputElement>('[aria-label="Tendance budget / réalisé / prévision"]')!);
    expect(container.querySelector('.planning-pulse')).toBeNull();
    await click([...container.querySelectorAll<HTMLButtonElement>('.view-customization-actions button')].find((button) => button.textContent === 'Rétablir ce profil')!);
    expect(container.querySelector('.metrics')).not.toBeNull();
    expect(container.querySelector('.pulse-chart')).not.toBeNull();
  });

  it('persists KPI presentation and chart height per profile without hiding provenance', async () => {
    const columns = container.querySelector<HTMLSelectElement>('[aria-label="Cartes KPI par ligne"]')!;
    const style = container.querySelector<HTMLSelectElement>('[aria-label="Style des cartes KPI"]')!;
    await act(async () => { columns.value = '2'; columns.dispatchEvent(new Event('change', { bubbles: true })); });
    await act(async () => { style.value = 'minimal'; style.dispatchEvent(new Event('change', { bubbles: true })); });
    await click(container.querySelector<HTMLInputElement>('[aria-label="Afficher les icônes des KPI"]')!);
    await setRange('view-chart-height', '290');
    expect(main().dataset).toMatchObject({ kpiColumns: '2', cardStyle: 'minimal', metricIcons: 'false' });
    expect(main().style.getPropertyValue('--view-chart-height')).toBe('290px');
    expect(container.textContent).toContain('Demo · aggregate payroll and benefits');
    expect(container.textContent).toContain('Synthetic, aggregate measures only. No automated HR decisions.');
    await act(async () => { root.unmount(); root = createRoot(container); root.render(createElement(App)); });
    expect(main().dataset).toMatchObject({ kpiColumns: '2', cardStyle: 'minimal', metricIcons: 'false' });
    expect(main().style.getPropertyValue('--view-chart-height')).toBe('290px');
    const profile = container.querySelector<HTMLSelectElement>('[aria-label="Profil de démonstration"]')!;
    await act(async () => { profile.value = 'hr'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(main().dataset).toMatchObject({ kpiColumns: 'auto', cardStyle: 'accent', metricIcons: 'true' });
    expect(main().style.getPropertyValue('--view-chart-height')).toBe('190px');
    await act(async () => { profile.value = 'overview'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(main().dataset.cardStyle).toBe('minimal');
    await click([...container.querySelectorAll<HTMLButtonElement>('.view-customization-actions button')].find((button) => button.textContent === 'Rétablir ce profil')!);
    expect(main().dataset).toMatchObject({ kpiColumns: 'auto', cardStyle: 'accent', metricIcons: 'true' });
    expect(main().style.getPropertyValue('--view-chart-height')).toBe('190px');
  });

  it('disables the histogram height slider in table mode or when the trend is hidden', async () => {
    const mode = container.querySelector<HTMLSelectElement>('[aria-label="Présentation de la tendance"]')!;
    const height = container.querySelector<HTMLInputElement>('#view-chart-height')!;
    expect(height.disabled).toBe(false);
    await act(async () => { mode.value = 'table'; mode.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(height.disabled).toBe(true);
    await act(async () => { mode.value = 'bars'; mode.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(height.disabled).toBe(false);
    await click(container.querySelector<HTMLInputElement>('[aria-label="Tendance budget / réalisé / prévision"]')!);
    expect(height.disabled).toBe(true);
  });

  it('imports only confirmed display settings and restores them after reload', async () => {
    const backup = serializePersonalization({
      appearance: { ...defaultAppearancePreferences, palette: 'plum', demoProfile: 'finance' },
      layouts: { finance: { ...defaultViewLayout('finance'), hiddenTabs: ['Finance'], cardStyle: 'minimal', chartHeight: 270 } },
    });
    const input = container.querySelector<HTMLInputElement>('[aria-label="Importer une sauvegarde de personnalisation"]')!;
    const file = new File([backup], 'settings.json', { type: 'application/json' });
    Object.defineProperty(file, 'text', { value: async () => backup });
    Object.defineProperty(input, 'files', { configurable: true, value: [file] });
    await act(async () => input.dispatchEvent(new Event('change', { bubbles: true })));
    expect(main().dataset.palette).toBe('northstar');
    expect(localStorage.getItem('northstar-planning.views.v1')).toBeNull();
    await click([...container.querySelectorAll<HTMLButtonElement>('.personalization-transfer-actions button')].find((button) => button.textContent === 'Appliquer cette sauvegarde')!);
    expect(main().dataset).toMatchObject({ palette: 'plum', demoProfile: 'finance', cardStyle: 'minimal' });
    expect(main().style.getPropertyValue('--view-chart-height')).toBe('270px');
    expect(container.querySelector('[aria-label="Enterprise Overview view"]')).not.toBeNull();
    expect(container.querySelector('.personalization-import-preview')).toBeNull();
    expect(JSON.parse(localStorage.getItem('northstar-planning.views.v1')!).finance.hiddenTabs).toEqual(['Finance']);
    await act(async () => { root.unmount(); root = createRoot(container); root.render(createElement(App)); });
    expect(main().dataset).toMatchObject({ palette: 'plum', demoProfile: 'finance', cardStyle: 'minimal' });
    expect(container.querySelector('[aria-label="Enterprise Overview view"]')).not.toBeNull();
    expect(container.textContent).toContain('Synthetic, aggregate measures only. No automated HR decisions.');
  });

  it('reorders navigation per profile, preserves the active page and persists across reloads', async () => {
    const nav = () => [...container.querySelectorAll('.view-nav button')].map((button) => button.textContent);
    expect(container.querySelector<HTMLButtonElement>('[aria-label="Avancer l’onglet Enterprise Overview"]')!.disabled).toBe(true);
    expect(container.querySelector<HTMLButtonElement>('[aria-label="Reculer l’onglet Administration"]')!.disabled).toBe(true);
    await click(container.querySelector<HTMLButtonElement>('[aria-label="Avancer l’onglet Finance"]')!);
    expect(nav().slice(0, 2)).toEqual(['Finance', 'Enterprise Overview']);
    expect(container.querySelector('[aria-label="Enterprise Overview view"]')).not.toBeNull();
    await act(async () => { root.unmount(); root = createRoot(container); root.render(createElement(App)); });
    expect(nav().slice(0, 2)).toEqual(['Finance', 'Enterprise Overview']);
    const profile = container.querySelector<HTMLSelectElement>('[aria-label="Profil de démonstration"]')!;
    await act(async () => { profile.value = 'hr'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(nav().slice(0, 2)).toEqual(['Enterprise Overview', 'Workforce']);
    await click(container.querySelector<HTMLButtonElement>('[aria-label="Avancer l’onglet Workforce"]')!);
    expect(nav().slice(0, 2)).toEqual(['Workforce', 'Enterprise Overview']);
    expect(container.querySelector('[aria-label="Workforce view"]')).not.toBeNull();
    expect(container.querySelector('[aria-label="Avancer l’onglet Finance"]')).toBeNull();
    await act(async () => { profile.value = 'overview'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(nav()[0]).toBe('Finance');
    await click(container.querySelector<HTMLButtonElement>('.view-order-reset')!);
    expect(nav().slice(0, 2)).toEqual(['Enterprise Overview', 'Finance']);
    expect(container.querySelectorAll('.view-tab-order li')).toHaveLength(12);
  });

  it('opens the saved home page on reload and profile switch without leaving the current view on selection', async () => {
    const home = container.querySelector<HTMLSelectElement>('[aria-label="Page d’accueil du profil"]')!;
    await act(async () => { home.value = 'KPI review'; home.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('[aria-label="Enterprise Overview view"]')).not.toBeNull();
    expect(JSON.parse(localStorage.getItem('northstar-planning.views.v1')!).overview.startView).toBe('KPI review');
    await act(async () => { root.unmount(); root = createRoot(container); root.render(createElement(App)); });
    expect(container.querySelector('[aria-label="KPI review view"]')).not.toBeNull();
    const profile = container.querySelector<HTMLSelectElement>('[aria-label="Profil de démonstration"]')!;
    await act(async () => { profile.value = 'hr'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('[aria-label="Workforce view"]')).not.toBeNull();
    expect([...container.querySelectorAll<HTMLOptionElement>('[aria-label="Page d’accueil du profil"] option')].map((option) => option.value)).not.toContain('Finance');
    await act(async () => { profile.value = 'overview'; profile.dispatchEvent(new Event('change', { bubbles: true })); });
    expect(container.querySelector('[aria-label="KPI review view"]')).not.toBeNull();
    await click(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet KPI review"]')!);
    expect(container.querySelector('[aria-label="Enterprise Overview view"]')).not.toBeNull();
    expect(container.querySelector<HTMLSelectElement>('[aria-label="Page d’accueil du profil"]')!.value).toBe('Enterprise Overview');
    expect(JSON.parse(localStorage.getItem('northstar-planning.views.v1')!).overview.startView).toBe('Enterprise Overview');
    await click([...container.querySelectorAll<HTMLButtonElement>('.view-customization-actions button')].find((button) => button.textContent === 'Rétablir ce profil')!);
    expect(container.querySelector<HTMLSelectElement>('[aria-label="Page d’accueil du profil"]')!.value).toBe('Enterprise Overview');
  });

  it('reveals a hidden destination when following a signal shortcut', async () => {
    await click(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet Planning"]')!);
    expect(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet Planning"]')!.checked).toBe(false);
    await click(container.querySelector<HTMLButtonElement>('.signal-finance')!);
    expect(container.querySelector('[aria-label="Planning view"]')).not.toBeNull();
    expect(container.querySelector<HTMLInputElement>('[aria-label="Afficher l’onglet Planning"]')!.checked).toBe(true);
  });

  it('keeps controls usable and explains when saving fails', async () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('denied'); });
    await select(0, 'plum');
    expect(main().dataset.palette).toBe('plum');
    expect(container.querySelector('[role="status"]')?.textContent).toContain('Browser storage is unavailable');
    await click(container.querySelector<HTMLButtonElement>('.appearance-panel button')!);
    expect(main().dataset.palette).toBe('northstar');
  });
});
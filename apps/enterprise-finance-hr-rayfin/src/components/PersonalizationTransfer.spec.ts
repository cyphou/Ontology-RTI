// @vitest-environment jsdom
import { act, createElement } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { PersonalizationTransfer } from './PersonalizationTransfer';
import { defaultAppearancePreferences } from '../services/appearance-preferences.service';
import { personalizationFileLimit, serializePersonalization } from '../services/personalization-transfer.service';

describe('personalization backup controls', () => {
  let container: HTMLDivElement;
  let root: Root;
  const settings = { appearance: defaultAppearancePreferences, layouts: {} };
  const onApply = vi.fn(() => true);
  beforeEach(async () => {
    vi.resetAllMocks();
    onApply.mockReturnValue(true);
    Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true });
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
    await act(async () => root.render(createElement(PersonalizationTransfer, { settings, onApply })));
  });
  afterEach(async () => {
    await act(async () => root.unmount());
    container.remove();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  async function upload(text: string, size?: number) {
    const input = container.querySelector<HTMLInputElement>('input[type="file"]')!;
    const file = new File([text], 'settings.json', { type: 'application/json' });
    Object.defineProperty(file, 'text', { value: vi.fn().mockResolvedValue(text) });
    if (size !== undefined) Object.defineProperty(file, 'size', { value: size });
    Object.defineProperty(input, 'files', { configurable: true, value: [file] });
    await act(async () => input.dispatchEvent(new Event('change', { bubbles: true })));
    return file;
  }
  async function click(label: string) {
    await act(async () => [...container.querySelectorAll('button')].find((button) => button.textContent === label)!.click());
  }

  it('previews the file without applying it and allows cancellation', async () => {
    await upload(serializePersonalization(settings));
    expect(container.textContent).toContain('Aperçu avant remplacement');
    expect(container.textContent).toContain('Vue RH : 7 onglets visibles');
    expect(onApply).not.toHaveBeenCalled();
    await click('Annuler l’import');
    expect(container.textContent).toContain('aucun réglage modifié');
    expect(container.querySelector('.personalization-import-preview')).toBeNull();
    expect(onApply).not.toHaveBeenCalled();
  });

  it('applies only after confirmation and reports local persistence', async () => {
    const text = serializePersonalization(settings);
    await upload(text);
    await click('Appliquer cette sauvegarde');
    expect(onApply).toHaveBeenCalledTimes(1);
    expect(onApply).toHaveBeenCalledWith(expect.objectContaining({ appearance: defaultAppearancePreferences }));
    expect(container.textContent).toContain('importée et enregistrée');
    expect(container.querySelector('.personalization-import-preview')).toBeNull();
    expect(container.querySelector<HTMLInputElement>('input')!.value).toBe('');
  });

  it('warns when preferences are applied but local persistence fails', async () => {
    onApply.mockReturnValue(false);
    await upload(serializePersonalization(settings));
    await click('Appliquer cette sauvegarde');
    expect(container.textContent).toContain('sauvegarde locale est indisponible ou partielle');
    expect(container.textContent).not.toContain('importée et enregistrée');
  });

  it('rejects malformed or oversized files without calling apply or retaining an old preview', async () => {
    await upload(serializePersonalization(settings));
    await upload('{');
    expect(container.querySelector('.personalization-import-preview')).toBeNull();
    expect(container.textContent).toContain('Import non appliqué');
    const file = await upload('{}', personalizationFileLimit + 1);
    expect(file.text).not.toHaveBeenCalled();
    expect(container.textContent).toContain('64 Ko');
    expect(onApply).not.toHaveBeenCalled();
  });

  it('reports unreadable files and re-enables the file picker', async () => {
    const input = container.querySelector<HTMLInputElement>('input')!;
    const file = { size: 10, text: vi.fn().mockRejectedValue(new Error('File unavailable')) };
    Object.defineProperty(input, 'files', { configurable: true, value: [file] });
    await act(async () => input.dispatchEvent(new Event('change', { bubbles: true })));
    expect(container.textContent).toContain('Import non appliqué : File unavailable');
    expect(input.disabled).toBe(false);
    expect(onApply).not.toHaveBeenCalled();
  });

  it('downloads a JSON blob and cleans up its temporary URL', async () => {
    const createObjectURL = vi.fn((_blob: Blob) => 'blob:settings');
    const revokeObjectURL = vi.fn();
    vi.stubGlobal('URL', { createObjectURL, revokeObjectURL });
    const anchorClick = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});
    await click('Exporter mes réglages');
    expect(createObjectURL).toHaveBeenCalledWith(expect.any(Blob));
    expect(createObjectURL.mock.calls[0][0].type).toBe('application/json');
    expect(anchorClick).toHaveBeenCalledOnce();
    expect(revokeObjectURL).toHaveBeenCalledWith('blob:settings');
    expect(container.textContent).toContain('sans données métier ni identité');
    expect(document.querySelector('a[download]')).toBeNull();
  });
});
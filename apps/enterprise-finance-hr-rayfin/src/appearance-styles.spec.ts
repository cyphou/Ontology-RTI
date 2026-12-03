import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

const css = readFileSync(new URL('./appearance.css', import.meta.url), 'utf8');

function contrast(first: string, second: string): number {
  const luminance = (hex: string) => {
    const components = hex.match(/[0-9a-f]{2}/gi)!.map((part) => parseInt(part, 16) / 255)
      .map((channel) => channel <= 0.04045 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4);
    return 0.2126 * components[0] + 0.7152 * components[1] + 0.0722 * components[2];
  };
  const values = [luminance(first), luminance(second)].sort((a, b) => b - a);
  return (values[0] + 0.05) / (values[1] + 0.05);
}

describe('appearance styles', () => {
  it('keeps palette accents legible on their surfaces and white text legible on accents', () => {
    const palettes = [...css.matchAll(/--appearance-accent:\s*(#[\da-f]{6});\s*--appearance-soft:\s*(#[\da-f]{6})/gi)];
    expect(palettes).toHaveLength(3);
    for (const [, accent, soft] of palettes) {
      expect(contrast(accent, '#ffffff')).toBeGreaterThanOrEqual(4.5);
      expect(contrast(accent, soft)).toBeGreaterThanOrEqual(4.5);
    }
  });

  it('scopes styles and covers the shell, cards, focus, density, and reduced motion', () => {
    for (const selector of ['.finance-app .app-header', '.finance-app .view-nav', '.finance-app .workspace', '.finance-app .metric', '.finance-app .model-input-card', '.finance-app .writeback-panel', '.finance-app .access-admin-card', ':focus-visible', "[data-density='compact']", "[data-reduced-motion='true']"]) {
      expect(css).toContain(selector);
    }
    expect(readFileSync(new URL('./hr-polish.css', import.meta.url), 'utf8')).toContain('@media (prefers-reduced-motion: reduce)');
  });
});
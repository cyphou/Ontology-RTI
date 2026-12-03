import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import App from './App';

describe('people planning overview', () => {
  const render = () => renderToStaticMarkup(createElement(App));

  it('keeps the data state, privacy warning and refresh control visible', () => {
    const html = render();
    expect(html).toContain('Synthetic preview');
    expect(html).toContain('Synthetic, aggregate measures only. No automated HR decisions.');
    expect(html).toContain('aria-label="Refresh aggregate planning data"');
    expect(html).toContain('Aggregate-only reporting');
  });

  it('uses native navigation buttons and identifies the current view', () => {
    const html = render();
    expect(html).toContain('aria-label="Enterprise planning views"');
    expect(html).toContain('aria-current="page"');
    expect(html).toContain('aria-label="Enterprise Overview view"');
    expect(html).not.toContain('role="tablist"');
    expect(html).not.toContain('role="tabpanel"');
    for (const view of ['Finance', 'Workforce', 'Planning', 'KPI review', 'Model inputs', 'Exceptions', 'Graph', 'Power BI', 'Ask Fabric IQ', 'Security status', 'Administration']) {
      expect(html).toContain(view);
    }
  });

  it('labels synthetic overview measures and retains the planning shortcuts', () => {
    const html = render();
    expect(html).toContain('Demo · aggregate payroll and benefits');
    expect(html).toContain('Demo · recruitment pipeline aggregate');
    for (const signal of ['FINANCE', 'CAPACITY · DEMO', 'ABSENCE · DEMO', 'RECRUITMENT · DEMO']) {
      expect(html).toContain(signal);
    }
    expect(html.match(/Review signal/g)).toHaveLength(4);
  });
});
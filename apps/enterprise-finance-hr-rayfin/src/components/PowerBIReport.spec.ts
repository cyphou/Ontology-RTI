import { afterEach, describe, expect, it, vi } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { getPowerBIReportUrls, PowerBIReport } from './PowerBIReport';

const workspace = '2a3935bc-2e9c-4beb-b81f-b34b95622f4d';
const report = 'f8eb12f7-f5b8-400d-a58f-dc319333c214';

afterEach(() => vi.unstubAllEnvs());

describe('Power BI report', () => {
  it('builds a secure embed and a direct link for the configured report', () => {
    const urls = getPowerBIReportUrls(workspace, report)!;
    const embed = new URL(urls.embedUrl);
    expect(embed.origin).toBe('https://app.powerbi.com');
    expect(embed.pathname).toBe('/reportEmbed');
    expect(embed.searchParams.get('groupId')).toBe(workspace);
    expect(embed.searchParams.get('reportId')).toBe(report);
    expect(embed.searchParams.get('autoAuth')).toBe('true');
    expect(urls.reportUrl).toBe(`https://app.fabric.microsoft.com/groups/${workspace}/reports/${report}`);
  });

  it('rejects missing and malformed IDs', () => {
    expect(getPowerBIReportUrls('', report)).toBeNull();
    expect(getPowerBIReportUrls(workspace, 'https://example.com')).toBeNull();
  });

  it('renders the iframe and fallback link only with valid IDs', () => {
    vi.stubEnv('VITE_POWERBI_WORKSPACE_ID', workspace);
    vi.stubEnv('VITE_POWERBI_REPORT_ID', report);
    const html = renderToStaticMarkup(createElement(PowerBIReport));
    expect(html).toContain('title="Enterprise Finance and HR Power BI report"');
    expect(html).toContain('Open in Power BI');
    expect(html).toContain('rel="noopener noreferrer"');
  });

  it('shows a configuration message instead of an iframe when IDs are missing', () => {
    vi.stubEnv('VITE_POWERBI_WORKSPACE_ID', '');
    vi.stubEnv('VITE_POWERBI_REPORT_ID', '');
    const html = renderToStaticMarkup(createElement(PowerBIReport));
    expect(html).toContain('Power BI report not configured');
    expect(html).not.toContain('<iframe');
  });
});
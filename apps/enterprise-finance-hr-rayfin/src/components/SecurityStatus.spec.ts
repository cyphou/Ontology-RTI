import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { SecurityStatus } from './SecurityStatus';

describe('Security status', () => {
  const render = () => renderToStaticMarkup(createElement(SecurityStatus));

  it('states the inactive controls and does not claim to verify access', () => {
    const html = render();
    for (const text of ['Security status', 'read-only overview', 'not an administration page', 'does not enforce or verify access', 'Group-based access is not active', 'No group-to-permission mapping is configured', 'Graph group resolution are not connected', 'not a live access check', 'not the current user']) {
      expect(html.toLowerCase()).toContain(text.toLowerCase());
    }
  });

  it('describes shared write-back, navigation and independently governed services', () => {
    const html = render();
    for (const text of ['authenticated users all actions', 'shared across authenticated app users', 'Direct SQL, GraphQL and other access paths have not been verified', 'Hiding a tab would not protect', 'separate permissions', 'RLS and OLS must be verified independently', 'gateway also needs its own authentication']) {
      expect(html).toContain(text);
    }
  });

  it('contains no management controls or identity and membership values', () => {
    const html = render();
    expect(html).not.toMatch(/<(button|input|select|form)\b/i);
    expect(html).not.toMatch(/\b[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}\b/i);
    expect(html).not.toMatch(/\b[\w.+-]+@[\w.-]+\.[a-z]{2,}\b/i);
  });
});
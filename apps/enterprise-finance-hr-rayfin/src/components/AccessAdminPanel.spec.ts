import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { AccessAdminPanel } from './AccessAdminPanel';

describe('access administration preparation', () => {
  const render = () => renderToStaticMarkup(createElement(AccessAdminPanel));

  it('clearly labels the view as a non-enforcing preparation page', () => {
    const html = render();
    expect(html.toLowerCase()).toContain('maquette de gestion des accès');
    expect(html.toLowerCase()).toContain('aucun rôle n’est actuellement appliqué');
    expect(html).toContain('Mode préparation');
    expect(html).toContain('aucune modification effective');
  });

  it('shows discovered groups as unassigned, never as verified app grants', () => {
    const html = render();
    for (const group of ['AdminGroup', 'AdminFabric', 'FabricAdmin']) expect(html).toContain(group);
    expect(html).toContain('Sans rôle attribué');
    expect(html).toContain('appartenance non vérifiée');
    expect(html).toContain('Enregistrer les règles — indisponible');
  });

  it('does not render a fabricated user list or enabled save control', () => {
    const html = render();
    const usersHtml = renderToStaticMarkup(createElement(AccessAdminPanel, { initialSection: 'users' }));
    expect(usersHtml).toContain('Utilisateurs et appartenances');
    expect(usersHtml).toContain('Aucun utilisateur n’est listé');
    expect(html).toContain('Enregistrer les règles — indisponible');
    expect(html).toMatch(/<button[^>]*disabled/);
    expect(html).not.toContain('member@example.com');
  });
});

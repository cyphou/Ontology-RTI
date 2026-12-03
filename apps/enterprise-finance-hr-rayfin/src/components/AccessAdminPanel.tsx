import { useState } from 'react';
import { AlertTriangle, Check, CircleHelp, KeyRound, UsersRound } from 'lucide-react';

type AdminSection = 'groups' | 'users' | 'roles';
type ProposedRole = 'unassigned' | 'reader' | 'finance' | 'hr' | 'planner' | 'admin';

// Read-only names from a tenant group inventory; these labels do not imply app access.
const discoveredGroups = ['AdminGroup', 'AdminFabric', 'FabricAdmin'];
const roleNames: Record<ProposedRole, string> = {
  unassigned: 'Non affecté', reader: 'Lecteur', finance: 'Finance', hr: 'RH', planner: 'Planificateur', admin: 'Admin app',
};
const roles = ['reader', 'finance', 'hr', 'planner', 'admin'] as const;
const roleScopes: Record<Exclude<ProposedRole, 'unassigned'>, string> = {
  reader: 'Vue d’ensemble · Graph',
  finance: 'Finance · Rapport Power BI',
  hr: 'Workforce · Exceptions',
  planner: 'Planning · Model inputs · Propositions',
  admin: 'Visibilité sur toutes les pages et la console app · accès données à autoriser séparément',
};

/** Administration UI preparation only; drafts live in component state and are never persisted or enforced. */
export function AccessAdminPanel({ initialSection = 'groups' }: { initialSection?: AdminSection }) {
  const [section, setSection] = useState<AdminSection>(initialSection);
  const [draftRoles, setDraftRoles] = useState<Record<string, ProposedRole>>({});
  const [notice, setNotice] = useState('');
  const changed = Object.keys(draftRoles).length > 0;

  function resetDraft() {
    setDraftRoles({});
    setNotice('Brouillon local effacé. Aucun droit Fabric n’a changé.');
  }

  return <div className="access-admin view-layout">
    <div className="section-heading">
      <p className="eyebrow">ADMINISTRATION / PRÉPARATION</p>
      <h2>Utilisateurs et accès</h2>
      <p>Maquette de gestion des accès par groupes Entra. Aucun rôle n’est actuellement appliqué à l’application.</p>
    </div>

    <div className="access-admin-warning" role="status">
      <AlertTriangle size={20} aria-hidden="true" />
      <div><strong>Mode préparation — aucune modification effective</strong><p>Les choix ci-dessous restent dans cette page et disparaissent au rechargement. La sauvegarde et l’application des droits sont désactivées tant que l’API serveur d’administration et le contrôle backend ne sont pas déployés.</p></div>
    </div>

    <nav className="access-admin-nav" aria-label="Sections d’administration">
      <button type="button" className={section === 'groups' ? 'active' : ''} aria-current={section === 'groups' ? 'page' : undefined} onClick={() => setSection('groups')}><UsersRound size={16} aria-hidden="true" />Groupes Entra</button>
      <button type="button" className={section === 'users' ? 'active' : ''} aria-current={section === 'users' ? 'page' : undefined} onClick={() => setSection('users')}><UsersRound size={16} aria-hidden="true" />Utilisateurs</button>
      <button type="button" className={section === 'roles' ? 'active' : ''} aria-current={section === 'roles' ? 'page' : undefined} onClick={() => setSection('roles')}><KeyRound size={16} aria-hidden="true" />Rôles proposés</button>
    </nav>

    {section === 'groups' && <section className="access-admin-card" aria-labelledby="groups-title">
      <div className="access-admin-section-heading"><div><p className="eyebrow">INVENTAIRE ENTRA · LECTURE SEULE</p><h3 id="groups-title">Groupes de sécurité repérés</h3></div><span className="access-admin-badge">Sans rôle attribué</span></div>
      <p className="access-admin-muted">Noms observés lors d’un inventaire du tenant. L’app ne résout pas leurs membres et ne les utilise pas pour autoriser des pages ou des données.</p>
      <div className="access-group-list">{discoveredGroups.map((group) => <article className="access-group-row" key={group}><span className="access-group-icon"><UsersRound size={17} aria-hidden="true" /></span><div><strong>{group}</strong><small>Groupe Entra · appartenance non vérifiée</small></div><label htmlFor={`role-${group}`}>Rôle proposé<select id={`role-${group}`} value={draftRoles[group] ?? 'unassigned'} onChange={(event) => { setDraftRoles((current) => ({ ...current, [group]: event.target.value as ProposedRole })); setNotice(''); }}>{Object.entries(roleNames).map(([value, name]) => <option key={value} value={value}>{name}</option>)}</select></label></article>)}</div>
      {changed && <div className="access-draft-summary"><strong><CircleHelp size={16} aria-hidden="true" /> Brouillon non appliqué</strong><ul>{Object.entries(draftRoles).map(([group, role]) => <li key={group}>{group} → {roleNames[role]}</li>)}</ul><p>Cette proposition n’accorde aucun accès. La gestion réelle des appartenances reste dans Microsoft Entra.</p></div>}
      <div className="access-admin-actions"><button className="secondary" type="button" disabled={!changed} onClick={resetDraft}>Effacer le brouillon</button><button type="button" disabled title="API d’administration et enforcement backend non déployés"><Check size={16} aria-hidden="true" />Enregistrer les règles — indisponible</button></div>
      <p role="status" className="access-admin-notice">{notice || 'Aucun groupe n’est affecté à un rôle dans l’application.'}</p>
    </section>}

    {section === 'users' && <section className="access-admin-card" aria-labelledby="users-title"><div className="access-admin-section-heading"><div><p className="eyebrow">ANNUAIRE / UTILISATEURS</p><h3 id="users-title">Utilisateurs et appartenances</h3></div><span className="access-admin-badge">Non connecté</span></div><div className="access-admin-empty"><UsersRound size={28} aria-hidden="true" /><strong>Aucun utilisateur n’est listé</strong><p>La résolution Graph des membres, l’identité vérifiée et l’audit serveur ne sont pas encore reliés. Aucun compte n’est simulé dans cette vue.</p></div></section>}

    {section === 'roles' && <section className="access-admin-card" aria-labelledby="roles-title"><div className="access-admin-section-heading"><div><p className="eyebrow">MATRICE / PROPOSITION</p><h3 id="roles-title">Rôles applicatifs envisagés</h3></div><span className="access-admin-badge">Non appliqués</span></div><div className="access-role-list">{roles.map((role) => <article className="access-role-row" key={role}><strong>{roleNames[role]}</strong><span>{roleScopes[role]}</span></article>)}</div><p className="access-admin-muted">Masquer une page n’est pas une protection. Chaque lecture et écriture doit être autorisée côté serveur ; les permissions Power BI, du modèle et du Data Agent sont distinctes.</p></section>}
  </div>;
}

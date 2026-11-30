import { AlertTriangle, Database, Eye, Layers, ShieldOff } from 'lucide-react';
import './security-status.css';

/** Static documentation of this app's design, not a check of deployed permissions. */
export function SecurityStatus() {
  return <div className="security-status view-layout">
    <div className="section-heading">
      <p className="eyebrow">ACCESS BOUNDARIES / INFORMATION ONLY</p>
      <h2>Security status</h2>
      <p>A read-only overview for everyone who can open the app. This is not an administration page and does not enforce or verify access.</p>
    </div>

    <div className="security-notice">
      <AlertTriangle size={21} aria-hidden="true" />
      <div><strong>Group-based access is not active</strong><p>No group-to-permission mapping is configured. Trusted server verification and Graph group resolution are not connected. This page does not determine your identity, groups or permissions.</p></div>
    </div>

    <section aria-labelledby="security-boundaries-title">
      <div className="security-section-heading"><div><p className="eyebrow">WHAT THE APP DOES TODAY</p><h3 id="security-boundaries-title">Access boundaries</h3></div><span>Not a live access check</span></div>
      <div className="security-grid">
        <article className="security-card">
          <div className="security-card-icon"><Database size={20} aria-hidden="true" /></div>
          <h4>Shared SQL write-back</h4>
          <p>Rayfin grants authenticated users all actions on planning scenarios, reviews and model input proposals. Saved proposals are shared across authenticated app users.</p>
          <p>Direct SQL, GraphQL and other access paths have not been verified here. Use synthetic data only.</p>
        </article>
        <article className="security-card">
          <div className="security-card-icon"><Eye size={20} aria-hidden="true" /></div>
          <h4>App navigation</h4>
          <p>Existing views remain visible to everyone who can open the app. Hiding a tab would not protect its data or APIs.</p>
        </article>
        <article className="security-card">
          <div className="security-card-icon"><Layers size={20} aria-hidden="true" /></div>
          <h4>Power BI and Fabric Data Agent</h4>
          <p>The report, semantic model, agent and their data sources have separate permissions. App access does not grant access to them; configured RLS and OLS must be verified independently.</p>
          <p>Any Q&amp;A gateway also needs its own authentication, authorization and data privacy controls.</p>
        </article>
        <article className="security-card">
          <div className="security-card-icon"><ShieldOff size={20} aria-hidden="true" /></div>
          <h4>Group controls</h4>
          <p>Group mapping, membership resolution and server-side group enforcement are not active. The prepared policy and Graph resolver are not wired into the app.</p>
        </article>
      </div>
    </section>
    <p className="security-footer">This summary describes the application code, not the current user's access or the permissions of a deployed environment. Verify every access path independently before using sensitive data.</p>
  </div>;
}
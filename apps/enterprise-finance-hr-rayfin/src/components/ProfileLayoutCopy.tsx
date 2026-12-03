import { useState } from 'react';
import { Copy } from 'lucide-react';
import { demoProfiles, type DemoProfile } from '../services/appearance-preferences.service';
import { defaultViewLayout, normalizeViewLayout, planningViews, type ProfileLayouts, type ViewLayout } from '../services/view-customization.service';

type Props = { profile: DemoProfile; layouts: ProfileLayouts; onApply: (layout: ViewLayout) => boolean };

/** Local presentation copy only. Remount per destination profile to discard stale confirmations. */
export function ProfileLayoutCopy({ profile, layouts, onApply }: Props) {
  const sources = demoProfiles.filter(({ id }) => id !== profile);
  const [source, setSource] = useState<DemoProfile>(sources[0].id);
  const [pending, setPending] = useState<{ layout: ViewLayout; source: DemoProfile }>();
  const [message, setMessage] = useState('');
  const destination = demoProfiles.find(({ id }) => id === profile)?.label;

  function preview() {
    setPending({ source, layout: normalizeViewLayout(layouts[source] ?? defaultViewLayout(source), profile) });
    setMessage('');
  }
  function apply() {
    if (!pending) return;
    const saved = onApply(pending.layout);
    setPending(undefined);
    setMessage(saved ? 'Mise en page copiée et enregistrée pour ce profil.' : 'Mise en page copiée pour cette session seulement : sauvegarde locale indisponible.');
  }

  return <details className="personalization-transfer profile-layout-copy">
    <summary>Copier la mise en page d’un profil</summary>
    <div className="personalization-transfer-body">
      <p>Destination : <strong>{destination}</strong>. Copiez les onglets visibles, leur ordre, l’accueil et les réglages des visuels. La palette, la densité et les autres réglages d’apparence globale restent inchangés. Aucun droit, donnée ou paramètre Power BI n’est copié.</p>
      <label className="view-trend-mode">Profil source<select aria-label="Profil source à copier" value={source} onChange={(event) => { setSource(event.target.value as DemoProfile); setPending(undefined); setMessage(''); }}>{sources.map(({ id, label }) => <option key={id} value={id}>{label}</option>)}</select></label>
      <button type="button" onClick={preview}><Copy size={16} aria-hidden="true" />Prévisualiser la copie</button>
      {pending && <section className="personalization-import-preview" aria-label="Aperçu de la copie du profil">
        <h3>{demoProfiles.find(({ id }) => id === pending.source)?.label} → {destination}</h3>
        <p>Accueil : {pending.layout.startView} · tendance : {pending.layout.trendMode === 'table' ? 'tableau' : 'histogramme'} · cartes : {pending.layout.cardStyle === 'minimal' ? 'épurées' : 'accentuées'} · {pending.layout.chartHeight}px.</p>
        <p>Onglets visibles ({planningViews.length - pending.layout.hiddenTabs.length}) : {pending.layout.tabOrder.filter((tab) => !pending.layout.hiddenTabs.includes(tab)).join(' → ')}.</p>
        <p>Confirmer remplace uniquement la mise en page de {destination} dans ce navigateur, partagé entre les comptes qui l’utilisent. La source et les autres profils restent inchangés. Si la page actuelle est masquée, vous reviendrez à la vue d’ensemble.</p>
        <div className="personalization-transfer-actions"><button type="button" onClick={apply}>Confirmer la copie</button><button type="button" onClick={() => { setPending(undefined); setMessage('Copie annulée : aucun réglage modifié.'); }}>Annuler la copie</button></div>
      </section>}
      {!!message && <p role="status">{message}</p>}
    </div>
  </details>;
}
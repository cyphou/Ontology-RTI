import { useEffect, useRef, useState } from 'react';
import { Download, Upload } from 'lucide-react';
import { demoProfiles } from '../services/appearance-preferences.service';
import { planningViews } from '../services/view-customization.service';
import { parsePersonalization, personalizationFileLimit, serializePersonalization, type PersonalizationSettings } from '../services/personalization-transfer.service';

type Props = { settings: PersonalizationSettings; onApply: (settings: PersonalizationSettings) => boolean };

export function PersonalizationTransfer({ settings, onApply }: Props) {
  const [pending, setPending] = useState<PersonalizationSettings>();
  const [reading, setReading] = useState(false);
  const [message, setMessage] = useState('');
  const requestId = useRef(0);
  useEffect(() => () => { requestId.current++; }, []);

  function downloadSettings() {
    try {
      const url = URL.createObjectURL(new Blob([serializePersonalization(settings)], { type: 'application/json' }));
      try {
        const link = document.createElement('a');
        link.href = url;
        link.download = 'northstar-personnalisation-v1.json';
        document.body.appendChild(link);
        try { link.click(); } finally { link.remove(); }
      } finally { URL.revokeObjectURL(url); }
      setMessage('Téléchargement préparé : uniquement les réglages de présentation, sans données métier ni identité.');
    } catch { setMessage('Export impossible dans ce navigateur. Vos réglages restent inchangés.'); }
  }

  async function readSettings(file?: File) {
    const request = ++requestId.current;
    setPending(undefined);
    setMessage('');
    if (!file) { setReading(false); return; }
    setReading(true);
    try {
      if (file.size > personalizationFileLimit) throw new Error('Fichier trop volumineux : maximum 64 Ko.');
      const parsed = parsePersonalization(await file.text());
      if (request === requestId.current) setPending(parsed);
    } catch (error) {
      if (request === requestId.current) setMessage(`Import non appliqué : ${error instanceof Error ? error.message : 'lecture impossible.'}`);
    } finally { if (request === requestId.current) setReading(false); }
  }

  function applySettings() {
    if (!pending) return;
    try {
      const persisted = onApply(pending);
      setPending(undefined);
      setMessage(persisted ? 'Personnalisation importée et enregistrée dans ce navigateur.' : 'Personnalisation appliquée pour cette session. La sauvegarde locale est indisponible ou partielle ; les réglages après rechargement peuvent différer.');
    } catch { setMessage('Impossible d’appliquer la personnalisation. Réessayez.'); }
  }

  return <details className="personalization-transfer">
    <summary>Sauvegarder / restaurer</summary>
    <div className="personalization-transfer-body">
      <p>Exportez l’apparence et les vues des cinq profils vers un fichier JSON. Aucun chiffre, commentaire KPI, utilisateur, groupe, jeton ou droit n’est exporté. Ce fichier ne configure pas le rapport Power BI.</p>
      <button type="button" className="personalization-transfer-export" onClick={downloadSettings}><Download size={16} aria-hidden="true" />Exporter mes réglages</button>
      <label className="personalization-transfer-file"><span><Upload size={16} aria-hidden="true" />Importer une sauvegarde JSON · 64 Ko maximum</span><input type="file" accept=".json,application/json" aria-label="Importer une sauvegarde de personnalisation" disabled={reading} onChange={(event) => { const file = event.currentTarget.files?.[0]; event.currentTarget.value = ''; void readSettings(file); }} /></label>
      {reading && <p role="status">Lecture et vérification du fichier…</p>}
      {pending && <section className="personalization-import-preview" aria-label="Aperçu de la personnalisation à importer">
        <h3>Aperçu avant remplacement</h3>
        <p>Profil sélectionné : {demoProfiles.find((item) => item.id === pending.appearance.demoProfile)?.label}. Palette : {pending.appearance.palette}. Densité : {pending.appearance.density}.</p>
        <ul>{demoProfiles.map(({ id, label }) => <li key={id}>{label} : {planningViews.length - (pending.layouts[id]?.hiddenTabs.length ?? 0)} onglets visibles · tendance {pending.layouts[id]?.trendMode === 'table' ? 'tableau' : 'histogramme'} · accueil {pending.layouts[id]?.startView}</li>)}</ul>
        <p>Les valeurs sont normalisées aux options prises en charge. Appliquer remplace l’apparence et les vues de tous les profils dans ce navigateur, partagés entre les comptes qui l’utilisent. Aucun droit ni aucune donnée métier ne change.</p>
        <div className="personalization-transfer-actions"><button type="button" onClick={applySettings}>Appliquer cette sauvegarde</button><button type="button" onClick={() => { setPending(undefined); setMessage('Import annulé : aucun réglage modifié.'); }}>Annuler l’import</button></div>
      </section>}
      {!!message && <p role="status">{message}</p>}
    </div>
  </details>;
}
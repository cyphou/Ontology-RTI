import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { CircleDollarSign, ClipboardCheck, MessageSquareText, RefreshCw, Send, ShieldAlert, UsersRound } from 'lucide-react';
import type { PlanningMetricsResult } from '../services/planning-metrics.service';
import type { PlanningWritebackClient } from '../services/planning-writeback.service';
import type { KpiReviewComment } from '../../rayfin/data/KpiReviewComment';
import { buildKpiSnapshots, loadKpiReviewComments, saveKpiReviewComment, type KpiReviewDisposition, type ReviewableMetricKey } from '../services/kpi-review.service';

const dispositions: Array<{ value: KpiReviewDisposition; label: string }> = [
  { value: 'Confirmed', label: 'Confirmé' },
  { value: 'Needs review', label: 'À vérifier' },
  { value: 'Correction suggested', label: 'Correction proposée' },
];
const money = (value: number) => value.toLocaleString('fr-FR', { style: 'currency', currency: 'USD', maximumFractionDigits: 2 });
const number = (value: number) => value.toLocaleString('fr-FR', { maximumFractionDigits: 2 });

export function KpiReviewPanel({ data, client }: { data: PlanningMetricsResult; client?: PlanningWritebackClient }) {
  const snapshots = useMemo(() => buildKpiSnapshots(data.metrics, data.state), [data.metrics, data.state]);
  const [selectedKey, setSelectedKey] = useState<ReviewableMetricKey>('budget');
  const [disposition, setDisposition] = useState<KpiReviewDisposition>('Confirmed');
  const [comment, setComment] = useState('');
  const [comments, setComments] = useState<KpiReviewComment[]>([]);
  const [loading, setLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [message, setMessage] = useState('');
  const [historyError, setHistoryError] = useState('');
  const historyRequest = useRef(0);
  const savePending = useRef(false);
  const selected = snapshots.find((item) => item.key === selectedKey) ?? snapshots[0];

  const refreshComments = useCallback(async () => {
    const request = ++historyRequest.current;
    setHistoryError('');
    if (!client) return;
    setLoading(true);
    try {
      const rows = await loadKpiReviewComments(client, selectedKey);
      if (request === historyRequest.current) setComments(rows);
    }
    catch { if (request === historyRequest.current) setHistoryError('Impossible de charger les validations SQL. Réessayez avec Actualiser, sans renvoyer le commentaire.'); }
    finally { if (request === historyRequest.current) setLoading(false); }
  }, [client, selectedKey]);

  useEffect(() => {
    setComments([]);
    setLoading(false);
    void refreshComments();
    return () => { historyRequest.current++; };
  }, [refreshComments]);

  async function submitReview() {
    if (!client || !selected || savePending.current || !comment.trim() || comment.trim().length > 1000) return;
    savePending.current = true;
    setSaving(true);
    setMessage('');
    try {
      await saveKpiReviewComment(client, selected, disposition, comment);
      setComment('');
      setMessage('Validation enregistrée dans la table SQL de l’application. Le KPI source et le rapport Power BI n’ont pas été modifiés.');
      await refreshComments();
    } catch (error) {
      setMessage(`Validation non enregistrée : ${error instanceof Error ? error.message : 'erreur inconnue'}`);
    } finally { savePending.current = false; setSaving(false); }
  }

  function displayValue(value: number, unit: 'currency' | 'number' | 'percent') {
    if (unit === 'currency') return money(value);
    if (unit === 'percent') return `${number(value)} %`;
    return number(value);
  }

  return <div className="kpi-review view-layout">
    <div className="section-heading"><p className="eyebrow">GOUVERNANCE / VALIDATION HUMAINE</p><h2>Commentaires & validation des KPI</h2><p>Commentez la valeur agrégée observée, sans modifier la source ni prendre de décision automatisée.</p></div>
    <div className="kpi-review-warning"><ShieldAlert size={20} aria-hidden="true" /><p><strong>Write-back séparé, pas dans le modèle.</strong> Le commentaire et le statut sont enregistrés dans la base SQL opérationnelle de l’application. Ils ne modifient ni les faits Lakehouse, ni le modèle sémantique, ni le rapport Power BI. Cette table n’est pas encore reliée au rapport. Usage démonstration sur données synthétiques uniquement.</p></div>
    <div className="kpi-review-layout">
      <section className="kpi-picker" aria-label="Sélection du KPI">
        {snapshots.map((item) => <button key={item.key} type="button" disabled={saving} className={`kpi-choice ${selectedKey === item.key ? 'selected' : ''}`} aria-pressed={selectedKey === item.key} onClick={() => { setSelectedKey(item.key); setMessage(''); }}><span><CircleDollarSign size={17} aria-hidden="true" />{item.label}</span><strong>{displayValue(item.value, item.unit)}</strong><small>{item.sourceState === 'live' ? 'Modèle live' : item.sourceState === 'error' ? 'Secours synthétique · source en erreur' : 'Secours synthétique'}</small></button>)}
      </section>
      <section className="kpi-review-editor" aria-labelledby="kpi-review-editor-title">
        <p className="eyebrow"><ClipboardCheck size={15} aria-hidden="true" /> VALIDATION DU CHIFFRE CAPTURÉ</p>
        <h3 id="kpi-review-editor-title">{selected.label}</h3>
        <div className="kpi-observed"><span>Valeur observée</span><strong>{displayValue(selected.value, selected.unit)}</strong><small>{selected.scopeLabel} · {selected.sourceState === 'live' ? 'modèle live' : 'données de secours synthétiques'}</small></div>
        <label htmlFor="kpi-disposition">Résultat de la vérification<select id="kpi-disposition" disabled={saving} value={disposition} onChange={(event) => setDisposition(event.target.value as KpiReviewDisposition)}>{dispositions.map((item) => <option key={item.value} value={item.value}>{item.label}</option>)}</select></label>
        <label htmlFor="kpi-comment">Commentaire agrégé<textarea id="kpi-comment" disabled={saving} rows={4} maxLength={1000} value={comment} onChange={(event) => setComment(event.target.value)} placeholder="Expliquez la vérification ou la correction suggérée. Aucun nom, identifiant ou détail individuel." /></label>
        <div className="kpi-review-actions"><small>{comment.length}/1000 · Reviewer lié à l’ID de session Rayfin; pas d’adresse courriel enregistrée.</small><button type="button" disabled={!client || saving || !comment.trim()} onClick={() => void submitReview()}><Send size={15} aria-hidden="true" />{saving ? 'Enregistrement…' : 'Enregistrer la validation'}</button></div>
        {!client && <p className="kpi-review-muted">Ouvrez l’application via Fabric avec une session authentifiée pour écrire ou lire les commentaires SQL.</p>}
        {!!message && <p role="status" className="kpi-review-message">{message}</p>}
      </section>
    </div>
    <section className="kpi-review-history" aria-labelledby="kpi-history-title"><div className="kpi-history-heading"><div><p className="eyebrow"><MessageSquareText size={15} aria-hidden="true" /> JOURNAL DE VALIDATION</p><h3 id="kpi-history-title">Commentaires récents · {selected.label}</h3><p>Les commentaires SQL sont visibles aux utilisateurs authentifiés de cette application.</p></div><button className="secondary" type="button" disabled={!client || loading} onClick={() => void refreshComments()}><RefreshCw size={15} aria-hidden="true" />{loading ? 'Actualisation…' : 'Actualiser'}</button></div>
      {!!historyError && <p role="alert" className="kpi-review-message">{historyError}</p>}
      {loading ? <p role="status">Chargement des commentaires…</p> : comments.length === 0 ? <p>{historyError ? 'Historique indisponible.' : 'Aucun commentaire enregistré pour ce KPI.'}</p> : <div className="kpi-comment-list">{comments.map((item) => { const createdAt = new Date(item.createdAt); const timestamp = Number.isNaN(createdAt.getTime()) ? 'Date inconnue' : createdAt.toLocaleString('fr-FR'); return <article className="kpi-comment" key={item.id}><header><span className={`kpi-disposition disposition-${item.disposition.toLowerCase().replaceAll(' ', '-')}`}>{item.disposition}</span><strong>{displayValue(Number(item.observedValue), selected.unit)}</strong><time>{timestamp}</time></header><p>{item.comment}</p><small>Source capturée : {item.sourceState} · référence de session {String(item.reviewerId ?? '').slice(0, 8) || 'inconnue'}</small></article>; })}</div>}
    </section>
    <p className="kpi-review-footnote"><UsersRound size={15} aria-hidden="true" /> Les commentaires sont partagés entre les utilisateurs authentifiés. Le filtrage individuel, la modération, l’audit de conformité et l’intégration Power BI ne sont pas implémentés.</p>
  </div>;
}

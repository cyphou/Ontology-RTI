import { useCallback, useEffect, useState } from 'react';
import { BarChart3, Database, RefreshCw, Save } from 'lucide-react';
import type { ModelInputProposal } from '../../rayfin/data/ModelInputProposal';
import type { PlanningMetricsResult } from '../services/planning-metrics.service';
import type { PlanningWritebackClient } from '../services/planning-writeback.service';
import { intermediateProposal, loadModelInputProposals, parseModelInput, saveModelInputDraft } from '../services/model-inputs.service';

const steps = [25, 50, 75, 100] as const;
const currency = (value: number) => value.toLocaleString('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 2 });
const decimal = (value: number) => value.toLocaleString('en-US', { maximumFractionDigits: 2 });

export function ModelInputsPanel({ data, client, onRefresh, loading }: { data: PlanningMetricsResult; client?: PlanningWritebackClient; onRefresh: () => void; loading: boolean }) {
  const [budget, setBudget] = useState('');
  const [fte, setFte] = useState('');
  const [step, setStep] = useState<number>(100);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState('');
  const [history, setHistory] = useState<ModelInputProposal[]>([]);
  const [historyState, setHistoryState] = useState<'idle' | 'loading' | 'ready' | 'error'>('idle');
  const parsedBudget = parseModelInput(budget, 1e15);
  const parsedFte = parseModelInput(fte, 100000);
  const target = parsedBudget !== undefined && parsedFte !== undefined ? { budget: parsedBudget, fte: parsedFte } : undefined;
  const baseline = { budget: data.metrics.budget, fte: data.metrics.fte };

  const refreshHistory = useCallback(async () => {
    if (!client) return;
    setHistoryState('loading');
    try { setHistory(await loadModelInputProposals(client)); setHistoryState('ready'); }
    catch { setHistoryState('error'); }
  }, [client]);

  useEffect(() => {
    let active = true;
    setHistory([]);
    if (!client) { setHistoryState('idle'); return () => { active = false; }; }
    setHistoryState('loading');
    void loadModelInputProposals(client).then((rows) => { if (active) { setHistory(rows); setHistoryState('ready'); } })
      .catch(() => { if (active) setHistoryState('error'); });
    return () => { active = false; };
  }, [client]);

  async function save() {
    if (!client || !target || busy) return;
    const proposal = intermediateProposal(baseline, target, step / 100);
    setBusy(true);
    try {
      const id = await saveModelInputDraft(client, data, proposal.budget, proposal.fte);
      setMessage(`Scenario saved to SQL: ${id}. Power BI is not connected to this table.`);
      await refreshHistory();
    } catch (error) {
      setMessage(`Scenario not saved: ${error instanceof Error ? error.message : 'request failed'}`);
    } finally { setBusy(false); }
  }

  return <div className="model-inputs">
    <div className="section-heading"><p className="eyebrow">SEMANTIC MODEL / PLANNING</p><h2>Model inputs & scenarios</h2><p>Compare aggregate assumptions and save the selected scenario to SQL.</p></div>
    <div className="model-input-notice"><strong>Separate SQL proposals · synthetic demo only.</strong> Saved values do not change approved budget or workforce data. Power BI is not connected to this table. All authenticated app users can access these proposals; this is not an approval or audit system.</div>
    <div className="model-inputs-grid">
      <section className="model-input-card"><p className="eyebrow">CURRENT BASELINE · {data.state === 'live' ? 'LIVE MODEL' : 'SYNTHETIC FALLBACK'}</p><h3>Enterprise totals</h3><p>{data.message}</p><dl><dt>Budget</dt><dd>{currency(data.metrics.budget)}</dd><dt>Actual</dt><dd>{currency(data.metrics.actual)}</dd><dt>FTE snapshots</dt><dd>{decimal(data.metrics.fte)}</dd></dl><small>Totals cover all periods. FTE sums snapshots and is not point-in-time headcount.</small><div className="model-input-actions"><button className="secondary" type="button" disabled={loading} onClick={onRefresh}><RefreshCw size={15} aria-hidden="true" />{loading ? 'Refreshing…' : 'Refresh baseline'}</button><button className="secondary" type="button" onClick={() => { setBudget(String(data.metrics.budget)); setFte(String(data.metrics.fte)); setMessage(''); }}>Use baseline as starting values</button></div></section>
      <section className="model-input-card"><p className="eyebrow">SQL WRITE-BACK</p><h3>Set your target</h3><p>Enter enterprise totals only; do not enter personal information.</p><label htmlFor="model-budget">Target total budget (USD)<input id="model-budget" type="number" min="0" max="1000000000000000" step="0.01" value={budget} onChange={(event) => setBudget(event.target.value)} /></label><label htmlFor="model-fte">Target total FTE snapshots<input id="model-fte" type="number" min="0" max="100000" step="0.01" value={fte} onChange={(event) => setFte(event.target.value)} /></label><small>Enter both values to compare steps between the current baseline and your target.</small></section>
    </div>
    <section className="model-input-card scenario-panel" aria-labelledby="scenario-options-title"><div className="scenario-header"><div><p className="eyebrow"><BarChart3 size={15} aria-hidden="true" /> SCENARIO COMPARISON</p><h3 id="scenario-options-title">Choose an intermediate step</h3><p>Each step interpolates from the displayed baseline to your target. Only the selected step is saved.</p></div></div>
      {target ? <div className="scenario-options" role="group" aria-label="Intermediate scenarios">{steps.map((percent) => { const scenario = intermediateProposal(baseline, target, percent / 100); return <button key={percent} type="button" className={`scenario-option ${step === percent ? 'selected' : ''}`} aria-pressed={step === percent} onClick={() => setStep(percent)}><span>{percent === 100 ? 'TARGET' : `${percent}% STEP`}</span><strong>{currency(scenario.budget)}</strong><small>{decimal(scenario.fte)} FTE snapshots</small></button>; })}</div> : <p>Enter a valid budget and FTE target to preview scenarios.</p>}
      <div className="model-input-actions"><button type="button" disabled={!client || busy || !target} onClick={() => void save()}><Save size={15} aria-hidden="true" />{busy ? 'Saving…' : `Save ${step}% scenario to SQL`}</button></div>
      <p role="status">{message || (!client ? 'Open the app in an authenticated Fabric session to save a scenario.' : 'Each save creates a new proposal, shared with authenticated app users.')}</p>
    </section>
    <section className="model-input-card scenario-history" aria-labelledby="scenario-history-title"><div className="scenario-header"><div><p className="eyebrow"><Database size={15} aria-hidden="true" /> SQL PROPOSALS</p><h3 id="scenario-history-title">Saved scenarios</h3><p>Latest 20 proposals across authenticated app users, newest first.</p></div><div className="model-input-actions"><button className="secondary" type="button" disabled={!client || historyState === 'loading'} onClick={() => void refreshHistory()}><RefreshCw size={15} aria-hidden="true" />Refresh saved scenarios</button></div></div>
      {!client ? <p>Sign in through Fabric to view saved scenarios.</p> : historyState === 'loading' ? <p role="status">Loading saved scenarios…</p> : historyState === 'error' ? <p role="alert">Could not load SQL proposals. Try refreshing.</p> : history.length === 0 ? <p>No saved scenarios yet.</p> : <div className="scenario-table-scroll"><table><caption>Latest saved SQL scenarios</caption><thead><tr><th scope="col">Saved</th><th scope="col">Baseline source</th><th scope="col">Budget</th><th scope="col">FTE snapshots</th><th scope="col">Proposal ID</th></tr></thead><tbody>{history.map((item) => { const date = new Date(item.createdAt); return <tr key={item.id}><td>{Number.isNaN(date.getTime()) ? 'Unknown' : date.toLocaleString()}</td><td>{item.baselineSource}</td><td>{currency(Number(item.proposedBudget))}</td><td>{decimal(Number(item.proposedFte))}</td><td className="scenario-id">{item.proposalId}</td></tr>; })}</tbody></table></div>}
    </section>
  </div>;
}
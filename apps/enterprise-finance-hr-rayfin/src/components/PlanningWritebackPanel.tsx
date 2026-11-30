import { useState } from 'react';
import { ArrowDownToLine, ArrowRight, BadgeCheck, BadgeDollarSign, ClipboardCheck, FilePenLine, UsersRound, ShieldCheck } from 'lucide-react';
import type { DecisionStatus, PlanningDecision } from '../services/planning-decision.service';
import type { PlanningDisposition } from '../services/planning-writeback.service';
import type { PlanningMetrics } from '../services/planning-metrics.service';

export interface PlanningWritebackInput {
  proposedBudget: number;
  proposedFte: number;
  planningNote: string;
}

interface PlanningWritebackPanelProps {
  decision?: PlanningDecision;
  status?: DecisionStatus;
  connected: boolean;
  busy: boolean;
  message: string;
  hasSavedScenario: boolean;
  metrics: PlanningMetrics;
  onSaveDraft: (input: PlanningWritebackInput) => Promise<void>;
  onSubmit: (input: PlanningWritebackInput) => Promise<void>;
  onRecordReview: (input: { disposition: PlanningDisposition; rationale: string }) => Promise<void>;
}

const dispositions: Array<{ value: PlanningDisposition; label: string; detail: string }> = [
  { value: 'Proceed', label: 'Proceed', detail: 'Keep the aggregate assumption in the planning cycle.' },
  { value: 'Revise', label: 'Revise', detail: 'Return the assumption for another planning pass.' },
  { value: 'Defer', label: 'Defer', detail: 'Pause this planning item for a later cycle.' },
];

export function PlanningWritebackPanel({
  decision,
  status = 'new',
  connected,
  busy,
  message,
  hasSavedScenario,
  metrics,
  onSaveDraft,
  onSubmit,
  onRecordReview,
}: PlanningWritebackPanelProps) {
  const [proposedBudget, setProposedBudget] = useState(String(Math.round(metrics.budget)));
  const [proposedFte, setProposedFte] = useState(metrics.fte.toFixed(1));
  const [planningNote, setPlanningNote] = useState('');
  const [disposition, setDisposition] = useState<PlanningDisposition>('Proceed');
  const [rationale, setRationale] = useState('');
  const needsRationale = disposition !== 'Proceed';
  const parsedBudget = Number(proposedBudget);
  const parsedFte = Number(proposedFte);
  const inputsValid = Number.isFinite(parsedBudget) && parsedBudget >= 0 && Number.isFinite(parsedFte) && parsedFte >= 0 && parsedFte <= 100000;
  const writebackInput: PlanningWritebackInput = { proposedBudget: parsedBudget, proposedFte: parsedFte, planningNote: planningNote.trim() };

  return <section className="writeback-panel" aria-labelledby="writeback-title">
    <div className="writeback-heading">
      <span className="writeback-heading-icon"><ClipboardCheck size={20} aria-hidden="true" /></span>
      <div>
        <p className="eyebrow">GOVERNED WORKFLOW</p>
        <h3 id="writeback-title">Planning write-back</h3>
        <p>Save a draft, route an aggregate scenario for review, or record a human planning disposition.</p>
      </div>
      <span className={`writeback-connection ${connected ? 'is-ready' : ''}`}><i />{connected ? 'Fabric session ready' : 'Fabric sign-in required'}</span>
    </div>

    {!decision ? <div className="writeback-empty"><ShieldCheck size={18} /> Select an aggregate planning signal to see its write-back options.</div> : <>
      <div className="writeback-context">
        <span><UsersBadge /></span>
        <div><small>SELECTED PORTFOLIO</small><strong>{decision.scopeLabel}</strong></div>
        <span className={`writeback-state state-${status}`}>{hasSavedScenario && status === 'new' ? 'Draft saved' : status.replace('-', ' ')}</span>
      </div>

      {status === 'reviewed' ? <div className="writeback-complete"><BadgeCheck size={19} /><div><strong>Human disposition recorded</strong><small>This is planning feedback only; it is not an employment decision.</small></div></div> : <>
      <div className="writeback-inputs">
        <div className="writeback-input-heading"><div><p className="eyebrow">AGGREGATE INPUTS</p><strong>Propose the next planning baseline</strong></div><small>Current: {metrics.fte.toFixed(1)} FTE · {metrics.budget.toLocaleString('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 })}</small></div>
        <div className="writeback-input-grid">
            <label htmlFor="proposed-budget"><span><BadgeDollarSign size={15} /> Proposed budget</span><div className="writeback-number"><span>$</span><input id="proposed-budget" type="number" min="0" step="1000" inputMode="decimal" value={proposedBudget} readOnly={status === 'in-review'} onChange={(event) => setProposedBudget(event.target.value)} aria-describedby="writeback-input-help" /></div></label>
            <label htmlFor="proposed-fte"><span><UsersRound size={15} /> Planned capacity</span><div className="writeback-number"><input id="proposed-fte" type="number" min="0" max="100000" step="0.1" inputMode="decimal" value={proposedFte} readOnly={status === 'in-review'} onChange={(event) => setProposedFte(event.target.value)} aria-describedby="writeback-input-help" /><span>FTE</span></div></label>
        </div>
          {inputsValid && <div className="writeback-impact"><span><strong>{parsedBudget - metrics.budget >= 0 ? '+' : '−'}{Math.abs(parsedBudget - metrics.budget).toLocaleString('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 })}</strong><small>budget change</small></span><i /><span><strong>{parsedFte - metrics.fte >= 0 ? '+' : '−'}{Math.abs(parsedFte - metrics.fte).toFixed(1)} FTE</strong><small>capacity change</small></span></div>}
        <label className="writeback-rationale" htmlFor="planning-note">Planning note <span>Aggregate only · {planningNote.length}/1000</span></label>
          <textarea id="planning-note" rows={2} maxLength={1000} value={planningNote} readOnly={status === 'in-review'} onChange={(event) => setPlanningNote(event.target.value)} placeholder="Describe the planning assumption; do not enter employee names or personal details." />
        <small id="writeback-input-help" className="writeback-input-help">These values are stored as a synthetic planning scenario, not written into the approved budget or workforce source tables.</small>
      </div>

      {status === 'in-review' ? <div className="writeback-review">
        <div className="writeback-dispositions" role="group" aria-label="Planning disposition">
          {dispositions.map((option) => <button key={option.value} type="button" className={disposition === option.value ? 'selected' : ''} aria-pressed={disposition === option.value} onClick={() => setDisposition(option.value)}>
            <strong>{option.label}</strong><small>{option.detail}</small>
          </button>)}
        </div>
        <label className="writeback-rationale" htmlFor="review-rationale">Review note <span>{needsRationale ? 'Required for Revise or Defer' : 'Optional'}</span></label>
        <textarea id="review-rationale" rows={3} maxLength={1000} value={rationale} onChange={(event) => setRationale(event.target.value)} placeholder="Add an aggregate planning note only. Do not enter names, employee details, or sensitive personal information." />
        <div className="writeback-footer"><small>{rationale.length}/1000 · Reviewer identity is not captured.</small><button type="button" className="writeback-primary" disabled={!connected || busy || (needsRationale && !rationale.trim())} onClick={() => void onRecordReview({ disposition, rationale: rationale.trim() })}>{busy ? 'Recording…' : 'Record human disposition'}<ArrowRight size={16} /></button></div>
      </div> : <div className="writeback-options">
        <article className="writeback-option"><span className="option-icon"><FilePenLine size={18} /></span><div><strong>Save draft</strong><small>Save editable budget and capacity assumptions; no disposition is recorded.</small></div><button type="button" disabled={!connected || busy || !inputsValid} onClick={() => void onSaveDraft(writebackInput)}>{busy ? 'Saving…' : hasSavedScenario ? 'Update draft' : 'Save draft'}<ArrowDownToLine size={15} /></button></article>
        <article className="writeback-option featured"><span className="option-icon"><ArrowRight size={18} /></span><div><strong>Submit for review</strong><small>Route the entered aggregate assumptions to a human Finance + HR review.</small></div><button type="button" className="writeback-primary" disabled={!connected || busy || !inputsValid} onClick={() => void onSubmit(writebackInput)}>{busy ? 'Submitting…' : 'Send to review'}<ArrowRight size={15} /></button></article>
      </div>}
      </>}
    </>}

    <p className="writeback-message" role="status">{message}</p>
    <p className="writeback-guardrail"><ShieldCheck size={15} /> Synthetic and aggregate only · no individual employee actions · no automated HR decisions</p>
  </section>;
}

function UsersBadge() {
  return <span aria-hidden="true" className="users-badge">HR</span>;
}

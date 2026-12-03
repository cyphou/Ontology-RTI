import { useEffect, useState, type CSSProperties } from 'react';
import { AlertTriangle, ArrowUpRight, BadgeDollarSign, BarChart3, BriefcaseBusiness, Cake, CalendarClock, CalendarDays, CalendarOff, ChartNoAxesCombined, ChartPie, CircleDollarSign, ClipboardCheck, DatabaseZap, FileSpreadsheet, GitBranch, HeartHandshake, LayoutDashboard, MessageCircleQuestion, Network, Plus, RefreshCw, Save, ShieldCheck, Sparkles, UserRoundPlus, Users, UsersRound, VenusAndMars } from 'lucide-react';
import { attendanceSummary, syntheticAttendance } from './services/attendance.service';
import { absenceSummary, suppressSmallGroup, syntheticAbsence } from './services/absence.service';
import { compensationSummary, syntheticCompensation } from './services/compensation.service';
import { recruitmentSummary, requiresAttention, syntheticRecruitment } from './services/recruitment.service';
import { buildPlanningDecisions, type DecisionStatus } from './services/planning-decision.service';
import { aggregateQuestions, askPlanningQuestion, dataAgentPortalUrl, isDataAgentConfigured, isFabricIqConfigured, type PlanningAnswer } from './services/data-agent.service';
import { evaluatePlanningScenario, planningDemoScenarios, planningDemoSteps, type PlanningDemoStep } from './services/planning-demo.service';
import { loadPlanningMetrics, syntheticPlanningMetrics, type PlanningMetricsResult } from './services/planning-metrics.service';
import { buildPlanningSeries, seriesMax, type PlanningWindow } from './services/planning-series.service';
import { workforceDashboard, workforceDepartments, type WorkforceWindow } from './services/workforce-dashboard.service';
import { aggregateHRInsights, distributionMaximum, type AggregateDistributionBucket } from './services/hr-insights.service';
import { connectPlanningWriteback, loadPlanningWritebackState, markPlanningScenarioReviewed, recordPlanningReview, savePlanningScenario, type PlanningDisposition, type PlanningWritebackClient } from './services/planning-writeback.service';
import './global.css';
import './hr-polish.css';
import './writeback.css';
import { PlanningWritebackPanel, type PlanningWritebackInput } from './components/PlanningWritebackPanel';
import { PowerBIReport } from './components/PowerBIReport';
import { ModelInputsPanel } from './components/ModelInputsPanel';
import { SecurityStatus } from './components/SecurityStatus';
import { AccessAdminPanel } from './components/AccessAdminPanel';
import './components/access-admin.css';
import { AppearanceSettings } from './components/AppearanceSettings';
import { defaultAppearancePreferences, loadAppearancePreferences, resetAppearancePreferences, saveAppearancePreferences, type AppearancePreferences, type DemoProfile } from './services/appearance-preferences.service';
import './appearance.css';
import './components/kpi-review.css';
import { ProfileSwitcher } from './components/ProfileSwitcher';
import { KpiReviewPanel } from './components/KpiReviewPanel';
import { ViewCustomization } from './components/ViewCustomization';
import { PersonalizationMenu } from './components/PersonalizationMenu';
import { PersonalizationTransfer } from './components/PersonalizationTransfer';
import { ProfileLayoutCopy } from './components/ProfileLayoutCopy';
import type { PersonalizationSettings } from './services/personalization-transfer.service';
import { defaultViewLayout, loadProfileLayouts, normalizeViewLayout, saveProfileLayouts, type PlanningView, type ViewLayout } from './services/view-customization.service';

type Tab = PlanningView;

const tabIcons: Record<Tab, typeof Users> = {
  'Enterprise Overview': LayoutDashboard,
  Finance: BadgeDollarSign,
  Workforce: UsersRound,
  Planning: ClipboardCheck,
  'KPI review': ChartNoAxesCombined,
  'Model inputs': FileSpreadsheet,
  Exceptions: CalendarOff,
  Graph: Network,
  'Power BI': BarChart3,
  'Ask Fabric IQ': MessageCircleQuestion,
  'Security status': ShieldCheck,
  Administration: Users,
};

function money(value: number): string {
  return value.toLocaleString('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 });
}

function Metric({ icon: Icon, label, value, note, tone = 'teal' }: { icon: typeof Users; label: string; value: string; note: string; tone?: 'teal' | 'coral' | 'gold' | 'ink' }) {
  return <article className={`metric metric-${tone}`}><span className="metric-icon"><Icon size={20} aria-hidden="true" /></span><p>{label}</p><strong>{value}</strong><small>{note}</small></article>;
}

function Heading({ eyebrow, title, detail }: { eyebrow: string; title: string; detail: string }) {
  return <div className="section-heading"><p className="eyebrow">{eyebrow}</p><h2>{title}</h2><p>{detail}</p></div>;
}

function PlanningPulse({ metrics, window, onWindowChange, layout }: { metrics: PlanningMetricsResult['metrics']; window: PlanningWindow; onWindowChange: (value: PlanningWindow) => void; layout: ViewLayout }) {
  const series = buildPlanningSeries(metrics, window);
  const maximum = seriesMax(series);
  if (!layout.visuals.trend) return null;
  if (layout.trendMode === 'table') return <div className="planning-pulse"><div className="pulse-header"><h3>Budget, actual and forecast</h3><div className="window-picker" aria-label="Planning time window">{([3, 6, 12] as PlanningWindow[]).map((value) => <button key={value} type="button" className={window === value ? 'active' : ''} aria-pressed={window === value} onClick={() => onWindowChange(value)}>{value}M</button>)}</div></div><div className="planning-table-scroll"><table className="planning-trend-table"><caption>Tendance de planification · mêmes données que l’histogramme</caption><thead><tr><th scope="col">Période</th><th scope="col">Budget</th><th scope="col">Réalisé</th><th scope="col">Prévision</th><th scope="col">Écart</th></tr></thead><tbody>{series.map((point) => <tr key={point.label}><th scope="row">{point.label}</th><td>{money(point.budget)}</td><td>{money(point.actual)}</td><td>{money(point.forecast)}</td><td>{money(point.variance)}</td></tr>)}</tbody></table></div></div>;
  return <div className="planning-pulse"><div className="pulse-header"><div><p className="eyebrow">ROLLING PLAN PULSE</p><h3>Budget, actual and forecast</h3></div><div className="window-picker" aria-label="Planning time window">{([3, 6, 12] as PlanningWindow[]).map((value) => <button key={value} type="button" className={window === value ? 'active' : ''} aria-pressed={window === value} onClick={() => onWindowChange(value)}>{value}M</button>)}</div></div><div className="pulse-legend"><span><i className="legend-budget" />Budget</span><span><i className="legend-actual" />Actual</span><span><i className="legend-forecast" />Forecast</span></div><div className="pulse-chart" aria-label={`${window}-month budget actual and forecast chart`}>{series.map((point) => <div className="pulse-column" key={point.label}><div className="bars"><span className="bar bar-budget" style={{ height: `${point.budget / maximum * 100}%` }} title={`${point.label} budget ${money(point.budget)}`} /><span className="bar bar-actual" style={{ height: `${point.actual / maximum * 100}%` }} title={`${point.label} actual ${money(point.actual)}`} /><span className="bar bar-forecast" style={{ height: `${point.forecast / maximum * 100}%` }} title={`${point.label} forecast ${money(point.forecast)}`} /></div><strong>{point.label}</strong><small className={point.variance > 0 ? 'over-plan' : 'under-plan'}>{point.variance > 0 ? '+' : ''}{money(point.variance)}</small></div>)}</div></div>;
}

export default function App() {
  const [appearance, setAppearance] = useState(loadAppearancePreferences);
  const [customization, setCustomization] = useState(loadProfileLayouts);
  const profile = appearance.preferences.demoProfile;
  const layout = customization.layouts[profile] ?? defaultViewLayout(profile);
  const tabs = layout.tabOrder.filter((item) => !layout.hiddenTabs.includes(item));
  const [activeTab, setActiveTab] = useState<Tab>(() => layout.startView);
  const tab = tabs.includes(activeTab) ? activeTab : 'Enterprise Overview';
  function changeLayout(next: ViewLayout): boolean {
    const safe = normalizeViewLayout(next, profile);
    const layouts = { ...customization.layouts, [profile]: safe };
    const saved = saveProfileLayouts(layouts);
    setCustomization({ layouts, storageAvailable: saved });
    if (safe.hiddenTabs.includes(activeTab)) setActiveTab('Enterprise Overview');
    return saved;
  }
  function setTab(next: Tab) {
    if (layout.hiddenTabs.includes(next)) changeLayout({ ...layout, hiddenTabs: layout.hiddenTabs.filter((item) => item !== next) });
    setActiveTab(next);
  }
  function changeAppearance(preferences: AppearancePreferences) {
    setAppearance({ preferences, storageAvailable: saveAppearancePreferences(preferences) });
  }
  function changeDemoProfile(profile: DemoProfile) {
    changeAppearance({ ...appearance.preferences, demoProfile: profile });
    setActiveTab((customization.layouts[profile] ?? defaultViewLayout(profile)).startView);
  }
  function importPersonalization(settings: PersonalizationSettings): boolean {
    const appearanceSaved = saveAppearancePreferences(settings.appearance);
    const layoutsSaved = saveProfileLayouts(settings.layouts);
    setAppearance({ preferences: settings.appearance, storageAvailable: appearanceSaved });
    setCustomization({ layouts: settings.layouts, storageAvailable: layoutsSaved });
    setActiveTab((settings.layouts[settings.appearance.demoProfile] ?? defaultViewLayout(settings.appearance.demoProfile)).startView);
    return appearanceSaved && layoutsSaved;
  }
  function resetAppearance() {
    setAppearance({ preferences: { ...defaultAppearancePreferences }, storageAvailable: resetAppearancePreferences() });
    setTab('Enterprise Overview');
  }
  const fabricIqConfigured = isFabricIqConfigured();
  const dataAgentConfigured = isDataAgentConfigured();
  const agentPortalUrl = dataAgentPortalUrl();
  const [question, setQuestion] = useState<string>(fabricIqConfigured ? aggregateQuestions[0] : 'Where is spend variance affecting capacity?');
  const [data, setData] = useState<PlanningMetricsResult>({ metrics: syntheticPlanningMetrics, state: 'fallback', message: 'Loading planning data...' });
  const [loading, setLoading] = useState(true);
  const [answer, setAnswer] = useState<PlanningAnswer>();
  const [asking, setAsking] = useState(false);
  const sourceLabels: Record<PlanningAnswer['source'], string> = {
    'power-bi-fabric-iq': 'Power BI Fabric IQ',
    agent: 'Fabric Data Agent',
    fallback: 'Local planning engine',
    'not-run': 'Not submitted',
  };
  async function submitQuestion() {
    setAsking(true);
    setAnswer(undefined);
    try {
      setAnswer(await askPlanningQuestion(question, metrics));
    } finally {
      setAsking(false);
    }
  }
  const [demoStep, setDemoStep] = useState<PlanningDemoStep>('baseline');
  const [selectedScenarioId, setSelectedScenarioId] = useState('base');
  const [planningWindow, setPlanningWindow] = useState<PlanningWindow>(6);
  const [workforceWindow, setWorkforceWindow] = useState<WorkforceWindow>(6);
  const [workforceDepartment, setWorkforceDepartment] = useState('All');
  const [decisionStatus, setDecisionStatus] = useState<Record<string, DecisionStatus>>({});
  const [selectedDecisionId, setSelectedDecisionId] = useState<string>();
  const [writebackClient, setWritebackClient] = useState<PlanningWritebackClient>();
  const [writebackMessage, setWritebackMessage] = useState('Checking Fabric write-back session…');
  const [writebackBusy, setWritebackBusy] = useState(false);
  const [scenarioIds, setScenarioIds] = useState<Partial<Record<'spend' | 'capacity' | 'absence' | 'recruitment', string>>>({});
  const refresh = async () => { setLoading(true); setData(await loadPlanningMetrics()); setLoading(false); };
  useEffect(() => { void refresh(); }, []);
  useEffect(() => {
    let active = true;
    void connectPlanningWriteback().then(async (client) => {
      if (!active) return;
      if (!client) {
        setWritebackMessage('Write-back is available only when this app is opened in an authenticated Fabric session.');
        return;
      }
      setWritebackClient(client);
      setWritebackMessage('Authenticated Fabric write-back ready; reviewer identity is not captured by this demo.');
      try {
        const persisted = await loadPlanningWritebackState(client);
        if (!active) return;
        setScenarioIds(persisted.scenarioIds);
        setDecisionStatus((current) => ({ ...current, ...persisted.decisionStatus }));
      } catch {
        if (active) setWritebackMessage('Fabric session is ready, but saved review status could not be loaded.');
      }
    }).catch((error: unknown) => {
      if (active) setWritebackMessage(`Write-back unavailable: ${error instanceof Error ? error.message : 'authentication failed'}`);
    });
    return () => { active = false; };
  }, []);

  const metrics = data.metrics;
  const compensation = compensationSummary(syntheticCompensation);
  const attendance = attendanceSummary(syntheticAttendance);
  const absence = absenceSummary(syntheticAbsence);
  const recruitment = recruitmentSummary(syntheticRecruitment);
  const workforce = workforceDashboard(workforceWindow, workforceDepartment);
  const absenceVisible = suppressSmallGroup({ count: 12, hours: syntheticAbsence.absenceHours });
  const scenario = planningDemoScenarios.find((item) => item.id === selectedScenarioId) ?? planningDemoScenarios[0];
  const outcome = evaluatePlanningScenario(metrics, scenario);
  const decisions = buildPlanningDecisions({ planning: metrics, compensation: syntheticCompensation, attendance: syntheticAttendance, absence: { ...syntheticAbsence, populationCount: metrics.headcount }, recruitment: syntheticRecruitment }).map((decision) => ({ ...decision, status: decisionStatus[decision.id] ?? decision.status }));
  const selectedDecision = decisions.find((decision) => decision.id === selectedDecisionId) ?? decisions[0];

  async function updateDecision(action: 'save-draft' | 'send-for-review' | 'record-review', review?: { disposition: PlanningDisposition; rationale: string }, inputs?: PlanningWritebackInput) {
    if (!selectedDecision) return;
    if (!writebackClient) {
      setWritebackMessage('Open the app inside Fabric with an authenticated session to save this review.');
      return;
    }
    if (action === 'record-review' && (review?.disposition ?? 'Proceed') !== 'Proceed' && !(review?.rationale ?? '').trim()) {
      setWritebackMessage('Add a short aggregate planning note for Revise or Defer.');
      return;
    }
    setWritebackBusy(true);
    try {
      if (action !== 'record-review') {
        const scenarioId = scenarioIds[selectedDecision.id] ?? `hr-${selectedDecision.id}-${crypto.randomUUID()}`;
        const proposed = inputs ?? { proposedBudget: metrics.budget, proposedFte: metrics.fte, planningNote: '' };
        const savedScenario = await savePlanningScenario(writebackClient, {
          scenarioId,
          status: action === 'save-draft' ? 'Draft' : 'In review',
          decisionId: selectedDecision.id,
          scopeLabel: selectedDecision.scopeLabel,
          evidence: selectedDecision.evidence,
          metrics,
          scenario,
          outcome: { ...outcome, projectedVariance: outcome.projectedSpend - proposed.proposedBudget, projectedFte: proposed.proposedFte },
          proposedBudget: proposed.proposedBudget,
          proposedFte: proposed.proposedFte,
          planningNote: proposed.planningNote,
        });
        setScenarioIds((current) => ({ ...current, [selectedDecision.id]: scenarioId }));
        setDecisionStatus((current) => ({ ...current, [selectedDecision.id]: savedScenario.status === 'Reviewed' ? 'reviewed' : savedScenario.status === 'In review' ? 'in-review' : 'new' }));
        setWritebackMessage(action === 'save-draft' ? 'Aggregate draft saved. No review disposition was recorded.' : 'Aggregate scenario submitted to the Finance + HR review queue.');
      } else {
        const scenarioId = scenarioIds[selectedDecision.id];
        if (!scenarioId) throw new Error('Save or submit the aggregate scenario before recording its review.');
        await recordPlanningReview(writebackClient, {
          scenarioId,
          disposition: review?.disposition ?? 'Proceed',
          rationale: review?.rationale ?? '',
        });
        await markPlanningScenarioReviewed(writebackClient, scenarioId);
        setDecisionStatus((current) => ({ ...current, [selectedDecision.id]: 'reviewed' }));
        setWritebackMessage(`${review?.disposition ?? 'Proceed'} recorded for this aggregate planning scenario. Reviewer identity is not captured.`);
      }
    } catch (error) {
      setWritebackMessage(`Write-back failed: ${error instanceof Error ? error.message : 'request failed'}`);
    } finally {
      setWritebackBusy(false);
    }
  }

  const appearanceStyle = {
    '--appearance-gap': `${12 * appearance.preferences.spacing / 100}px`,
    '--appearance-compact-gap': `${8 * appearance.preferences.spacing / 100}px`,
    '--appearance-compact-padding': `${13 * appearance.preferences.spacing / 100}px`,
    '--appearance-card-padding': `${18 * appearance.preferences.spacing / 100}px`,
    '--appearance-workspace-padding': `${26 * appearance.preferences.spacing / 100}px`,
    '--appearance-rounding': `${appearance.preferences.rounding}px`,
    '--view-chart-height': `${layout.chartHeight}px`,
  } as CSSProperties;

  return <main className="finance-app" style={appearanceStyle} data-palette={appearance.preferences.palette} data-density={appearance.preferences.density} data-reduced-motion={appearance.preferences.reducedMotion} data-demo-profile={appearance.preferences.demoProfile} data-kpi-columns={layout.kpiColumns} data-card-style={layout.cardStyle} data-metric-icons={layout.showMetricIcons}>
    <header className="app-header">
      <div className="brand-lockup">
        <div className="brand-mark" aria-hidden="true"><HeartHandshake size={30} strokeWidth={1.7} /></div>
        <div className="brand-copy"><p className="brand-name">NORTHSTAR <span>PLANNING</span></p><p className="eyebrow">PEOPLE + FINANCE / {data.state.toUpperCase()}</p><h1>Finance + Workforce Planning</h1><p className="header-intro">A clearer picture of people, capacity and planning.</p><p className="sub">{data.message}. Synthetic, aggregate measures only. No automated HR decisions.</p></div>
      </div>
      <div className="header-actions"><div className={`connection-state state-${data.state}`}><span className="state-dot" />{data.state === 'live' ? 'Fabric live' : data.state === 'error' ? 'Review data connection' : 'Synthetic preview'}</div><button className="icon-button" type="button" title="Refresh aggregate planning data" aria-label="Refresh aggregate planning data" onClick={() => void refresh()}><RefreshCw className={loading ? 'spinning' : ''} size={18} aria-hidden="true" /></button><span className="role"><ShieldCheck size={17} aria-hidden="true" /> Aggregate-only reporting</span>
        <PersonalizationMenu>
          <ProfileSwitcher profile={appearance.preferences.demoProfile} onChange={changeDemoProfile} />
          <AppearanceSettings preferences={appearance.preferences} storageAvailable={appearance.storageAvailable} onChange={changeAppearance} onReset={resetAppearance} />
          <ViewCustomization profile={profile} layout={layout} storageAvailable={customization.storageAvailable} onChange={changeLayout} />
          <ProfileLayoutCopy key={profile} profile={profile} layouts={customization.layouts} onApply={changeLayout} />
          <PersonalizationTransfer settings={{ appearance: appearance.preferences, layouts: customization.layouts }} onApply={importPersonalization} />
        </PersonalizationMenu>
      </div>
    </header>
    <nav className="view-nav" aria-label="Enterprise planning views">{tabs.map((item) => { const Icon = tabIcons[item]; return <button className={tab === item ? 'active' : ''} key={item} type="button" aria-current={tab === item ? 'page' : undefined} onClick={() => setTab(item)}><Icon size={16} aria-hidden="true" />{item}</button>; })}</nav>
    {layout.visuals.metrics && <section className="metrics" aria-label="Enterprise planning metrics"><Metric icon={BriefcaseBusiness} label="Actual spend" value={money(metrics.actual)} note={`${metrics.variancePercent.toFixed(1)}% to budget`} /><Metric icon={UsersRound} label="Planned workforce" value={`${metrics.fte.toFixed(1)} FTE`} note="Capacity planning measure" tone="ink" /><Metric icon={BadgeDollarSign} label="Total compensation" value={money(syntheticCompensation.total)} note="Demo · aggregate payroll and benefits" tone="gold" /><Metric icon={UserRoundPlus} label="Open demand" value={`${recruitment.openings} roles`} note="Demo · recruitment pipeline aggregate" tone="coral" /></section>}
    <section className="workspace" aria-label={`${tab} view`}>
      {tab === 'Enterprise Overview' && <div className="overview-layout">
        <div className="overview-heading"><Heading eyebrow="PEOPLE + BUSINESS" title="Enterprise overview" detail="Explore the signals connecting your workforce and financial plan." /><div className="overview-context"><UsersRound size={18} aria-hidden="true" /><span>Aggregate perspective<small>Choose a signal to review</small></span></div></div>
        {layout.visuals.signals && <div className="signal-grid">
          <button className="signal signal-finance" type="button" onClick={() => { setTab('Planning'); setSelectedDecisionId('spend'); }}><span className="signal-top"><span className="signal-icon"><BarChart3 size={20} aria-hidden="true" /></span><span className="signal-category">FINANCE</span></span><strong>{money(metrics.variance)}</strong><p>Current spend variance</p><span className="signal-action">Review signal <ArrowUpRight size={15} aria-hidden="true" /></span></button>
          <button className="signal signal-capacity" type="button" onClick={() => { setTab('Planning'); setSelectedDecisionId('capacity'); }}><span className="signal-top"><span className="signal-icon"><CalendarClock size={20} aria-hidden="true" /></span><span className="signal-category">CAPACITY · DEMO</span></span><strong>{(attendance.attendanceRate * 100).toFixed(1)}%</strong><p>Approved hours to schedule</p><span className="signal-action">Review signal <ArrowUpRight size={15} aria-hidden="true" /></span></button>
          <button className="signal signal-absence" type="button" onClick={() => { setTab('Planning'); setSelectedDecisionId('absence'); }}><span className="signal-top"><span className="signal-icon"><Users size={20} aria-hidden="true" /></span><span className="signal-category">ABSENCE · DEMO</span></span><strong>{absence.absenceDays.toFixed(1)} days</strong><p>Aggregate planning impact</p><span className="signal-action">Review signal <ArrowUpRight size={15} aria-hidden="true" /></span></button>
          <button className="signal signal-recruitment" type="button" onClick={() => { setTab('Planning'); setSelectedDecisionId('recruitment'); }}><span className="signal-top"><span className="signal-icon"><UserRoundPlus size={20} aria-hidden="true" /></span><span className="signal-category">RECRUITMENT · DEMO</span></span><strong>{recruitment.openings}</strong><p>Open capacity roles</p><span className="signal-action">Review signal <ArrowUpRight size={15} aria-hidden="true" /></span></button>
        </div>}
        <PlanningPulse metrics={metrics} window={planningWindow} onWindowChange={setPlanningWindow} layout={layout} />{layout.visuals.map && <div className="planning-map" aria-label="Aggregate planning map"><span>Legal entity</span><GitBranch size={18} aria-hidden="true" /><span>Business unit</span><GitBranch size={18} aria-hidden="true" /><span>Cost center</span><GitBranch size={18} aria-hidden="true" /><span>Department portfolio</span><GitBranch size={18} aria-hidden="true" /><strong>{decisions.length} review signals</strong></div>}
      </div>}
      {tab === 'Finance' && <div className="view-layout"><Heading eyebrow="COMPENSATION" title="Compensation planning" detail="Aggregate payroll, reward and cost-per-FTE signals. No employee pay is displayed." /><div className="metric-row"><Metric icon={CircleDollarSign} label="Total compensation" value={money(syntheticCompensation.total)} note="Payroll and benefits aggregate" /><Metric icon={BarChart3} label="Cost per FTE" value={money(compensation.payrollCostPerFte)} note="Blended enterprise measure" tone="gold" /><Metric icon={AlertTriangle} label="Salary plan variance" value={money(compensation.salaryPlanVariance)} note="Against approved plan" tone="coral" /></div><PlanningPulse metrics={metrics} window={planningWindow} onWindowChange={setPlanningWindow} layout={layout} /></div>}
      {tab === 'Workforce' && <div className="view-layout"><Heading eyebrow="WORKFORCE INTELLIGENCE" title="Attrition and workforce movement" detail="A governed aggregate report for headcount movement, retention signals and workforce capacity." /><WorkforceDashboard window={workforceWindow} department={workforceDepartment} onWindowChange={setWorkforceWindow} onDepartmentChange={setWorkforceDepartment} /><HRIndicators compensation={syntheticCompensation} employeeCount={1260} /></div>}
      {tab === 'Planning' && <div className="planning view-layout"><Heading eyebrow="AGGREGATE DECISION WORKSPACE" title="Planning map and review queue" detail="Select a portfolio signal, compare an aggregate scenario, then record a human review. No worker-level action is available." /><div className="decision-layout"><aside className="decision-queue" aria-label="Planning decision queue"><p className="eyebrow">REVIEW QUEUE</p>{decisions.map((decision) => <button type="button" className={selectedDecision?.id === decision.id ? 'selected' : ''} key={decision.id} onClick={() => setSelectedDecisionId(decision.id)}><span>{decision.status}</span><strong>{decision.scopeLabel}</strong><small>{decision.recommendedNextStep}</small></button>)}</aside><div className="decision-detail">{selectedDecision ? <><p className="eyebrow">{selectedDecision.status.toUpperCase()}</p><h3>{selectedDecision.scopeLabel}</h3><ul>{selectedDecision.evidence.map((item) => <li key={item}>{item}</li>)}</ul><p>{selectedDecision.recommendedNextStep}</p></> : <p>No privacy-safe decision signal is available.</p>}</div></div><div className="stepper">{(Object.keys(planningDemoSteps) as PlanningDemoStep[]).map((step, index) => <button type="button" className={demoStep === step ? 'active' : ''} key={step} onClick={() => setDemoStep(step)}><span>{index + 1}</span>{planningDemoSteps[step].title}</button>)}</div><p>{planningDemoSteps[demoStep].detail}</p>{demoStep === 'scenario' && <div className="comparison"><label htmlFor="scenario">Synthetic planning assumption<select id="scenario" value={selectedScenarioId} onChange={(event) => setSelectedScenarioId(event.target.value)}>{planningDemoScenarios.map((item) => <option key={item.id} value={item.id}>{item.label}</option>)}</select></label><p>{scenario.rationale}</p><div className="comparison-grid"><div><span>BASELINE</span><strong>{money(metrics.forecast)}</strong><small>{metrics.fte.toFixed(1)} aggregate FTE</small></div><div><span>SCENARIO</span><strong>{money(outcome.projectedSpend)}</strong><small>{outcome.projectedFte.toFixed(1)} aggregate FTE</small></div><div><span>TO BUDGET</span><strong>{money(outcome.projectedVariance)}</strong><small>Human review required</small></div></div></div>}<p>Scenario status: <strong>{selectedDecision?.status ?? 'new'}</strong>. This is a planning disposition only; no employment decision is generated.</p></div>}
      {tab === 'Exceptions' && <div className="view-layout"><Heading eyebrow="OPERATIONS REVIEW" title="Absence, recruitment & data quality" detail="Only aggregate signals are shown, with small-group suppression." /><div className="exception-grid"><article><div className="panel-label"><CalendarClock size={18} /> ABSENCE</div><strong>{absenceVisible ? `${absence.absenceDays.toFixed(1)} days` : 'Suppressed'}</strong><p>{absenceVisible ? `${(absence.absenceRate * 100).toFixed(1)}% of scheduled hours.` : 'Below the minimum group threshold.'}</p></article><article><div className="panel-label"><UserRoundPlus size={18} /> RECRUITMENT</div><strong>{recruitment.openings} openings</strong><p>{recruitment.activeCandidates} aggregate candidates. {requiresAttention(syntheticRecruitment) ? 'Coverage needs review.' : 'Coverage is within threshold.'}</p></article><article><div className="panel-label"><DatabaseZap size={18} /> DATA QUALITY</div><strong>Ready for review</strong><p>Planning measures are complete; small groups and all detail-level HR records are excluded.</p></article></div></div>}
      {tab === 'Graph' && <div className="view-layout"><Heading eyebrow="CONTEXT EXPLORER" title="Enterprise planning graph" detail="Select a domain or signal to inspect its evidence and open the corresponding decision view." /><GraphExplorer metrics={metrics} workforce={workforce} recruitment={recruitment} decisionCount={decisions.length} onNavigate={setTab} /></div>}
      {tab === 'KPI review' && <KpiReviewPanel data={data} client={writebackClient} />}
      {tab === 'Model inputs' && <ModelInputsPanel data={data} client={writebackClient} onRefresh={() => void refresh()} loading={loading} />}
      {tab === 'Power BI' && <PowerBIReport />}
      {tab === 'Security status' && <SecurityStatus />}
      {tab === 'Administration' && <AccessAdminPanel />}
      {tab === 'Ask Fabric IQ' && <div className="ask view-layout">
        <Heading eyebrow="GOVERNED Q&A" title="Ask Fabric IQ" detail={fabricIqConfigured
          ? 'Choose an approved aggregate question for Power BI Fabric IQ.'
          : 'Ask about aggregate planning measures only. Do not enter personal information.'} />
        {agentPortalUrl && <div><a className="powerbi-link" href={agentPortalUrl} target="_blank" rel="noopener noreferrer">Open published Fabric Data Agent <ArrowUpRight size={16} aria-hidden="true" /></a><p>Opens a separate Fabric chat. Sign-in and access to the agent and its data sources are required; questions entered below are not sent to that chat.</p></div>}
        <p className="model-input-notice" role="status">{fabricIqConfigured || dataAgentConfigured
          ? 'A gateway is configured; availability is verified only when a question is submitted. Check the answer source below.'
          : 'Fabric IQ and Data Agent gateways are not configured. Answers use the local planning engine, not an AI agent.'}</p>
        <div className="stepper" role="group" aria-label="Suggested aggregate questions">
          {aggregateQuestions.map((prompt) => <button key={prompt} type="button" aria-pressed={question === prompt} disabled={asking} onClick={() => setQuestion(prompt)}>{prompt}</button>)}
        </div>
        <label htmlFor="question">Planning question</label>
        <div className="ask-row">
          <input id="question" value={question} readOnly={fabricIqConfigured || asking} onChange={(event) => setQuestion(event.target.value)} />
          <button type="button" disabled={asking || !question.trim()} onClick={() => void submitQuestion()}>{asking ? 'Asking…' : 'Ask'}</button>
        </div>
        <div className="answer" aria-live="polite">
          {answer && <p>Source: {sourceLabels[answer.source]}{answer.fallbackReason && ` · Fallback: ${answer.fallbackReason}`}</p>}
          <p>{answer?.text ?? (asking ? 'Waiting for an answer…' : 'Ask about aggregate spend, capacity, absence or recruitment. Individual HR records are not available.')}</p>
          {!!answer?.evidence?.length && <ul aria-label="Answer evidence">{answer.evidence.map((item, index) => <li key={`${index}-${item}`}>{item}</li>)}</ul>}
        </div>
      </div>}
    </section>
    {tab === 'Planning' && <PlanningWritebackPanel
      key={selectedDecision?.id ?? 'planning-none'}
      decision={selectedDecision}
      status={selectedDecision?.status}
      connected={Boolean(writebackClient)}
      busy={writebackBusy}
      message={writebackMessage}
      metrics={metrics}
      hasSavedScenario={Boolean(selectedDecision && scenarioIds[selectedDecision.id])}
      onSaveDraft={(inputs) => updateDecision('save-draft', undefined, inputs)}
      onSubmit={(inputs) => updateDecision('send-for-review', undefined, inputs)}
      onRecordReview={(input) => updateDecision('record-review', input)}
    />}
  </main>;
}

function WorkforceDashboard({ window, department, onWindowChange, onDepartmentChange }: { window: WorkforceWindow; department: string; onWindowChange: (value: WorkforceWindow) => void; onDepartmentChange: (value: string) => void }) {
  const dashboard = workforceDashboard(window, department);
  const trendMaximum = Math.max(1, ...dashboard.trend.flatMap((point) => [point.joining, point.leaving]));
  const departmentTotals = dashboard.departments.map((item) => ({ label: item.label, total: item.male + item.female + item.other })).filter((item) => item.total >= 5);
  const reasonTotals = dashboard.reasons.map((item) => ({ label: item.label, total: item.male + item.female + item.other })).filter((item) => item.total >= 5);
  const departmentMaximum = Math.max(1, ...departmentTotals.map((item) => item.total));
  const reasonMaximum = Math.max(1, ...reasonTotals.map((item) => item.total));

  return <div className="workforce-report">
    <div className="report-toolbar"><div><p className="eyebrow"><UsersRound size={14} /> WORKFORCE / ATTRITION</p><h3>People & capacity pulse</h3></div><div className="report-filters"><label>Department<select value={department} onChange={(event) => onDepartmentChange(event.target.value)}>{workforceDepartments.map((item) => <option key={item}>{item}</option>)}</select></label><div className="window-picker" aria-label="Workforce reporting window">{([3, 6, 12] as WorkforceWindow[]).map((value) => <button key={value} type="button" className={window === value ? 'active' : ''} aria-pressed={window === value} onClick={() => onWindowChange(value)}>{value}M</button>)}</div></div></div>
    <div className="workforce-kpis">
      <div><span><UsersRound size={14} /> Total employees</span><strong>{dashboard.employees.toLocaleString()}</strong><small>Aggregate headcount</small></div>
      <div><span><UserRoundPlus size={14} /> Employees joining</span><strong>{dashboard.joining}</strong><small>Selected reporting scope</small></div>
      <div><span><Users size={14} /> Employees leaving</span><strong>{dashboard.leaving}</strong><small>Human review signal</small></div>
      <div><span><ChartNoAxesCombined size={14} /> Inbound / outbound</span><strong>{(dashboard.joining / Math.max(1, dashboard.leaving)).toFixed(2)}</strong><small>Movement ratio</small></div>
      <div><span><CalendarClock size={14} /> Average tenure</span><strong>{dashboard.averageTenure} years</strong><small>Enterprise aggregate</small></div>
    </div>
    <div className="workforce-grid">
      <article className="report-panel trend-panel"><div className="panel-heading"><span><ChartNoAxesCombined size={15} /> ATTRITION TREND</span><div className="pulse-legend"><span><i className="legend-actual" />Joining</span><span><i className="legend-forecast" />Leaving</span></div></div><div className="trend-chart">{dashboard.trend.map((point) => <div className="trend-column" key={point.label}><div className="trend-bars"><i className="trend-join" style={{ height: `${point.joining / trendMaximum * 100}%` }} title={`${point.label} joining ${point.joining}`} /><i className="trend-leave" style={{ height: `${point.leaving / trendMaximum * 100}%` }} title={`${point.label} leaving ${point.leaving}`} /></div><strong>{point.label}</strong></div>)}</div></article>
      <article className="report-panel"><div className="panel-heading"><span><BriefcaseBusiness size={15} /> HEADCOUNT BY DEPARTMENT</span><small>Portfolio totals</small></div><div className="aggregate-bars">{departmentTotals.map((item) => <div className="aggregate-bar-row" key={item.label}><span>{item.label}</span><div><i style={{ width: `${item.total / departmentMaximum * 100}%` }} /></div><strong>{item.total}</strong></div>)}</div></article>
      <article className="report-panel"><div className="panel-heading"><span><CalendarOff size={15} /> REASONS FOR MOVEMENT</span><small>Aggregate categories</small></div><div className="aggregate-bars reasons-bars">{reasonTotals.map((item) => <div className="aggregate-bar-row" key={item.label}><span>{item.label}</span><div><i style={{ width: `${item.total / reasonMaximum * 100}%` }} /></div><strong>{item.total}</strong></div>)}</div></article>
      <article className="report-panel privacy-panel"><div className="panel-heading"><span><ShieldCheck size={15} /> HR DATA GUARDRAILS</span><small>Always on</small></div><div className="privacy-items"><div><span className="privacy-mark"><UsersRound size={16} /></span><span><strong>Portfolio-level views</strong><small>Department and enterprise aggregates only</small></span></div><div><span className="privacy-mark"><CalendarOff size={16} /></span><span><strong>Small groups suppressed</strong><small>Minimum display group: 5</small></span></div><div><span className="privacy-mark"><ClipboardCheck size={16} /></span><span><strong>Human review only</strong><small>No automated employment decisions</small></span></div></div></article>
    </div>
    <p className="report-footnote">Synthetic aggregate workforce data. Individual employees, protected characteristics and medical details are not displayed.</p>
  </div>;
}

type GraphNodeId = 'enterprise' | 'finance' | 'workforce' | 'capacity' | 'recruitment';

function GraphExplorer({ metrics, workforce, recruitment, decisionCount, onNavigate }: { metrics: PlanningMetricsResult['metrics']; workforce: ReturnType<typeof workforceDashboard>; recruitment: ReturnType<typeof recruitmentSummary>; decisionCount: number; onNavigate: (tab: Tab) => void }) {
  const [selectedId, setSelectedId] = useState<GraphNodeId>('enterprise');
  const nodes: Array<{ id: GraphNodeId; label: string; kind: string; value: string; detail: string; tab: Tab }> = [
    { id: 'enterprise', label: 'Enterprise', kind: 'scope', value: `${decisionCount} signals`, detail: 'The governed reporting boundary for Finance and Workforce planning.', tab: 'Enterprise Overview' },
    { id: 'finance', label: 'Finance', kind: 'domain', value: money(metrics.variance), detail: `Actual spend is ${money(metrics.actual)} against a budget of ${money(metrics.budget)}.`, tab: 'Finance' },
    { id: 'workforce', label: 'Workforce', kind: 'domain', value: `${workforce.employees.toLocaleString()} people`, detail: `${workforce.leaving} leaving and ${workforce.joining} joining in the selected aggregate window.`, tab: 'Workforce' },
    { id: 'capacity', label: 'Capacity', kind: 'signal', value: `${metrics.fte.toFixed(1)} FTE`, detail: `${(attendanceSummary(syntheticAttendance).overtimeRate * 100).toFixed(1)}% overtime with ${syntheticAttendance.approved.toLocaleString()} approved hours.`, tab: 'Planning' },
    { id: 'recruitment', label: 'Recruitment', kind: 'signal', value: `${recruitment.openings} openings`, detail: `${recruitment.activeCandidates} active candidates and ${recruitment.acceptanceRate * 100}% offer acceptance.`, tab: 'Exceptions' },
  ];
  const selected = nodes.find((node) => node.id === selectedId) ?? nodes[0];
  const renderNode = (node: (typeof nodes)[number]) => <button type="button" key={node.id} className={`graph-card graph-${node.kind} ${selected.id === node.id ? 'selected' : ''}`} onClick={() => setSelectedId(node.id)}><small>{node.kind}</small><strong>{node.label}</strong><span>{node.value}</span></button>;
  return <div className="graph-explorer"><div className="graph-canvas" aria-label="Interactive enterprise planning graph"><div className="graph-row graph-root-row">{renderNode(nodes[0])}</div><div className="graph-connector"><span>governs</span></div><div className="graph-row graph-domain-row">{renderNode(nodes[1])}{renderNode(nodes[2])}</div><div className="graph-connector"><span>surfaces signals</span></div><div className="graph-row graph-signal-row">{renderNode(nodes[3])}{renderNode(nodes[4])}</div></div><aside className="graph-inspector"><p className="eyebrow">SELECTED CONTEXT</p><h3>{selected.label}</h3><p>{selected.detail}</p><div className="graph-facts"><span>Relationship</span><strong>{selected.id === 'enterprise' ? 'owns all planning domains' : selected.kind === 'signal' ? 'feeds the planning queue' : 'connected to Enterprise'}</strong><span>Next action</span><strong>Open {selected.tab}</strong></div><button type="button" onClick={() => onNavigate(selected.tab)}>Open {selected.tab} view <span aria-hidden="true">-&gt;</span></button></aside></div>;
}

function PlanningTools({ metrics }: { metrics: PlanningMetricsResult['metrics'] }) {
  const [tool, setTool] = useState<'worksheet' | 'calendar' | undefined>();
  const [budget, setBudget] = useState(Math.round(metrics.budget));
  const [fte, setFte] = useState(Number(metrics.fte.toFixed(1)));
  const [reviewDate, setReviewDate] = useState('2026-09-30');
  const [reviewTitle, setReviewTitle] = useState('Finance + HR planning review');
  const [saved, setSaved] = useState('');
  return <div className="planning-tools"><div className="tool-actions"><button type="button" className={tool === 'worksheet' ? 'active' : ''} onClick={() => setTool(tool === 'worksheet' ? undefined : 'worksheet')}><FileSpreadsheet size={17} />Open planning worksheet</button><button type="button" className={tool === 'calendar' ? 'active' : ''} onClick={() => setTool(tool === 'calendar' ? undefined : 'calendar')}><CalendarDays size={17} />Add calendar review</button></div>{tool === 'worksheet' && <div className="tool-panel worksheet-panel"><div className="tool-panel-heading"><div><p className="eyebrow">PLANNING WORKSHEET</p><h3>Editable aggregate assumptions</h3></div><span>Draft</span></div><div className="sheet-grid"><div className="sheet-cell sheet-header">Assumption</div><div className="sheet-cell sheet-header">Current</div><div className="sheet-cell sheet-header">Proposed</div><div className="sheet-cell">Approved budget</div><div className="sheet-cell">{money(metrics.budget)}</div><label className="sheet-cell"><input aria-label="Proposed budget" type="number" value={budget} onChange={(event) => setBudget(Number(event.target.value))} /></label><div className="sheet-cell">Planned workforce</div><div className="sheet-cell">{metrics.fte.toFixed(1)} FTE</div><label className="sheet-cell"><input aria-label="Proposed workforce" type="number" step="0.1" value={fte} onChange={(event) => setFte(Number(event.target.value))} /></label></div><div className="tool-footer"><span>{money(budget - metrics.budget)} budget change / {(fte - metrics.fte).toFixed(1)} FTE change</span><button type="button" onClick={() => setSaved('Worksheet saved as a local draft')}><Save size={16} />Save draft</button></div>{saved && <small className="saved-message">{saved}</small>}</div>}{tool === 'calendar' && <div className="tool-panel calendar-panel"><div className="tool-panel-heading"><div><p className="eyebrow">REVIEW CALENDAR</p><h3>Schedule a planning checkpoint</h3></div><span>Aggregate only</span></div><div className="calendar-form"><label>Review title<input value={reviewTitle} onChange={(event) => setReviewTitle(event.target.value)} /></label><label>Date<input type="date" value={reviewDate} onChange={(event) => setReviewDate(event.target.value)} /></label><button type="button" onClick={() => setSaved(`${reviewTitle} scheduled for ${reviewDate}`)}><Plus size={16} />Add checkpoint</button></div>{saved && <small className="saved-message">{saved}</small>}</div>}</div>;
}

function HRDistributionCard({ title, icon: Icon, buckets, total, variant }: { title: string; icon: typeof Users; buckets: AggregateDistributionBucket[]; total: number; variant: 'age' | 'sex' | 'csp' }) {
  const maximum = distributionMaximum(buckets);
  return <article className={`hr-distribution hr-distribution-${variant}`}>
    <div className="hr-card-heading"><span className="hr-card-icon"><Icon size={18} aria-hidden="true" /></span><div><h3>{title}</h3><small>Répartition agrégée · {total.toLocaleString()} personnes</small></div></div>
    <div className="hr-distribution-list">{buckets.map((bucket) => {
      const share = total ? bucket.count / total * 100 : 0;
      return <div className="hr-distribution-row" key={bucket.label}>
        <div className="hr-distribution-label"><span>{bucket.label}</span><strong>{bucket.count}</strong></div>
        <div className="hr-distribution-track" aria-label={`${bucket.label}: ${share.toFixed(1)}%`}><i style={{ width: `${share}%` }} /></div>
        <small>{share.toFixed(1)}%</small>
      </div>;
    })}</div>
    <span className="hr-card-footnote">{buckets.some((bucket) => bucket.count < 5) ? 'Petits groupes masqués' : `Échelle relative · max ${maximum.toLocaleString()}`}</span>
  </article>;
}

function HRIndicators({ compensation, employeeCount }: { compensation: typeof syntheticCompensation; employeeCount: number }) {
  const insights = aggregateHRInsights(compensation, employeeCount);
  return <section className="hr-insights" aria-labelledby="hr-insights-title">
    <div className="hr-insights-header">
      <div><p className="eyebrow"><ChartPie size={14} /> PEOPLE ANALYTICS</p><h2 id="hr-insights-title">HR profile & compensation</h2><p>Workforce indicators at portfolio level, with small-group suppression.</p></div>
      <span className="synthetic-ribbon"><Sparkles size={14} /> Demo aggregates · not from employee records</span>
    </div>
    <div className="hr-insights-grid">
      <article className="hr-salary-card">
        <span className="hr-card-icon"><BadgeDollarSign size={19} aria-hidden="true" /></span>
        <small>BASE PAY / FTE</small>
        <strong>{money(insights.averageBaseSalaryPerFte)}</strong>
        <p>Annualized average base pay per FTE</p>
        <span className="hr-salary-caption">Synthetic compensation aggregate</span>
      </article>
      <HRDistributionCard title="Age bands" icon={Cake} buckets={insights.ageBands} total={insights.employeeCount} variant="age" />
      <HRDistributionCard title="Gender mix" icon={VenusAndMars} buckets={insights.sexDistribution} total={insights.employeeCount} variant="sex" />
      <HRDistributionCard title="Socio-professional categories" icon={BriefcaseBusiness} buckets={insights.socioProfessionalCategories} total={insights.employeeCount} variant="csp" />
    </div>
    <p className="hr-insights-privacy"><ShieldCheck size={15} /> HR indicators are illustrative synthetic aggregates. Source tables do not contain age or sex; use no individual-level inference or employment decision.</p>
  </section>;
}
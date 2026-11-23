import { useEffect, useState } from 'react';
import { AlertTriangle, BarChart3, BriefcaseBusiness, CalendarClock, CalendarDays, CircleDollarSign, DatabaseZap, FileSpreadsheet, GitBranch, LayoutDashboard, MessageCircleQuestion, Network, Plus, RefreshCw, Save, ShieldCheck, UserRoundPlus, Users, WalletCards } from 'lucide-react';
import { attendanceSummary, syntheticAttendance } from './services/attendance.service';
import { absenceSummary, suppressSmallGroup, syntheticAbsence } from './services/absence.service';
import { compensationSummary, syntheticCompensation } from './services/compensation.service';
import { recruitmentSummary, requiresAttention, syntheticRecruitment } from './services/recruitment.service';
import { buildPlanningDecisions, transitionDecisionStatus, type DecisionStatus } from './services/planning-decision.service';
import { aggregateQuestions, askPlanningQuestion, isFabricIqConfigured, type PlanningAnswer } from './services/data-agent.service';
import { evaluatePlanningScenario, planningDemoScenarios, planningDemoSteps, type PlanningDemoStep } from './services/planning-demo.service';
import { loadPlanningMetrics, syntheticPlanningMetrics, type PlanningMetricsResult } from './services/planning-metrics.service';
import { buildPlanningSeries, seriesMax, type PlanningWindow } from './services/planning-series.service';
import { breakdownMax, workforceDashboard, workforceDepartments, type WorkforceWindow } from './services/workforce-dashboard.service';
import './global.css';

const tabs = ['Enterprise Overview', 'Finance', 'Workforce', 'Planning', 'Exceptions', 'Graph', 'Ask Fabric IQ'] as const;
type Tab = (typeof tabs)[number];

const tabIcons: Record<Tab, typeof Users> = {
  'Enterprise Overview': LayoutDashboard,
  Finance: WalletCards,
  Workforce: Users,
  Planning: CalendarClock,
  Exceptions: AlertTriangle,
  Graph: Network,
  'Ask Fabric IQ': MessageCircleQuestion,
};

function money(value: number): string {
  return value.toLocaleString('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 });
}

function Metric({ icon: Icon, label, value, note, tone = 'teal' }: { icon: typeof Users; label: string; value: string; note: string; tone?: 'teal' | 'coral' | 'gold' | 'ink' }) {
  return <article className={`metric metric-${tone}`}><Icon size={20} aria-hidden="true" /><p>{label}</p><strong>{value}</strong><small>{note}</small></article>;
}

function Heading({ eyebrow, title, detail }: { eyebrow: string; title: string; detail: string }) {
  return <div className="section-heading"><p className="eyebrow">{eyebrow}</p><h2>{title}</h2><p>{detail}</p></div>;
}

function PlanningPulse({ metrics, window, onWindowChange }: { metrics: PlanningMetricsResult['metrics']; window: PlanningWindow; onWindowChange: (value: PlanningWindow) => void }) {
  const series = buildPlanningSeries(metrics, window);
  const maximum = seriesMax(series);
  return <div className="planning-pulse"><div className="pulse-header"><div><p className="eyebrow">ROLLING PLAN PULSE</p><h3>Budget, actual and forecast</h3></div><div className="window-picker" aria-label="Planning time window">{([3, 6, 12] as PlanningWindow[]).map((value) => <button key={value} type="button" className={window === value ? 'active' : ''} aria-pressed={window === value} onClick={() => onWindowChange(value)}>{value}M</button>)}</div></div><div className="pulse-legend"><span><i className="legend-budget" />Budget</span><span><i className="legend-actual" />Actual</span><span><i className="legend-forecast" />Forecast</span></div><div className="pulse-chart" aria-label={`${window}-month budget actual and forecast chart`}>{series.map((point) => <div className="pulse-column" key={point.label}><div className="bars"><span className="bar bar-budget" style={{ height: `${point.budget / maximum * 100}%` }} title={`${point.label} budget ${money(point.budget)}`} /><span className="bar bar-actual" style={{ height: `${point.actual / maximum * 100}%` }} title={`${point.label} actual ${money(point.actual)}`} /><span className="bar bar-forecast" style={{ height: `${point.forecast / maximum * 100}%` }} title={`${point.label} forecast ${money(point.forecast)}`} /></div><strong>{point.label}</strong><small className={point.variance > 0 ? 'over-plan' : 'under-plan'}>{point.variance > 0 ? '+' : ''}{money(point.variance)}</small></div>)}</div></div>;
}

export default function App() {
  const [tab, setTab] = useState<Tab>('Enterprise Overview');
  const fabricIqConfigured = isFabricIqConfigured();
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
  const [scenarioStatus, setScenarioStatus] = useState<'Draft' | 'In review' | 'Reviewed'>('Draft');
  const [demoStep, setDemoStep] = useState<PlanningDemoStep>('baseline');
  const [selectedScenarioId, setSelectedScenarioId] = useState('base');
  const [planningWindow, setPlanningWindow] = useState<PlanningWindow>(6);
  const [workforceWindow, setWorkforceWindow] = useState<WorkforceWindow>(6);
  const [workforceDepartment, setWorkforceDepartment] = useState('All');
  const [decisionStatus, setDecisionStatus] = useState<Record<string, DecisionStatus>>({});
  const [selectedDecisionId, setSelectedDecisionId] = useState<string>();
  const refresh = async () => { setLoading(true); setData(await loadPlanningMetrics()); setLoading(false); };
  useEffect(() => { void refresh(); }, []);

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

  function updateDecision(action: 'send-for-review' | 'record-review') {
    if (!selectedDecision) return;
    setDecisionStatus((current) => ({ ...current, [selectedDecision.id]: transitionDecisionStatus(selectedDecision.status, action) }));
  }

  return <main>
    <header className="app-header"><div className="brand-lockup"><div className="brand-mark" aria-hidden="true"><span>F</span><span>H</span></div><div><p className="brand-name">NORTHSTAR <span>PLANNING</span></p><p className="eyebrow">ENTERPRISE FINANCE + HR / {data.state.toUpperCase()}</p><h1>Finance + Workforce Planning</h1><p className="sub">{data.message}. Synthetic, aggregate measures only. No automated HR decisions.</p></div></div><div className="header-actions"><div className={`connection-state state-${data.state}`}><span className="state-dot" />{data.state === 'live' ? 'Fabric live' : data.state === 'error' ? 'Review data connection' : 'Synthetic preview'}</div><button className="icon-button" type="button" title="Refresh aggregate planning data" aria-label="Refresh aggregate planning data" onClick={() => void refresh()}><RefreshCw className={loading ? 'spinning' : ''} size={18} /></button><span className="role"><ShieldCheck size={17} /> Aggregate-only reporting</span></div></header>
    <nav aria-label="Enterprise planning views" role="tablist">{tabs.map((item) => { const Icon = tabIcons[item]; return <button className={tab === item ? 'active' : ''} key={item} type="button" role="tab" aria-selected={tab === item} onClick={() => setTab(item)}><Icon size={16} aria-hidden="true" />{item}</button>; })}</nav>
    <section className="metrics" aria-label="Enterprise planning metrics"><Metric icon={BriefcaseBusiness} label="Actual spend" value={money(metrics.actual)} note={`${metrics.variancePercent.toFixed(1)}% to budget`} /><Metric icon={Users} label="Planned workforce" value={`${metrics.fte.toFixed(1)} FTE`} note="Capacity planning measure" tone="ink" /><Metric icon={CircleDollarSign} label="Total compensation" value={money(syntheticCompensation.total)} note="Aggregate payroll and benefits" tone="gold" /><Metric icon={AlertTriangle} label="Open demand" value={`${recruitment.openings} roles`} note="Recruitment pipeline aggregate" tone="coral" /></section>
    <section className="workspace" role="tabpanel">
      {tab === 'Enterprise Overview' && <div className="overview-layout"><Heading eyebrow="OPERATING PICTURE" title="Enterprise overview" detail="Select a planning domain to open its aggregate decision context." /><div className="signal-grid"><button className="signal" type="button" onClick={() => { setTab('Planning'); setSelectedDecisionId('spend'); }}><span>FINANCE</span><strong>{money(metrics.variance)}</strong><p>Current spend variance</p><BarChart3 size={22} /></button><button className="signal" type="button" onClick={() => { setTab('Planning'); setSelectedDecisionId('capacity'); }}><span>GTA</span><strong>{(attendance.attendanceRate * 100).toFixed(1)}%</strong><p>Approved hours to schedule</p><CalendarClock size={22} /></button><button className="signal" type="button" onClick={() => { setTab('Planning'); setSelectedDecisionId('absence'); }}><span>ABSENCE</span><strong>{absence.absenceDays.toFixed(1)} days</strong><p>Aggregate planning impact</p><Users size={22} /></button><button className="signal" type="button" onClick={() => { setTab('Planning'); setSelectedDecisionId('recruitment'); }}><span>RECRUITMENT</span><strong>{recruitment.openings}</strong><p>Open capacity roles</p><UserRoundPlus size={22} /></button></div><PlanningPulse metrics={metrics} window={planningWindow} onWindowChange={setPlanningWindow} /><div className="planning-map" aria-label="Aggregate planning map"><span>Legal entity</span><GitBranch size={18} /><span>Business unit</span><GitBranch size={18} /><span>Cost center</span><GitBranch size={18} /><span>Department portfolio</span><GitBranch size={18} /><strong>{decisions.length} review signals</strong></div></div>}
      {tab === 'Finance' && <div className="view-layout"><Heading eyebrow="COMPENSATION" title="Compensation planning" detail="Aggregate payroll, reward and cost-per-FTE signals. No employee pay is displayed." /><div className="metric-row"><Metric icon={CircleDollarSign} label="Total compensation" value={money(syntheticCompensation.total)} note="Payroll and benefits aggregate" /><Metric icon={BarChart3} label="Cost per FTE" value={money(compensation.payrollCostPerFte)} note="Blended enterprise measure" tone="gold" /><Metric icon={AlertTriangle} label="Salary plan variance" value={money(compensation.salaryPlanVariance)} note="Against approved plan" tone="coral" /></div><PlanningPulse metrics={metrics} window={planningWindow} onWindowChange={setPlanningWindow} /></div>}
      {tab === 'Workforce' && <div className="view-layout"><Heading eyebrow="WORKFORCE INTELLIGENCE" title="Attrition and workforce movement" detail="A governed aggregate report for headcount movement, retention signals and workforce capacity." /><WorkforceDashboard window={workforceWindow} department={workforceDepartment} onWindowChange={setWorkforceWindow} onDepartmentChange={setWorkforceDepartment} /></div>}
      {tab === 'Planning' && <div className="planning view-layout"><Heading eyebrow="AGGREGATE DECISION WORKSPACE" title="Planning map and review queue" detail="Select a portfolio signal, compare an aggregate scenario, then record a human review. No worker-level action is available." /><div className="decision-layout"><aside className="decision-queue" aria-label="Planning decision queue"><p className="eyebrow">REVIEW QUEUE</p>{decisions.map((decision) => <button type="button" className={selectedDecision?.id === decision.id ? 'selected' : ''} key={decision.id} onClick={() => setSelectedDecisionId(decision.id)}><span>{decision.status}</span><strong>{decision.scopeLabel}</strong><small>{decision.recommendedNextStep}</small></button>)}</aside><div className="decision-detail">{selectedDecision ? <><p className="eyebrow">{selectedDecision.status.toUpperCase()}</p><h3>{selectedDecision.scopeLabel}</h3><ul>{selectedDecision.evidence.map((item) => <li key={item}>{item}</li>)}</ul><p>{selectedDecision.recommendedNextStep}</p><div className="actions"><button type="button" disabled={selectedDecision.status !== 'new'} onClick={() => updateDecision('send-for-review')}>Send to Finance + HR review</button><button type="button" disabled={selectedDecision.status !== 'in-review'} onClick={() => updateDecision('record-review')}>Record human review</button></div></> : <p>No privacy-safe decision signal is available.</p>}</div></div><div className="stepper">{(Object.keys(planningDemoSteps) as PlanningDemoStep[]).map((step, index) => <button type="button" className={demoStep === step ? 'active' : ''} key={step} onClick={() => setDemoStep(step)}><span>{index + 1}</span>{planningDemoSteps[step].title}</button>)}</div><p>{planningDemoSteps[demoStep].detail}</p>{demoStep === 'scenario' && <div className="comparison"><label htmlFor="scenario">Synthetic planning assumption<select id="scenario" value={selectedScenarioId} onChange={(event) => setSelectedScenarioId(event.target.value)}>{planningDemoScenarios.map((item) => <option key={item.id} value={item.id}>{item.label}</option>)}</select></label><p>{scenario.rationale}</p><div className="comparison-grid"><div><span>BASELINE</span><strong>{money(metrics.forecast)}</strong><small>{metrics.fte.toFixed(1)} aggregate FTE</small></div><div><span>SCENARIO</span><strong>{money(outcome.projectedSpend)}</strong><small>{outcome.projectedFte.toFixed(1)} aggregate FTE</small></div><div><span>TO BUDGET</span><strong>{money(outcome.projectedVariance)}</strong><small>Human review required</small></div></div></div>}<p>Scenario status: <strong>{scenarioStatus}</strong>. No employment decision is generated by this application.</p></div>}
      {tab === 'Exceptions' && <div className="view-layout"><Heading eyebrow="OPERATIONS REVIEW" title="Absence, recruitment & data quality" detail="Only aggregate signals are shown, with small-group suppression." /><div className="exception-grid"><article><div className="panel-label"><CalendarClock size={18} /> ABSENCE</div><strong>{absenceVisible ? `${absence.absenceDays.toFixed(1)} days` : 'Suppressed'}</strong><p>{absenceVisible ? `${(absence.absenceRate * 100).toFixed(1)}% of scheduled hours.` : 'Below the minimum group threshold.'}</p></article><article><div className="panel-label"><UserRoundPlus size={18} /> RECRUITMENT</div><strong>{recruitment.openings} openings</strong><p>{recruitment.activeCandidates} aggregate candidates. {requiresAttention(syntheticRecruitment) ? 'Coverage needs review.' : 'Coverage is within threshold.'}</p></article><article><div className="panel-label"><DatabaseZap size={18} /> DATA QUALITY</div><strong>Ready for review</strong><p>Planning measures are complete; small groups and all detail-level HR records are excluded.</p></article></div></div>}
      {tab === 'Graph' && <div className="view-layout"><Heading eyebrow="CONTEXT EXPLORER" title="Enterprise planning graph" detail="Select a domain or signal to inspect its evidence and open the corresponding decision view." /><GraphExplorer metrics={metrics} workforce={workforce} recruitment={recruitment} decisionCount={decisions.length} onNavigate={setTab} /></div>}
      {tab === 'Ask Fabric IQ' && <div className="ask view-layout">
        <Heading eyebrow="GOVERNED Q&A" title="Ask Fabric IQ" detail={fabricIqConfigured
          ? 'Choose an approved aggregate question for Power BI Fabric IQ.'
          : 'Ask about aggregate planning measures only. Do not enter personal information.'} />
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
  </main>;
}

function WorkforceDashboard({ window, department, onWindowChange, onDepartmentChange }: { window: WorkforceWindow; department: string; onWindowChange: (value: WorkforceWindow) => void; onDepartmentChange: (value: string) => void }) {
  const dashboard = workforceDashboard(window, department);
  const maximum = breakdownMax(dashboard.departments);
  const reasonMaximum = breakdownMax(dashboard.reasons);
  const trendMaximum = Math.max(1, ...dashboard.trend.flatMap((point) => [point.joining, point.leaving]));
  return <div className="workforce-report"><div className="report-toolbar"><div><p className="eyebrow">WORKFORCE / ATTRITION</p><h3>People movement dashboard</h3></div><div className="report-filters"><label>Department<select value={department} onChange={(event) => onDepartmentChange(event.target.value)}>{workforceDepartments.map((item) => <option key={item}>{item}</option>)}</select></label><div className="window-picker" aria-label="Workforce reporting window">{([3, 6, 12] as WorkforceWindow[]).map((value) => <button key={value} type="button" className={window === value ? 'active' : ''} aria-pressed={window === value} onClick={() => onWindowChange(value)}>{value}M</button>)}</div></div></div><div className="workforce-kpis"><div><span>Total employees</span><strong>{dashboard.employees.toLocaleString()}</strong><small>Aggregate headcount</small></div><div><span>Employees joining</span><strong>{dashboard.joining}</strong><small>Selected reporting scope</small></div><div><span>Employees leaving</span><strong>{dashboard.leaving}</strong><small>Human review signal</small></div><div><span>Inbound / outbound</span><strong>{(dashboard.joining / Math.max(1, dashboard.leaving)).toFixed(2)}</strong><small>Movement ratio</small></div><div><span>Average tenure</span><strong>{dashboard.averageTenure} years</strong><small>Enterprise aggregate</small></div></div><div className="workforce-grid"><article className="report-panel trend-panel"><div className="panel-heading"><span>ATTRITION TREND</span><div className="pulse-legend"><span><i className="legend-actual" />Joining</span><span><i className="legend-forecast" />Leaving</span></div></div><div className="trend-chart">{dashboard.trend.map((point) => <div className="trend-column" key={point.label}><div className="trend-bars"><i className="trend-join" style={{ height: `${point.joining / trendMaximum * 100}%` }} title={`${point.label} joining ${point.joining}`} /><i className="trend-leave" style={{ height: `${point.leaving / trendMaximum * 100}%` }} title={`${point.label} leaving ${point.leaving}`} /></div><strong>{point.label}</strong></div>)}</div></article><article className="report-panel"><div className="panel-heading"><span>ATTRITION BY DEPARTMENT</span><small>Male / Female / Other</small></div><div className="breakdown-chart">{dashboard.departments.map((item) => <div className="breakdown-row" key={item.label}><strong>{item.label}</strong><div className="breakdown-bars"><i className="bar-male" style={{ width: `${item.male / maximum * 100}%` }} /><i className="bar-female" style={{ width: `${item.female / maximum * 100}%` }} /><i className="bar-other" style={{ width: `${item.other / maximum * 100}%` }} /></div></div>)}</div></article><article className="report-panel"><div className="panel-heading"><span>REASON DISTRIBUTION</span><small>Aggregate exits only</small></div><div className="breakdown-chart reasons">{dashboard.reasons.map((item) => <div className="breakdown-row" key={item.label}><strong>{item.label}</strong><div className="breakdown-bars"><i className="bar-male" style={{ width: `${item.male / reasonMaximum * 100}%` }} /><i className="bar-female" style={{ width: `${item.female / reasonMaximum * 100}%` }} /><i className="bar-other" style={{ width: `${item.other / reasonMaximum * 100}%` }} /></div></div>)}</div></article><article className="report-panel tenure-panel"><div className="panel-heading"><span>TENURE AND SALARY BAND</span><small>Heat intensity shows aggregate count</small></div><div className="heatmap"><div /><div>1-2y</div><div>2-3y</div><div>3-5y</div><div>5y+</div>{dashboard.tenureSalary.map((row) => <div className="heat-row" key={row.tenure}><strong>{row.tenure}</strong>{row.values.map((value, index) => <span key={`${row.tenure}-${index}`} style={{ opacity: 0.35 + value / 70 }}>{value}</span>)}</div>)}</div></article></div><p className="report-footnote">Synthetic aggregate workforce data. Individual employees, protected characteristics and medical details are not displayed.</p></div>;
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